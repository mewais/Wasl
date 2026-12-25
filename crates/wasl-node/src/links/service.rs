//! The links' methods and topic (see [`wasl_proto::links`]).

use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::broadcast;
use wasit_control::{CallContext, CloseReason, Cursor, EventStream, RpcError, Service};
use wasit_diag::{ErrorInfo, Ident};
use wasl_proto::diag::{emit, WaslEvent};
use wasl_proto::links::{methods, topics};
use wasl_proto::{
    ClaimSignIn, LinkHostRequest, LinkStatusRequest, LinkTestRequest, LinkView, LinksEvent,
    LinksStatus, SetCandidatesRequest, SetConnectionRequest, SignInClaim,
};

use super::file::check_host;
use super::Shared;

pub(super) struct LinksService {
    shared: Arc<Shared>,
}

fn params<T: DeserializeOwned>(p: Value) -> Result<T, RpcError> {
    serde_json::from_value(p).map_err(|e| RpcError::invalid_params(e.to_string()))
}

fn ok<T: Serialize>(v: T) -> Result<Value, RpcError> {
    serde_json::to_value(v).map_err(|e| RpcError::internal(e.to_string()))
}

impl LinksService {
    pub fn new(shared: Arc<Shared>) -> Self {
        LinksService { shared }
    }

    /// `host` may name a link of this node: a plain id, not this node's own.
    fn host(&self, host: &str) -> Result<(), RpcError> {
        check_host(host).map_err(RpcError::invalid_params)?;
        if host == self.shared.cfg.local {
            return Err(RpcError::invalid_params(format!(
                "{host} is this node: it has no link to itself"
            )));
        }
        Ok(())
    }

    /// Stores a change of the link file of `host`, then dials if the link is down.
    async fn change(
        &self,
        host: &str,
        change: impl FnOnce(&mut wasl_proto::LinkFile) + Send + 'static,
    ) -> Result<LinkView, RpcError> {
        self.host(host)?;
        if let Err(e) = self.shared.dialer.store.update(host, change).await {
            emit(WaslEvent::LinkFileFailed {
                host: Ident::new(host),
                error: ErrorInfo::io(&e),
            });
            return Err(RpcError::new(
                wasl_proto::codes::IO,
                format!("the link file of {host} cannot be written: {e}"),
            ));
        }
        Ok(self.shared.kick(host).await)
    }

    async fn dispatch(&self, method: &str, p: Value) -> Result<Value, RpcError> {
        match method {
            methods::LINKS_SET_CANDIDATES => {
                let r: SetCandidatesRequest = params(p)?;
                ok(self
                    .change(&r.host, move |f| {
                        if f.last_good
                            .as_ref()
                            .is_some_and(|g| !r.candidates.contains(g))
                        {
                            f.last_good = None;
                        }
                        f.candidates = r.candidates;
                    })
                    .await?)
            }
            methods::LINK_SET_CONNECTION => {
                let r: SetConnectionRequest = params(p)?;
                if r.custom.as_ref().is_some_and(Vec::is_empty) {
                    return Err(RpcError::invalid_params(
                        "a custom connection is a command: give at least its program",
                    ));
                }
                ok(self.change(&r.host, move |f| f.custom = r.custom).await?)
            }
            methods::LINK_RETRY => {
                let r: LinkHostRequest = params(p)?;
                self.host(&r.host)?;
                ok(self.shared.kick(&r.host).await)
            }
            methods::LINK_TEST => {
                let r: LinkTestRequest = params(p)?;
                self.host(&r.host)?;
                ok(self.shared.dialer.test(&r.host, r.route).await)
            }
            methods::LINK_STATUS => {
                let r: LinkStatusRequest = params(p)?;
                let links = match r.host {
                    Some(h) => {
                        self.host(&h)?;
                        vec![self.shared.view(&h)]
                    }
                    None => self.shared.views(),
                };
                ok(LinksStatus { links })
            }
            methods::LINK_CLAIM_SIGN_IN => {
                let r: ClaimSignIn = params(p)?;
                self.host(&r.host)?;
                let granted = self.shared.table().claim_sign_in(&r.host, r.episode);
                ok(SignInClaim { granted })
            }
            other => Err(RpcError::method_not_found(other)),
        }
    }
}

#[async_trait]
impl Service for LinksService {
    async fn call(&self, _ctx: CallContext, method: &str, p: Value) -> Result<Value, RpcError> {
        self.dispatch(method, p).await
    }

    /// `wasl.links`: a snapshot, then every change. Not resumable (`from` is ignored).
    async fn subscribe(
        &self,
        _ctx: CallContext,
        topic: &str,
        _params: Value,
        _from: Option<Cursor>,
    ) -> Result<EventStream, RpcError> {
        if topic != topics::LINKS {
            return Err(RpcError::topic_not_found(topic));
        }
        // Taken together under the table lock (events are sent under it): nothing is missed
        // or repeated between the snapshot and the first change.
        let (snapshot, live) = {
            let t = self.shared.table();
            let links: Vec<LinkView> = t.entries.values().filter_map(|e| e.view.clone()).collect();
            (
                LinksEvent::Snapshot { links },
                self.shared.events.subscribe(),
            )
        };
        let head = futures::stream::iter([snapshot]);
        let tail = futures::stream::unfold((live, false), |(mut rx, ended)| async move {
            if ended {
                return None;
            }
            match rx.recv().await {
                Ok(e) => Some((Ok(e), (rx, false))),
                // A subscriber that fell behind gets `Lagged` and its stream ends.
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    Some((Err(CloseReason::Lagged), (rx, true)))
                }
                Err(broadcast::error::RecvError::Closed) => None,
            }
        });
        let stream = head
            .map(Ok)
            .chain(tail)
            .enumerate()
            .filter_map(|(i, item)| {
                // The events are plain data: serializing them cannot fail.
                let item = item.map(|e| serde_json::to_value(e).ok());
                futures::future::ready(match item {
                    Ok(Some(v)) => Some(Ok((Cursor::from_u64(i as u64), v))),
                    Ok(None) => None,
                    Err(c) => Some(Err(c)),
                })
            });
        Ok(stream.boxed())
    }
}
