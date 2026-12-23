//! The core's own methods: `daemon.info`, `daemon.shutdown` and the `daemon.events` topic.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use wasit_control::{CallContext, Cursor, EventStream, RpcError, Service};
use wasl_proto::daemon::{
    DaemonEvent, DaemonInfo, ShutdownReason, ShutdownRequest, EVENTS, INFO, SHUTDOWN,
};

use crate::part::DaemonPart;

/// The routes of [`DaemonService`].
pub(crate) const ROUTES: &[&str] = &["daemon."];

/// Live `daemon.events` frames waiting for a slow subscriber before it skips ahead.
const EVENT_QUEUE: usize = 16;

/// How the daemon is asked to stop, from any side (a `daemon.shutdown` request, a signal, a
/// part): the first reason given wins.
#[derive(Clone)]
pub(crate) struct Stopper {
    token: CancellationToken,
    reason: Arc<Mutex<Option<ShutdownReason>>>,
}

impl Stopper {
    pub(crate) fn new(token: CancellationToken) -> Self {
        Stopper {
            token,
            reason: Arc::default(),
        }
    }

    pub(crate) fn request(&self, reason: ShutdownReason) {
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(reason);
        self.token.cancel();
    }

    pub(crate) async fn requested(&self) {
        self.token.cancelled().await;
    }

    /// The reason given; [`ShutdownReason::Requested`] when the token was cancelled directly.
    pub(crate) fn reason(&self) -> ShutdownReason {
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_default()
    }
}

/// Publishes [`DaemonEvent`]s to live `daemon.events` subscribers (no replay).
#[derive(Clone)]
pub(crate) struct Events(broadcast::Sender<DaemonEvent>);

impl Events {
    pub(crate) fn new() -> Self {
        Events(broadcast::channel(EVENT_QUEUE).0)
    }

    pub(crate) fn publish(&self, e: DaemonEvent) {
        // No subscriber is not an error: the event is live only.
        let _ = self.0.send(e);
    }
}

pub(crate) struct DaemonService {
    /// `daemon.info` without the parts' entries (they are asked on each request).
    pub(crate) info: DaemonInfo,
    pub(crate) parts: Vec<Arc<dyn DaemonPart>>,
    pub(crate) stopper: Stopper,
    pub(crate) events: Events,
}

impl DaemonService {
    pub(crate) async fn info(&self) -> DaemonInfo {
        let mut info = self.info.clone();
        for p in &self.parts {
            info.parts.insert(p.name().to_string(), p.info().await);
        }
        info
    }
}

#[async_trait]
impl Service for DaemonService {
    async fn call(
        &self,
        _ctx: CallContext,
        method: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        match method {
            INFO => serde_json::to_value(self.info().await)
                .map_err(|e| RpcError::internal(e.to_string())),
            SHUTDOWN => {
                // Old clients send no params (or `()`): a plain request.
                let req: ShutdownRequest = if params.is_null() {
                    ShutdownRequest::default()
                } else {
                    serde_json::from_value(params)
                        .map_err(|e| RpcError::invalid_params(e.to_string()))?
                };
                self.stopper.request(req.reason);
                Ok(json!({}))
            }
            other => Err(RpcError::method_not_found(other)),
        }
    }

    async fn subscribe(
        &self,
        _ctx: CallContext,
        topic: &str,
        _params: Value,
        _from: Option<Cursor>,
    ) -> Result<EventStream, RpcError> {
        if topic != EVENTS {
            return Err(RpcError::topic_not_found(topic));
        }
        let rx = self.events.0.subscribe();
        let stream = futures::stream::unfold((rx, 0u64), |(mut rx, n)| async move {
            loop {
                match rx.recv().await {
                    Ok(e) => {
                        let v = serde_json::to_value(&e).unwrap_or(Value::Null);
                        return Some((Ok((Cursor::from_u64(n), v)), (rx, n + 1)));
                    }
                    // Live only: a subscriber that fell behind continues with the next event.
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        });
        Ok(stream.boxed())
    }
}
