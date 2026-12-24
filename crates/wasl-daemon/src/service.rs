//! The core's own methods: `daemon.info`, `daemon.shutdown` and the `daemon.events` topic.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use wasit_control::{CallContext, Cursor, EventStream, RpcError, Service};
use wasl_proto::daemon::{
    DaemonEvent, DaemonInfo, ShutdownReason, ShutdownRequest, EVENTS, INFO, SHUTDOWN,
};

use crate::part::DaemonPart;

/// The routes of [`DaemonService`].
pub(crate) const ROUTES: &[&str] = &["daemon."];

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

/// The `daemon.events` topic. Its one event, [`DaemonEvent::Restarting`], is also its last:
/// the daemon is on its way out. [`Events::finish`] hands it to every live subscriber, ends
/// their streams, and returns once each stream has been drained by its connection, so the
/// frames leave before the connections' goodbye (a client that sees the stream end normally
/// knows it was told). A subscription made after that gets the last event at once.
#[derive(Clone)]
pub(crate) struct Events(Arc<EventsInner>);

struct EventsInner {
    /// The last event, once given: what a subscriber yields before its stream ends.
    last: watch::Sender<Option<DaemonEvent>>,
    /// Streams not yet drained to their end.
    live: watch::Sender<usize>,
}

/// A subscriber's stream: waiting for the last event, or past it (the count kept until the
/// connection asks for more, i.e. after it sent the event's frame).
enum Sub {
    Waiting(watch::Receiver<Option<DaemonEvent>>, Live),
    Sent(Live),
}

/// Counts one stream as live until it is dropped (its connection drained it, or went away).
struct Live(Arc<EventsInner>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.live.send_modify(|n| *n -= 1);
    }
}

impl Events {
    pub(crate) fn new() -> Self {
        Events(Arc::new(EventsInner {
            last: watch::Sender::new(None),
            live: watch::Sender::new(0),
        }))
    }

    /// Gives `last` to every subscriber and waits until each live stream has ended (see the
    /// type's docs). Unbounded: the caller bounds it with its shutdown grace, since a
    /// subscriber's connection may be stuck.
    pub(crate) async fn finish(&self, last: DaemonEvent) {
        let mut live = self.0.live.subscribe();
        self.0.last.send_replace(Some(last));
        // The sender lives in `self`: the wait ends only by the count reaching zero.
        let _ = live.wait_for(|n| *n == 0).await;
    }

    fn stream(&self) -> EventStream {
        self.0.live.send_modify(|n| *n += 1);
        let live = Live(self.0.clone());
        let last = self.0.last.subscribe();
        futures::stream::unfold(Sub::Waiting(last, live), |sub| async move {
            match sub {
                Sub::Waiting(mut last, live) => {
                    let event = last.wait_for(Option::is_some).await.ok()?.clone()?;
                    let v = serde_json::to_value(&event).unwrap_or(Value::Null);
                    Some((Ok((Cursor::from_u64(0), v)), Sub::Sent(live)))
                }
                // Polled again: the connection has sent the last frame. The stream ends and
                // its `Live` count with it.
                Sub::Sent(_live) => None,
            }
        })
        .boxed()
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
        Ok(self.events.stream())
    }
}
