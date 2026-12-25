//! [`DirectTransport`]: node-to-node calls over the links.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;
use wasit_control::{codes, CallError, RequestOpts};

use super::Shared;
use crate::transport::{PeerTransport, RouteChanges, TransportError};

/// Calls another host's node over, in this order: the link this node dialed (when connected),
/// else the link that host dialed (inbound), else the route attached before the links (the
/// hub's relay, until links replace it), else fails retryably. Its change signal fires when a
/// link comes up or goes down, and when the relay's routes change.
pub struct DirectTransport {
    shared: Arc<Shared>,
    relay: Option<Arc<dyn PeerTransport>>,
}

impl DirectTransport {
    pub(super) fn new(shared: Arc<Shared>, relay: Option<Arc<dyn PeerTransport>>) -> Self {
        if let Some(mut source) = relay.as_ref().and_then(|r| r.changes()) {
            let weak = Arc::downgrade(&shared);
            tokio::spawn(async move {
                while source.changed().await {
                    let Some(s) = weak.upgrade() else { return };
                    s.routes.send_modify(|n| *n += 1);
                }
            });
        }
        DirectTransport { shared, relay }
    }
}

#[async_trait]
impl PeerTransport for DirectTransport {
    async fn call(&self, host: &str, method: &str, params: Value) -> Result<Value, TransportError> {
        let dialed = self
            .shared
            .table()
            .entries
            .get(host)
            .and_then(|e| e.sup.as_ref())
            .and_then(|s| s.current());
        // Addressed to whoever serves the link (no host, no hops): the far node itself.
        let opts = RequestOpts::new(self.shared.cfg.call_timeout);
        let r = if let Some(c) = dialed {
            c.call(method, params, opts).await
        } else if let Some(c) = self.shared.inbound(host) {
            c.call(method, params, opts).await
        } else if let Some(relay) = &self.relay {
            return relay.call(host, method, params).await;
        } else {
            return Err(TransportError {
                message: format!("no link to {host}"),
                retryable: true,
            });
        };
        r.map_err(|e| {
            let retryable = match &e {
                // The far node refused this host's request: retrying cannot change that.
                CallError::Rpc(r) if r.code == codes::LINK_REFUSED => false,
                other => other.is_retryable(),
            };
            TransportError {
                message: e.to_string(),
                retryable,
            }
        })
    }

    fn changes(&self) -> Option<RouteChanges> {
        Some(RouteChanges::new(self.shared.routes.subscribe()))
    }
}
