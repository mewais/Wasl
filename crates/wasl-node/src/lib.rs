//! wasl-node — the agent-to-agent layer of one host daemon, embedded next to the host's
//! `wasit_runtime::SessionManager` and served under `wasl.*` by [`NodeService`].
//!
//! * **Topology** — live state pushed by a supervisor (`wasl.topology.set`, versioned,
//!   idempotent) and journaled; nothing is read from config files. A session with no outgoing
//!   edge has no peers.
//! * **Tasks** — asynchronous and durable: [`Node::delegate`] returns task ids at once;
//!   [`Node::wait`] long-polls on per-task watches without holding any lock; every state change
//!   is journaled (`<dir>/journal.ndjson`) and recovered after a daemon restart.
//! * **Handoff gates** — an `ask` edge raises a `GateRequest::Handoff` on the *sending*
//!   session through the runtime's external-gate facility, so it shows in that session's
//!   `pending_gates` and survives restarts; the answer (allow once / always allow / deny)
//!   arrives on the session's event stream. Without an attached supervisor the task waits for
//!   [`Node::decide`] from the MCP front-end (elicitation).
//! * **Routing** — same-host delivery is a direct call; other hosts are reached through a
//!   [`PeerTransport`] (by default [`UplinkTransport`] over the hub link), store-and-forward
//!   with retries and deadlines.
//! * **Delivery** — a task becomes a turn of the receiving session (provenance header +
//!   instruction), FIFO per session; progress and the result are derived from its events.
//! * **Safety** — causation chain and hop count on every task (cycles and depth rejected),
//!   per-task deadlines, optional per-workstream budget.
//! * **Events** — topics `wasl.tasks` / `wasl.edges` (cursor = journal seq, replayable) and an
//!   audit trail (`<dir>/audit.ndjson`).
//!
//! * **Spawning** — `wasl.spawn`: an agent asks for a new agent; the node asks its
//!   [`SpawnAuthority`] (the supervisor) to plan it, raises a spawn gate on the calling session
//!   unless the policy allows, then asks the authority to launch it and delegates the first
//!   task. Journaled per request id (retries and restarts never spawn twice). Without an
//!   authority: `spawn_unavailable`. A workstream with launch settings spawns through the
//!   node's own [`TopologySpawnAuthority`] instead ([`Node::enable_local_launch`]).
//!
//! Extension point for a later round (`transfer`): a new task mode and node-to-node methods on
//! the same journal/pump.

#![forbid(unsafe_code)]

mod approvals;
mod delivery;
mod diag;
mod external;
mod gate;
mod journal;
mod launch;
mod links;
mod node;
mod pair;
mod pump;
mod service;
mod spawn;
mod specs;
#[cfg(test)]
mod standalone_tests;
mod state;
mod transport;

pub use external::{external_session_id, External};
pub use launch::{TopologySpawnAuthority, WorkerMcp};
pub use links::{
    host_key_alias, link_backoff, master_path, DirectTransport, Links, LinksConfig,
    LINK_BACKOFF_INITIAL, LINK_BACKOFF_MAX,
};
pub use node::{Node, NodeConfig, MAX_WAIT};
pub use node::{PeerNeed, PeerNeeds};
pub use pair::{
    default_authorized_keys, default_host_key_files, detect_admin_keys, PairConfig, Pairing,
};
pub use service::{peer_gate, NodeService, PeerNodeService};
pub use spawn::{SpawnAuthority, UplinkSpawnAuthority};
pub use transport::{PeerTransport, RouteChanges, TransportError, UplinkTransport};
