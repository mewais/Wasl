//! Standalone Wasl (block 5): Wasl used without a supervisor (Marsad) — plain CLI sessions as
//! *external* agents, approvals the node holds itself, named launch specs other hosts may
//! spawn workers from, and a reloadable `wasl.toml`.
//!
//! | method | params | result | caller |
//! |---|---|---|---|
//! | [`crate::methods::LAUNCH_SPECS_SET`] | [`LaunchSpecs`] | [`LaunchSpecs`] | daemon endpoint only (config) |
//! | [`crate::methods::LAUNCH_SPECS_GET`] | — | [`LaunchSpecs`] | daemon endpoint only |
//! | [`crate::methods::NODE_SPAWN`] | [`NodeSpawnRequest`] | [`NodeSpawnReply`] | node → node (peer gate) |
//! | [`crate::methods::NODE_DISMISS`] | [`NodeDismissRequest`] | [`DismissReply`] | node → node (peer gate) |
//! | [`crate::methods::SPAWN_DECIDE`] | [`SpawnDecide`] | [`DecideAck`] | MCP front-end, `wasl gates` |
//! | [`crate::methods::EXTERNAL_ATTACH`] | [`ExternalAttach`] | [`ExternalAttached`] | MCP front-end (`wasl mcp --name`) |
//! | [`crate::links::methods::LINK_CLAIM_SIGN_IN`] | [`ClaimSignIn`] | [`SignInClaim`] | MCP front-end |
//! | [`crate::daemon::CONFIG_RELOAD`] | — | [`ConfigApplied`] | `wasl reload` |
//!
//! [`crate::topics::APPROVALS`] (not resumable: a subscription starts with
//! [`ApprovalsEvent::Snapshot`]) lists every approval the node holds itself because no
//! supervisor answers it (handoffs pending with [`crate::ApprovalVia::Elicitation`], spawns
//! asking with the same). The first answer wins; later answers get `already_answered`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use wasit_core::GateChoice;

use crate::{AgentId, DismissReply, LaunchSettings, PeerCard, SpawnDecision, SpawnSpec};
use crate::{TaskId, TopologyApplied};

/// The launch specs of this host, by name: what other hosts may ask this node to start
/// ([`crate::methods::NODE_SPAWN`] names one in `launch`). Each spec's
/// [`LaunchSettings::allow_from`] lists the hosts allowed to use it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LaunchSpecs {
    #[serde(default)]
    pub specs: BTreeMap<String, LaunchSettings>,
}

/// [`crate::methods::NODE_SPAWN`]: idempotent by `request_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct NodeSpawnRequest {
    pub request_id: String,
    /// The caller's workstream (the target joins a workstream of this id).
    pub workstream: String,
    /// The asking agent (on the calling host).
    pub parent: PeerCard,
    /// Name of a launch spec of the target.
    pub launch: String,
    pub spec: SpawnSpec,
    /// How the caller's side approved it.
    pub decision: SpawnDecision,
}

/// Result of [`crate::methods::NODE_SPAWN`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct NodeSpawnReply {
    pub agent: AgentId,
    pub name: String,
    pub driver: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}

/// [`crate::methods::NODE_DISMISS`] (result [`DismissReply`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct NodeDismissRequest {
    /// The agent that had it spawned.
    pub parent: AgentId,
    /// The worker to stop.
    pub agent: AgentId,
}

/// Keeps [`DismissReply`] the documented result of [`crate::methods::NODE_DISMISS`].
pub type NodeDismissReply = DismissReply;

/// [`crate::methods::SPAWN_DECIDE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SpawnDecide {
    /// The session that asked for the spawn (on this host).
    pub from: String,
    pub request_id: String,
    pub decision: SpawnDecision,
}

/// Result of [`crate::methods::SPAWN_DECIDE`]: `already_answered` when the spawn had been decided
/// before (the decision given was not applied).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct DecideAck {
    #[serde(default)]
    pub already_answered: bool,
}

/// [`crate::methods::EXTERNAL_ATTACH`]: the same name always maps to the same session id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ExternalAttach {
    pub name: String,
    /// The CLI it runs in (informational).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

/// Result of [`crate::methods::EXTERNAL_ATTACH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ExternalAttached {
    pub agent: AgentId,
    /// The session id (what `from` is in the agent's requests).
    pub session: String,
}

/// What an approval decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum ApprovalKind {
    /// A delegation; `id` is the task id (answer with `wasl.task.decide`).
    Handoff,
    /// A spawn; `id` is the request id (answer with [`crate::methods::SPAWN_DECIDE`]).
    Spawn,
}

/// Longest [`Approval::summary`] (characters).
pub const APPROVAL_SUMMARY_MAX: usize = 300;

/// One approval the node holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct Approval {
    pub id: String,
    pub kind: ApprovalKind,
    /// The asking agent.
    pub from: AgentId,
    pub from_name: String,
    /// The receiving peer (handoff) or the requested agent's name (spawn).
    pub to_name: String,
    /// The instruction or the spawn's role, at most [`APPROVAL_SUMMARY_MAX`] characters.
    pub summary: String,
    pub choices: Vec<GateChoice>,
}

/// An event of [`crate::topics::APPROVALS`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum ApprovalsEvent {
    /// Every approval held now; always the first event of a subscription.
    Snapshot {
        items: Vec<Approval>,
    },
    Added {
        item: Approval,
    },
    /// No longer held: `by` is the chosen choice id, or how it ended without an answer
    /// (`withdrawn`, `expired`, `cancelled`).
    Resolved {
        id: String,
        by: String,
    },
}

/// [`crate::links::methods::LINK_CLAIM_SIGN_IN`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ClaimSignIn {
    pub host: String,
    /// The [`crate::LinkView::episode`] the caller saw.
    pub episode: u64,
}

/// Result of [`crate::links::methods::LINK_CLAIM_SIGN_IN`]: `granted` to exactly one claim per episode,
/// and only while the link is in that episode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SignInClaim {
    pub granted: bool,
}

/// Result of [`crate::daemon::CONFIG_RELOAD`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ConfigApplied {
    /// The file read.
    pub path: String,
    pub workstreams: Vec<TopologyApplied>,
    /// Workstreams the file no longer declares (ids).
    #[serde(default)]
    pub removed: Vec<String>,
    /// Peers whose connection the file set.
    #[serde(default)]
    pub peers: Vec<String>,
    /// Launch spec names in force.
    #[serde(default)]
    pub launch_specs: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

impl Approval {
    /// The id of the task a handoff approval is about (`None` for a spawn).
    pub fn task(&self) -> Option<TaskId> {
        matches!(self.kind, ApprovalKind::Handoff).then(|| TaskId(self.id.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approvals_events_have_their_wire_shape() {
        let e = ApprovalsEvent::Resolved {
            id: "t1".into(),
            by: "allow_once".into(),
        };
        assert_eq!(
            serde_json::to_value(&e).unwrap(),
            serde_json::json!({"event":"resolved","id":"t1","by":"allow_once"})
        );
        let a: DecideAck = serde_json::from_str("{}").unwrap();
        assert!(!a.already_answered);
        let s: LaunchSpecs = serde_json::from_str("{}").unwrap();
        assert!(s.specs.is_empty());
    }
}
