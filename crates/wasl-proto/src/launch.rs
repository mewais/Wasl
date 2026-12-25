//! Launch settings of a workstream and the agents a node created in it.
//!
//! A workstream whose [`Topology::launch`](crate::Topology::launch) is set lets its agents
//! spawn workers on the node itself, without a supervisor's spawn authority: the node checks
//! each request against these settings and launches the worker through its session manager.
//! What it launched is a [`NodeMember`] of the workstream: owned by the node (a pushed
//! topology's `node_members` are ignored), journaled, and part of the workstream's effective
//! graph until the supervisor pushes peers that contain the agent (it is then an ordinary
//! peer) or removes the workstream.

use serde::{Deserialize, Serialize};

use crate::{AgentId, EdgePolicy, PeerCard};

/// Whether a spawn needs the human.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum SpawnPolicy {
    /// Every spawn raises a spawn gate on the asking session.
    #[default]
    Ask,
    /// Spawns within the limits launch without asking.
    Always,
    /// No spawns.
    Deny,
}

/// What a spawn request leaves open is filled in from here (then from the asking session).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct MemberDefaults {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}

/// How a workstream's agents may spawn workers on their node. The workstream's spending cap
/// stays [`Limits::budget_usd`](crate::Limits::budget_usd).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LaunchSettings {
    #[serde(default)]
    pub spawn_policy: SpawnPolicy,
    /// Handoffs to spawned agents go without asking (their edges are `always_allow`).
    #[serde(default)]
    pub handoffs_always_allow: bool,
    /// Most agents in the workstream's effective graph (declared peers and node members).
    #[serde(default = "default_max_agents")]
    pub max_agents: u32,
    /// Deepest spawn chain: an agent spawned by a declared peer has depth 1.
    #[serde(default = "default_max_depth")]
    pub max_depth: u32,
    /// Drivers a spawn may use; empty = any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_drivers: Vec<String>,
    /// Models a spawn may ask for; empty = any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_models: Vec<String>,
    /// Directories a worker's working directory must lie under; empty = any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_cwd_roots: Vec<String>,
    #[serde(default)]
    pub defaults: MemberDefaults,
    /// In a named launch spec ([`crate::LaunchSpecs`]): the host ids whose agents may ask this
    /// host to start a worker from it (`wasl.node.spawn`); empty = none. Unused in a
    /// workstream's own settings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_from: Vec<String>,
    /// Other hosts (ids) this workstream's agents may spawn on, through a launch spec there;
    /// empty = this host only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<String>,
}

fn default_max_agents() -> u32 {
    8
}

fn default_max_depth() -> u32 {
    2
}

impl Default for LaunchSettings {
    fn default() -> Self {
        LaunchSettings {
            spawn_policy: SpawnPolicy::default(),
            handoffs_always_allow: false,
            max_agents: default_max_agents(),
            max_depth: default_max_depth(),
            allowed_drivers: Vec::new(),
            allowed_models: Vec::new(),
            allowed_cwd_roots: Vec::new(),
            defaults: MemberDefaults::default(),
            allow_from: Vec::new(),
            hosts: Vec::new(),
        }
    }
}

/// An agent the node launched into a workstream (see the module docs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct NodeMember {
    /// The spawn request that launched it (its idempotency key).
    pub request_id: String,
    pub card: PeerCard,
    /// The agent that asked for it: the graph has an edge from it to this one.
    pub spawned_by: AgentId,
    /// Policy of that edge.
    pub edge_policy: EdgePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    pub created_ms: u64,
}
