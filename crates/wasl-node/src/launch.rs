//! The node's own spawn authority for workstreams with launch settings
//! ([`wasl_proto::LaunchSettings`]): requests are checked against the settings, workers are
//! launched through this host's [`SessionManager`] and recorded as node members of the
//! workstream (see [`wasl_proto::launch`]).
//!
//! A launch is idempotent by request id: the member is journaled — with a session id chosen
//! before anything starts — and only then is the session created under that id. A retried
//! launch (after a restart, or a lost reply) finds the member and creates its session only if
//! it does not exist yet; a create refused because the id is taken means the earlier attempt
//! got there.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use wasit_control::RpcError;
use wasit_core::{AgentConfig, DriverId, McpServerConfig};
use wasit_runtime::wire::{CreateSession, SessionId};
use wasit_runtime::{Discovery, SessionManager};
use wasl_proto::{
    codes, AgentId, DismissAsk, DismissReply, EdgePolicy, LaunchSettings, NodeMember, PeerCard,
    PeerStatus, SpawnApproval, SpawnAsk, SpawnDecision, SpawnDriver, SpawnHost, SpawnLaunch,
    SpawnLaunched, SpawnPlan, SpawnPolicy, SpawnSpec, Spawnable, SpawnableAsk, Topology,
};

use crate::journal::{durable, Ack, Rec};
use crate::node::{err, now_ms, Inner, Node};
use crate::spawn::SpawnAuthority;
use crate::state::State;

/// Builds the Wasl MCP server entry of a worker session (the front-end bound to that session
/// id). The node does not know how this host's MCP front-end is started; its daemon does.
pub type WorkerMcp = Arc<dyn Fn(&SessionId) -> McpServerConfig + Send + Sync>;

/// The refusal for a worker on another host.
const OTHER_HOST: &str = "workers on another host are not available yet";

/// See the module docs. Holds the node weakly: the node holds it.
pub struct TopologySpawnAuthority {
    node: Weak<Inner>,
    sessions: SessionManager,
    discovery: Discovery,
    mcp: WorkerMcp,
}

/// A request resolved against its workstream's launch settings.
struct Resolved {
    workstream: String,
    launch: LaunchSettings,
    parent_name: String,
    driver: String,
    model: Option<String>,
    cwd: String,
    mode: Option<String>,
    depth: u32,
}

fn refused(msg: impl Into<String>) -> RpcError {
    err(codes::SPAWN_REFUSED, msg)
}

fn limit(msg: impl Into<String>) -> RpcError {
    err(codes::SPAWN_LIMIT, msg)
}

impl TopologySpawnAuthority {
    pub(crate) fn new(
        node: &Node,
        sessions: SessionManager,
        discovery: Discovery,
        mcp: WorkerMcp,
    ) -> Self {
        TopologySpawnAuthority {
            node: Arc::downgrade(&node.inner),
            sessions,
            discovery,
            mcp,
        }
    }

    fn node(&self) -> Result<Node, RpcError> {
        self.node
            .upgrade()
            .map(|inner| Node { inner })
            .ok_or_else(|| err(codes::IO, "the node is shutting down"))
    }

    /// The parent's workstream and its launch settings.
    fn launch_of(st: &State, parent: &AgentId) -> Result<(String, LaunchSettings), RpcError> {
        let ws = st.workstream_of(parent).ok_or_else(|| {
            err(
                codes::SPAWN_UNAVAILABLE,
                "spawning is not available: the caller is in no workstream",
            )
        })?;
        let launch = st
            .topo
            .get(&ws)
            .and_then(|t| t.launch.clone())
            .ok_or_else(|| {
                err(
                    codes::SPAWN_UNAVAILABLE,
                    "spawning is not available: the workstream has no launch settings",
                )
            })?;
        Ok((ws, launch))
    }

    /// How deep `agent` is in the spawn tree of `ws`: 0 for a declared peer.
    fn depth(st: &State, ws: &str, agent: &AgentId) -> u32 {
        let mut depth = 0;
        let mut at = agent.clone();
        // Bounded by the member count: a member's parent is recorded before it.
        let members = st.members_of(ws).count();
        while let Some(m) = st.member(ws, &at) {
            depth += 1;
            if depth as usize > members {
                break;
            }
            at = m.spawned_by.clone();
        }
        depth
    }

    /// Check `spec` from `parent` against the workstream's settings and fill in what it leaves
    /// open (spec, then the settings' defaults, then the parent's session).
    fn resolve(
        &self,
        node: &Node,
        parent: &AgentId,
        spec: &SpawnSpec,
    ) -> Result<Resolved, RpcError> {
        if let Some(h) = spec
            .host
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty())
        {
            if h != node.host_id() {
                return Err(refused(OTHER_HOST));
            }
        }
        let parent_snapshot =
            SessionId::parse(&parent.session).and_then(|sid| self.sessions.snapshot(&sid).ok());
        let st = node.lock();
        let (ws, launch) = Self::launch_of(&st, parent)?;
        if launch.spawn_policy == SpawnPolicy::Deny {
            return Err(refused(
                "spawning is turned off in this workstream (spawn policy: deny)",
            ));
        }
        let graph = st.effective(&ws).unwrap_or_else(|| Topology {
            workstream: ws.clone(),
            version: 0,
            peers: Vec::new(),
            edges: Vec::new(),
            limits: Default::default(),
            paused: false,
            launch: None,
            node_members: Default::default(),
        });
        if graph
            .peers
            .iter()
            .any(|p| p.name.eq_ignore_ascii_case(spec.name.trim()))
        {
            return Err(refused(format!(
                "the workstream already has an agent named {:?}",
                spec.name.trim()
            )));
        }
        if graph.peers.len() as u64 >= u64::from(launch.max_agents) {
            return Err(limit(format!(
                "the workstream has {} agents; its launch settings allow at most {}",
                graph.peers.len(),
                launch.max_agents
            )));
        }
        let depth = Self::depth(&st, &ws, parent) + 1;
        if depth > launch.max_depth {
            return Err(limit(format!(
                "a worker spawned here would be {depth} spawns deep; the workstream allows at \
                 most {}",
                launch.max_depth
            )));
        }
        if let Some(b) = graph.limits.budget_usd {
            let spent = st.spent.get(&ws).copied().unwrap_or(0.0);
            if spent >= b {
                return Err(limit(format!(
                    "the workstream budget of ${b:.2} is used up (${spent:.2} reported)"
                )));
            }
        }
        let parent_name = st.name_of(parent);
        drop(st);

        let pick = |a: &Option<String>, b: &Option<String>| {
            a.as_deref()
                .or(b.as_deref())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        };
        let driver = pick(&spec.driver, &launch.defaults.driver)
            .or_else(|| parent_snapshot.as_ref().map(|s| s.driver.to_string()))
            .ok_or_else(|| refused("no driver given and the caller's is not known"))?;
        if !launch.allowed_drivers.is_empty() && !launch.allowed_drivers.contains(&driver) {
            return Err(refused(format!(
                "driver {driver:?} is not allowed here (allowed: {})",
                launch.allowed_drivers.join(", ")
            )));
        }
        let model = pick(&spec.model, &launch.defaults.model);
        if let Some(m) = &model {
            if !launch.allowed_models.is_empty() && !launch.allowed_models.contains(m) {
                return Err(refused(format!(
                    "model {m:?} is not allowed here (allowed: {})",
                    launch.allowed_models.join(", ")
                )));
            }
        }
        let cwd = pick(&spec.cwd, &launch.defaults.cwd)
            .or_else(|| parent_snapshot.as_ref().and_then(|s| s.cwd.clone()))
            .ok_or_else(|| refused("no working directory given and the caller's is not known"))?;
        let cwd = Self::allowed_cwd(&cwd, &launch.allowed_cwd_roots)?;
        let mode = pick(&spec.mode, &launch.defaults.mode);
        Ok(Resolved {
            workstream: ws,
            launch,
            parent_name,
            driver,
            model,
            cwd,
            mode,
            depth,
        })
    }

    /// `cwd`, canonical, when it lies under one of `roots` (none = anywhere). A directory that
    /// does not exist cannot be checked and is refused.
    fn allowed_cwd(cwd: &str, roots: &[String]) -> Result<String, RpcError> {
        if roots.is_empty() {
            return Ok(cwd.to_string());
        }
        let real = std::fs::canonicalize(cwd)
            .map_err(|e| refused(format!("working directory {cwd:?} cannot be used: {e}")))?;
        let inside = roots
            .iter()
            .filter_map(|r| std::fs::canonicalize(Path::new(r)).ok())
            .any(|r: PathBuf| real.starts_with(r));
        if !inside {
            return Err(refused(format!(
                "working directory {cwd:?} is outside the directories allowed here ({})",
                roots.join(", ")
            )));
        }
        Ok(real.to_string_lossy().into_owned())
    }

    /// The member launched for `request_id` in `ws`, if any.
    fn member_for(st: &State, ws: &str, request_id: &str) -> Option<NodeMember> {
        st.members_of(ws)
            .find(|m| m.request_id == request_id)
            .cloned()
    }

    /// Start the member's session unless it exists ("id taken" = an earlier attempt did).
    async fn start_member(&self, m: &NodeMember, driver: &str) -> Result<(), RpcError> {
        let sid = SessionId(m.card.agent.session.clone());
        if self.sessions.snapshot(&sid).is_ok() {
            return Ok(());
        }
        let mut req = CreateSession::new(DriverId::new(driver));
        req.id = Some(sid.clone());
        req.cwd = m.cwd.clone();
        req.model = m.model.clone();
        req.mode = m.mode.clone();
        req.name = Some(m.card.name.clone());
        req.config = AgentConfig {
            mcp_servers: vec![(self.mcp)(&sid)],
            ..AgentConfig::default()
        };
        match self.sessions.create(req).await {
            Ok(_) => Ok(()),
            Err(_) if self.sessions.snapshot(&sid).is_ok() => Ok(()),
            Err(e) => Err(RpcError::internal(format!(
                "the worker could not be started: {e}"
            ))),
        }
    }

    /// The workstream's effective graph, for the launch reply.
    fn graph(node: &Node, ws: &str) -> Result<Topology, RpcError> {
        node.lock()
            .effective(ws)
            .ok_or_else(|| refused("the workstream was removed meanwhile"))
    }

    /// A gate answer of "always allow" becomes the workstream's local spawn policy (journaled,
    /// no version bump: a supervisor's next push decides again).
    fn remember_decision(
        node: &Node,
        st: &mut State,
        ws: &str,
        decision: &SpawnDecision,
    ) -> Option<Ack> {
        let handoffs = match decision {
            SpawnDecision::AlwaysAllow => false,
            SpawnDecision::AlwaysAllowWithHandoffs => true,
            _ => return None,
        };
        let t = st.topo.get_mut(ws)?;
        let launch = t.launch.as_mut()?;
        launch.spawn_policy = SpawnPolicy::Always;
        launch.handoffs_always_allow |= handoffs;
        let t = t.clone();
        let rev = st.next_rev();
        Some(
            node.inner
                .journal
                .submit(rev, now_ms(), Rec::Topology(Box::new(t))),
        )
    }
}

async fn settle(acks: Vec<Ack>) -> Result<(), RpcError> {
    for a in acks {
        durable(a)
            .await
            .map_err(|e| err(codes::IO, e.to_string()))?;
    }
    Ok(())
}

#[async_trait]
impl SpawnAuthority for TopologySpawnAuthority {
    async fn plan(&self, ask: SpawnAsk) -> Result<SpawnPlan, RpcError> {
        let node = self.node()?;
        let r = self.resolve(&node, &ask.parent, &ask.spec)?;
        let approval = match r.launch.spawn_policy {
            SpawnPolicy::Always => SpawnApproval::Allowed,
            _ => SpawnApproval::Ask,
        };
        Ok(SpawnPlan {
            approval,
            from: if r.parent_name.is_empty() {
                ask.parent.to_string()
            } else {
                r.parent_name.clone()
            },
            name: ask.spec.name.trim().to_string(),
            role: ask.spec.role.clone(),
            host: node.host_id().to_string(),
            driver: r.driver.clone(),
            model: r.model.clone(),
            cwd: r.cwd.clone(),
            mode: r.mode.clone(),
            workstream: r.workstream.clone(),
            new_workstream: false,
            details: serde_json::json!({
                "host_id": node.host_id(),
                "driver": r.driver,
                "workstream": r.workstream,
                "depth": r.depth,
                "max_depth": r.launch.max_depth,
                "max_agents": r.launch.max_agents,
            }),
        })
    }

    async fn launch(&self, launch: SpawnLaunch) -> Result<SpawnLaunched, RpcError> {
        let node = self.node()?;
        // A retry: the member was recorded by an earlier attempt.
        let existing = {
            let st = node.lock();
            st.workstream_of(&launch.parent)
                .and_then(|ws| Self::member_for(&st, &ws, &launch.request_id).map(|m| (ws, m)))
        };
        let (ws, member, driver) = match existing {
            Some((ws, m)) => {
                let driver = m.card.driver.clone();
                (ws, m, driver)
            }
            None => {
                let r = self.resolve(&node, &launch.parent, &launch.spec)?;
                let edge_policy = if r.launch.handoffs_always_allow
                    || matches!(launch.decision, SpawnDecision::AlwaysAllowWithHandoffs)
                {
                    EdgePolicy::AlwaysAllow
                } else {
                    EdgePolicy::Ask
                };
                let sid = SessionId::random();
                let m = NodeMember {
                    request_id: launch.request_id.clone(),
                    card: PeerCard {
                        agent: AgentId::new(node.host_id(), sid.0.clone()),
                        name: launch.spec.name.trim().to_string(),
                        driver: r.driver.clone(),
                        role: launch.spec.role.clone(),
                        description: String::new(),
                        status: PeerStatus::Unknown,
                    },
                    spawned_by: launch.parent.clone(),
                    edge_policy,
                    cwd: Some(r.cwd.clone()),
                    model: r.model.clone(),
                    mode: r.mode.clone(),
                    created_ms: now_ms(),
                };
                let acks = {
                    let mut st = node.lock();
                    let mut acks: Vec<Ack> =
                        Self::remember_decision(&node, &mut st, &r.workstream, &launch.decision)
                            .into_iter()
                            .collect();
                    acks.push(node.put_member(&mut st, &r.workstream, m.clone()));
                    acks
                };
                // Durable before the session exists: a restart finds it and does not launch
                // a second one.
                settle(acks).await?;
                (r.workstream, m, r.driver)
            }
        };
        self.start_member(&member, &driver).await?;
        Ok(SpawnLaunched {
            agent: member.card.agent.clone(),
            name: member.card.name.clone(),
            workstream: ws.clone(),
            topology: Self::graph(&node, &ws)?,
        })
    }

    async fn dismiss(&self, ask: DismissAsk) -> Result<DismissReply, RpcError> {
        let node = self.node()?;
        let member = {
            let st = node.lock();
            let (ws, _) = Self::launch_of(&st, &ask.parent)?;
            let found = st
                .members_of(&ws)
                .find(|m| {
                    m.card.agent.to_string() == ask.peer
                        || m.card.name.eq_ignore_ascii_case(&ask.peer)
                })
                .cloned();
            found.ok_or_else(|| {
                err(
                    codes::NOT_SPAWNED_BY_CALLER,
                    format!("{:?} is not an agent spawned in this workstream", ask.peer),
                )
            })?
        };
        if member.spawned_by != ask.parent {
            return Err(err(
                codes::NOT_SPAWNED_BY_CALLER,
                format!("{} was not spawned by the caller", member.card.name),
            ));
        }
        let sid = SessionId(member.card.agent.session.clone());
        self.sessions.stop(&sid).await.map_err(|e| {
            RpcError::internal(format!("{} could not be stopped: {e}", member.card.name))
        })?;
        Ok(DismissReply {
            agent: member.card.agent,
            name: member.card.name,
        })
    }

    async fn spawnable(&self, ask: SpawnableAsk) -> Result<Spawnable, RpcError> {
        let node = self.node()?;
        let (launch, remaining) = {
            let st = node.lock();
            let (ws, launch) = Self::launch_of(&st, &ask.parent)?;
            let agents = st.effective(&ws).map_or(0, |t| t.peers.len()) as u32;
            (launch.clone(), launch.max_agents.saturating_sub(agents))
        };
        let note = match launch.spawn_policy {
            SpawnPolicy::Deny => {
                return Ok(Spawnable::unavailable(
                    "spawning is turned off in this workstream",
                ))
            }
            SpawnPolicy::Ask => "every spawn asks the human; workers start on this host",
            SpawnPolicy::Always => "spawns within the limits start at once, on this host",
        };
        let drivers = self
            .discovery
            .inventory(None)
            .drivers
            .into_iter()
            .filter(|d| d.installed && d.error.is_none())
            .filter(|d| {
                launch.allowed_drivers.is_empty()
                    || launch.allowed_drivers.contains(&d.driver.to_string())
            })
            .map(|d| SpawnDriver {
                id: d.driver.to_string(),
                name: d.display_name,
                models: d
                    .models
                    .into_iter()
                    .map(|m| m.id)
                    .filter(|m| {
                        launch.allowed_models.is_empty() || launch.allowed_models.contains(m)
                    })
                    .collect(),
            })
            .collect();
        Ok(Spawnable {
            available: remaining > 0,
            note: note.into(),
            hosts: vec![SpawnHost {
                id: node.host_id().to_string(),
                name: node.host_id().to_string(),
                drivers,
            }],
            remaining: Some(remaining),
        })
    }
}
