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
use crate::transport::RouteChanges;

mod remote;
pub(crate) use remote::{admit_node_dismiss, admit_node_spawn};
#[cfg(test)]
mod remote_tests;

/// Builds the Wasl MCP server entry of a worker session (the front-end bound to that session
/// id). The node does not know how this host's MCP front-end is started; its daemon does.
pub type WorkerMcp = Arc<dyn Fn(&SessionId) -> McpServerConfig + Send + Sync>;

/// See the module docs. Holds the node weakly: the node holds it.
pub struct TopologySpawnAuthority {
    node: Weak<Inner>,
    sessions: SessionManager,
    discovery: Discovery,
    mcp: WorkerMcp,
    /// One start at a time per worker session id: a retried launch (the caller's own retry,
    /// or a call re-sent after a route change) may arrive while the first still creates the
    /// session, which is not visible yet; the second then waits and finds it.
    starting: std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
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
    /// Set when the worker starts on another host.
    remote: Option<Remote>,
}

/// Where a worker on another host is started: `host`'s launch spec `spec`.
struct Remote {
    host: String,
    spec: String,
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
            starting: Default::default(),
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
    /// open (spec, then the settings' defaults, then the parent's session). A worker on another
    /// host is checked against this workstream's limits only: that host fills in the rest from
    /// its launch spec.
    fn resolve(
        &self,
        node: &Node,
        parent: &AgentId,
        spec: &SpawnSpec,
    ) -> Result<Resolved, RpcError> {
        let other_host = spec
            .host
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty() && *h != node.host_id())
            .map(str::to_string);
        let caller = SessionId::parse(&parent.session)
            .and_then(|sid| self.sessions.snapshot(&sid).ok())
            .map(|s| (s.driver.to_string(), s.cwd.clone()));
        let st = node.lock();
        let (ws, launch) = Self::launch_of(&st, parent)?;
        if let Some(h) = &other_host {
            if !launch.hosts.iter().any(|x| x == h) {
                return Err(refused(format!(
                    "this workstream may not spawn workers on host {h} (its launch settings allow: \
                     {})",
                    if launch.hosts.is_empty() {
                        "this host only".to_string()
                    } else {
                        launch.hosts.join(", ")
                    }
                )));
            }
        }
        let (depth, parent_name) = Self::admit(&st, &ws, &launch, parent, spec)?;
        drop(st);
        let (driver, model, cwd, mode, remote) = match other_host {
            Some(host) => {
                let spec_name = spec
                    .launch
                    .as_deref()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .ok_or_else(|| {
                        refused(format!(
                            "name the launch spec of host {host} to start the worker from \
                             (launch)"
                        ))
                    })?
                    .to_string();
                // Filled in by that host from its spec; what the agent asked for is shown.
                let open = |v: &Option<String>| v.clone().unwrap_or_default();
                (
                    open(&spec.driver),
                    spec.model.clone(),
                    open(&spec.cwd),
                    spec.mode.clone(),
                    Some(Remote {
                        host,
                        spec: spec_name,
                    }),
                )
            }
            None => {
                let (driver, model, cwd, mode) = Self::fill(&launch, spec, caller)?;
                (driver, model, cwd, mode, None)
            }
        };
        Ok(Resolved {
            workstream: ws,
            launch,
            parent_name,
            driver,
            model,
            cwd,
            mode,
            depth,
            remote,
        })
    }

    /// Whether `parent` may add `spec`'s agent to `ws` under `launch` (spawn policy `deny`,
    /// unique name, agent count, depth, budget); its depth and the parent's name.
    fn admit(
        st: &State,
        ws: &str,
        launch: &LaunchSettings,
        parent: &AgentId,
        spec: &SpawnSpec,
    ) -> Result<(u32, String), RpcError> {
        if launch.spawn_policy == SpawnPolicy::Deny {
            return Err(refused(
                "spawning is turned off in this workstream (spawn policy: deny)",
            ));
        }
        let graph = st.effective(ws).unwrap_or_else(|| Topology {
            workstream: ws.to_string(),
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
        let depth = Self::depth(st, ws, parent) + 1;
        if depth > launch.max_depth {
            return Err(limit(format!(
                "a worker spawned here would be {depth} spawns deep; the workstream allows at \
                 most {}",
                launch.max_depth
            )));
        }
        if let Some(b) = graph.limits.budget_usd {
            let spent = st.spent.get(ws).copied().unwrap_or(0.0);
            if spent >= b {
                return Err(limit(format!(
                    "the workstream budget of ${b:.2} is used up (${spent:.2} reported)"
                )));
            }
        }
        Ok((depth, st.name_of(parent)))
    }

    /// Driver, model, working directory and mode of a worker started here: the spec's, else
    /// `launch`'s defaults, else (driver, cwd) of the `caller`'s session; checked against what
    /// `launch` allows.
    fn fill(
        launch: &LaunchSettings,
        spec: &SpawnSpec,
        caller: Option<(String, Option<String>)>,
    ) -> Result<(String, Option<String>, String, Option<String>), RpcError> {
        let pick = |a: &Option<String>, b: &Option<String>| {
            a.as_deref()
                .or(b.as_deref())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        };
        let (caller_driver, caller_cwd) = caller.unzip();
        let driver = pick(&spec.driver, &launch.defaults.driver)
            .or(caller_driver)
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
            .or(caller_cwd.flatten())
            .ok_or_else(|| refused("no working directory given and the caller's is not known"))?;
        let cwd = Self::allowed_cwd(&cwd, &launch.allowed_cwd_roots)?;
        let mode = pick(&spec.mode, &launch.defaults.mode);
        Ok((driver, model, cwd, mode))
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
        let slot = self
            .starting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(sid.0.clone())
            .or_default()
            .clone();
        let r = {
            let _one = slot.lock().await;
            self.create_member(m, driver, sid.clone()).await
        };
        // The last one out forgets the slot (a later start finds the session and returns).
        let mut starting = self.starting.lock().unwrap_or_else(|e| e.into_inner());
        if Arc::strong_count(&slot) == 2 {
            starting.remove(&sid.0);
        }
        r
    }

    async fn create_member(
        &self,
        m: &NodeMember,
        driver: &str,
        sid: SessionId,
    ) -> Result<(), RpcError> {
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

impl TopologySpawnAuthority {
    /// Record the member of an approved request on this host (durably) and start its session.
    async fn launch_here(
        &self,
        node: &Node,
        launch: &SpawnLaunch,
        r: Resolved,
    ) -> Result<(String, NodeMember), RpcError> {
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
            edge_policy: edge_policy(&r.launch, &launch.decision),
            cwd: Some(r.cwd.clone()),
            model: r.model.clone(),
            mode: r.mode.clone(),
            created_ms: now_ms(),
        };
        self.record_member(node, &r.workstream, &launch.decision, m.clone())
            .await?;
        self.start_member(&m, &r.driver).await?;
        Ok((r.workstream, m))
    }

    /// Journal `m` as a member of `ws` (with an "always allow" `decision` remembered), durable
    /// before any session exists: a restart finds it and does not launch a second one.
    async fn record_member(
        &self,
        node: &Node,
        ws: &str,
        decision: &SpawnDecision,
        m: NodeMember,
    ) -> Result<(), RpcError> {
        let acks = {
            let mut st = node.lock();
            let mut acks: Vec<Ack> = Self::remember_decision(node, &mut st, ws, decision)
                .into_iter()
                .collect();
            acks.push(node.put_member(&mut st, ws, m));
            acks
        };
        settle(acks).await
    }
}

/// Policy of the edge from a spawning agent to its worker.
fn edge_policy(launch: &LaunchSettings, decision: &SpawnDecision) -> EdgePolicy {
    if launch.handoffs_always_allow || matches!(decision, SpawnDecision::AlwaysAllowWithHandoffs) {
        EdgePolicy::AlwaysAllow
    } else {
        EdgePolicy::Ask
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

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::timeout;
    use wasit_core::{DriverRegistry, McpTransport};
    use wasit_runtime::{DiscoveryConfig, DriverOverride, RuntimeConfig, ShimLauncher};

    /// A temporary directory removed on drop.
    struct Dir(PathBuf);

    impl Dir {
        fn new(prefix: &str) -> Dir {
            static N: AtomicU32 = AtomicU32::new(0);
            let p = std::env::temp_dir().join(format!(
                "{prefix}-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            Dir(p)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn mkfifo(path: &Path) {
        let status = Command::new("mkfifo")
            .arg(path)
            .status()
            .expect("mkfifo executable");
        assert!(status.success(), "mkfifo failed for {:?}", path);
    }

    /// A shim script that writes to `started`, blocks on `release`, then reports ready and stays
    /// alive reading `keep`.
    fn write_blocking_shim(dir: &Path, started: &Path, release: &Path, keep: &Path) -> PathBuf {
        let shim = dir.join("shim.sh");
        fs::write(
            &shim,
            format!(
                "#! /usr/bin/env bash\nstarted=\"{}\"\nrelease=\"{}\"\nkeep=\"{}\"\necho started > \"${{started}}\"\nread _ < \"${{release}}\"\necho '{{\"ready\":true,\"pid\":123,\"child_pid\":123,\"seq\":1}}'\ncat < \"${{keep}}\"\n",
                started.display(),
                release.display(),
                keep.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o755)).unwrap();
        shim
    }

    fn member(host: &str, sid: &SessionId, driver: &str, cwd: &str) -> NodeMember {
        NodeMember {
            request_id: "r1".into(),
            card: PeerCard {
                agent: AgentId::new(host, sid.0.clone()),
                name: "worker".into(),
                driver: driver.into(),
                role: String::new(),
                description: String::new(),
                status: PeerStatus::Unknown,
            },
            spawned_by: AgentId::new(host, "parent"),
            edge_policy: EdgePolicy::Ask,
            cwd: Some(cwd.into()),
            model: None,
            mode: None,
            created_ms: 0,
        }
    }

    #[tokio::test]
    async fn concurrent_starts_share_one_session() {
        let dir = Dir::new("wasl-node-launch");
        let started = dir.0.join("started.fifo");
        let release = dir.0.join("release.fifo");
        let keep = dir.0.join("keep.fifo");
        for p in [&started, &release, &keep] {
            mkfifo(p);
        }
        let shim = write_blocking_shim(&dir.0, &started, &release, &keep);

        let data = dir.0.join("data");
        let sessions_dir = data.join("sessions");
        let mut cfg = RuntimeConfig::new(&data, ShimLauncher::binary(&shim));
        cfg.shim.ready_timeout = Duration::from_secs(30);
        cfg.overrides.insert(
            DriverId::new("claude"),
            DriverOverride {
                binary: Some("/bin/true".into()),
                env: Vec::new(),
            },
        );
        let sessions = SessionManager::new(cfg).await.unwrap();
        let discovery = Discovery::new(DiscoveryConfig::new(DriverRegistry::new()));
        let authority = Arc::new(TopologySpawnAuthority {
            node: Weak::new(),
            sessions: sessions.clone(),
            discovery,
            mcp: Arc::new(|_| McpServerConfig {
                name: "dummy".into(),
                transport: McpTransport::Stdio {
                    command: "/bin/true".into(),
                    args: Vec::new(),
                    env: Default::default(),
                },
                trusted: true,
                waits_for_user: false,
            }),
            starting: Default::default(),
        });

        let sid = SessionId::random();
        let member = member("host", &sid, "claude", dir.0.to_string_lossy().as_ref());
        let started_reader = tokio::task::spawn_blocking({
            let path = started.clone();
            move || {
                let file = fs::File::open(path)?;
                let mut buf = String::new();
                BufReader::new(file).read_line(&mut buf)?;
                Ok::<_, std::io::Error>(buf)
            }
        });

        let first = {
            let authority = authority.clone();
            let member = member.clone();
            tokio::spawn(async move { authority.start_member(&member, &member.card.driver).await })
        };

        let _ = timeout(Duration::from_secs(10), started_reader)
            .await
            .expect("started signal")
            .expect("started read");

        let second = {
            let authority = authority.clone();
            let member = member.clone();
            tokio::spawn(async move { authority.start_member(&member, &member.card.driver).await })
        };

        {
            let mut f = fs::OpenOptions::new().write(true).open(&release).unwrap();
            writeln!(f, "go").unwrap();
        }

        let keep_writer = fs::OpenOptions::new().write(true).open(&keep).unwrap();

        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        assert!(first.is_ok(), "{first:?}");
        assert!(second.is_ok(), "{second:?}");

        let snap = authority.sessions.snapshot(&sid).unwrap();
        assert_eq!(snap.id, sid);

        let mut rd = tokio::fs::read_dir(&sessions_dir).await.unwrap();
        let mut count = 0;
        while rd.next_entry().await.unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 1);

        drop(keep_writer);
    }
}

#[async_trait]
impl SpawnAuthority for TopologySpawnAuthority {
    async fn plan(&self, ask: SpawnAsk) -> Result<SpawnPlan, RpcError> {
        let node = self.node()?;
        let r = self.resolve(&node, &ask.parent, &ask.spec)?;
        let (host, driver, cwd) = match &r.remote {
            Some(at) => {
                let set_there = |v: &str| {
                    if v.is_empty() {
                        format!("as launch spec {} on {} sets", at.spec, at.host)
                    } else {
                        v.to_string()
                    }
                };
                (at.host.clone(), set_there(&r.driver), set_there(&r.cwd))
            }
            None => (node.host_id().to_string(), r.driver.clone(), r.cwd.clone()),
        };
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
            host: host.clone(),
            driver,
            model: r.model.clone(),
            cwd,
            mode: r.mode.clone(),
            workstream: r.workstream.clone(),
            new_workstream: false,
            details: serde_json::json!({
                "host_id": host,
                "launch": r.remote.as_ref().map(|at| at.spec.clone()),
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
        let (ws, member) = match existing {
            Some((ws, m)) => {
                if m.card.agent.host == node.host_id() {
                    self.start_member(&m, &m.card.driver).await?;
                }
                (ws, m)
            }
            None => {
                let mut r = self.resolve(&node, &launch.parent, &launch.spec)?;
                match r.remote.take() {
                    Some(at) => self.launch_remote(&node, &launch, r, at).await?,
                    None => self.launch_here(&node, &launch, r).await?,
                }
            }
        };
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
        if member.card.agent.host != node.host_id() {
            return self.dismiss_remote(&node, &member).await;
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

    fn changes(&self) -> Option<RouteChanges> {
        // Only launches on other hosts fail retryably: they wait for a route there.
        self.node().ok()?.transport()?.changes()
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
            SpawnPolicy::Ask => "every spawn asks the human",
            SpawnPolicy::Always => "spawns within the limits start at once",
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
            // Other hosts start workers from a launch spec of theirs (named in `launch`); what
            // it allows is known there only.
            hosts: std::iter::once(SpawnHost {
                id: node.host_id().to_string(),
                name: node.host_id().to_string(),
                drivers,
            })
            .chain(launch.hosts.iter().map(|h| SpawnHost {
                id: h.clone(),
                name: h.clone(),
                drivers: Vec::new(),
            }))
            .collect(),
            remaining: Some(remaining),
        })
    }
}
