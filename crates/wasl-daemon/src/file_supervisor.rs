//! The file supervisor: applies `wasl.toml` ([`crate::config`]) to this daemon. It is a client
//! of the daemon's own endpoint (role [`ROLE`], which is not a supervisor role: attaching it
//! changes no approval), so it holds no more power than any local client and the node sees its
//! pushes like anyone's. It applies once the daemon is ready and on `wasl.config.reload`, never
//! on its own: nothing watches the file.
//!
//! Each apply reads and validates the whole file before it changes anything; a file that does
//! not read is refused with `config` and nothing is applied. Then, in order:
//!
//! * the launch specs (`wasl.launch_specs.set`, only when they differ from those in force);
//! * each `[peers.<h>]` whose entry changed since the last apply: an address sets the link's
//!   candidates, a `command` its custom connection. Only a custom connection the file set is
//!   ever cleared by it (`custom_from_file`): one set by hand (`wasl peer set-connection`)
//!   survives every reload. A peer the file no longer names loses its candidates (and the
//!   file's custom connection);
//! * each `[[workstream]]` (id `file:<name>`), resolved against this host's sessions; its
//!   version is bumped only when its resolved graph changed, so a reload of an unchanged file
//!   pushes the same versions and the node reports `changed: false`. A workstream that does not
//!   resolve (or that the node refuses) is skipped with a warning and what was in force stays;
//!   one the file no longer declares is removed.
//!
//! The workstreams name this host's sessions, so they are also resolved again — from the file
//! as last applied, not re-read — whenever this host's sessions come, go or are renamed
//! ([`FileSupervisor::watch_sessions`]): an agent the file names joins its workstream when its
//! session is created, not only at the next reload.
//!
//! What was applied is kept in `<data>/wasl/file-supervisor.json`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use wasit_control::{
    local_endpoint, CallContext, CallError, ClientOptions, ControlClient, Cursor, EventStream,
    Hello, RequestOpts, RpcError, Service,
};
use wasit_runtime::wire::{
    methods as rt, topics as rt_topics, HostEvent, SessionList, SessionSnapshot,
};
use wasl_proto::daemon::CONFIG_RELOAD;
use wasl_proto::links::methods as link;
use wasl_proto::{
    codes, methods, ConfigApplied, LaunchSpecs, SetCandidatesRequest, SetConnectionRequest,
    Topology, TopologyApplied, TopologyList,
};

use crate::config::{self, Config, PeerRoute, SessionInfo, WORKSTREAM_PREFIX};

/// The connection role of the file supervisor.
pub(crate) const ROLE: &str = "file-supervisor";

/// The route [`ConfigService`] is registered under (more specific than the node's `wasl.`).
pub(crate) const ROUTES: &[&str] = &["wasl.config."];

/// How long one request to the own daemon may take.
const CALL_DEADLINE: Duration = Duration::from_secs(60);

/// What was applied, kept across restarts (`file-supervisor.json`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(crate) struct State {
    /// By workstream id.
    #[serde(default)]
    pub applied: BTreeMap<String, Applied>,
    /// The hash of each peer entry the file set, by host.
    #[serde(default)]
    pub peers: BTreeMap<String, String>,
    /// Hosts whose custom connection came from the file (the only ones a reload clears).
    #[serde(default)]
    pub custom_from_file: BTreeSet<String>,
}

/// One workstream as last pushed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Applied {
    pub hash: String,
    pub version: u64,
}

/// A change to one peer's link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PeerAction {
    Candidates(SetCandidatesRequest),
    Custom(SetConnectionRequest),
}

/// A content hash (64-bit FNV-1a of the JSON form): fixed across builds, unlike `std`'s.
pub(crate) fn hash_of(v: &impl Serialize) -> String {
    let bytes = serde_json::to_vec(v).unwrap_or_default();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// The version to push a workstream of content `hash` at: the last one when the content is
/// unchanged, else one past both the last and the one in force on the node.
pub(crate) fn next_version(prev: Option<&Applied>, hash: &str, in_force: Option<u64>) -> u64 {
    match prev {
        Some(p) if p.hash == hash => p.version,
        _ => prev.map_or(0, |p| p.version).max(in_force.unwrap_or(0)) + 1,
    }
}

/// The link changes that bring the peers from `state` to `file`, per host, each with the
/// state entry it leaves (`None`: the host is no longer the file's). A custom connection is
/// cleared only where the file had set it.
pub(crate) fn plan_peers(
    state: &State,
    file: &BTreeMap<String, PeerRoute>,
) -> Vec<(String, Vec<PeerAction>, Option<String>)> {
    let mut plan = Vec::new();
    let clear_custom = |host: &str| SetConnectionRequest {
        host: host.to_string(),
        custom: None,
    };
    for (host, route) in file {
        let hash = hash_of(route);
        if state.peers.get(host) == Some(&hash) {
            continue;
        }
        let actions = match route {
            PeerRoute::Candidate(c) => {
                let mut a = vec![PeerAction::Candidates(SetCandidatesRequest {
                    host: host.clone(),
                    candidates: vec![c.clone()],
                })];
                if state.custom_from_file.contains(host) {
                    a.push(PeerAction::Custom(clear_custom(host)));
                }
                a
            }
            PeerRoute::Command(argv) => vec![PeerAction::Custom(SetConnectionRequest {
                host: host.clone(),
                custom: Some(argv.clone()),
            })],
        };
        plan.push((host.clone(), actions, Some(hash)));
    }
    for host in state.peers.keys().filter(|h| !file.contains_key(*h)) {
        let mut a = vec![PeerAction::Candidates(SetCandidatesRequest {
            host: host.clone(),
            candidates: Vec::new(),
        })];
        if state.custom_from_file.contains(host) {
            a.push(PeerAction::Custom(clear_custom(host)));
        }
        plan.push((host.clone(), a, None));
    }
    plan
}

/// Applies `wasl.toml` to this daemon (see the module docs). One apply at a time.
pub(crate) struct FileSupervisor {
    config: PathBuf,
    state_file: PathBuf,
    host_id: String,
    socket: PathBuf,
    hello: Hello,
    client: Mutex<Option<ControlClient>>,
    /// The file as last applied (`None` before the first apply that read it).
    applied: Mutex<Option<Config>>,
}

impl FileSupervisor {
    /// `hello` is this build's client hello; its role is replaced with [`ROLE`].
    pub(crate) fn new(
        config: PathBuf,
        node_dir: &Path,
        host_id: String,
        socket: PathBuf,
        mut hello: Hello,
    ) -> Arc<Self> {
        hello.role = ROLE.to_string();
        Arc::new(FileSupervisor {
            config,
            state_file: node_dir.join("file-supervisor.json"),
            host_id,
            socket,
            hello,
            client: Mutex::new(None),
            applied: Mutex::new(None),
        })
    }

    /// Reads, validates and applies the file.
    pub(crate) async fn apply(&self) -> Result<ConfigApplied, RpcError> {
        let mut client = self.client.lock().await;
        let cfg = config::load(&self.config).map_err(|e| RpcError::new(codes::CONFIG, e.0))?;
        let c = self.connected(&mut client).await?;
        let mut state = self.load_state();
        let mut out = ConfigApplied {
            path: self.config.display().to_string(),
            ..ConfigApplied::default()
        };
        let r = self.apply_with(c, &cfg, &mut state, &mut out).await;
        *self.applied.lock().await = Some(cfg);
        // What went through is recorded even when a later step failed.
        let saved = self.save_state(&state);
        r?;
        saved.map_err(|e| {
            RpcError::new(
                codes::IO,
                format!("cannot write {}: {e}", self.state_file.display()),
            )
        })?;
        Ok(out)
    }

    /// The workstreams of the file as last applied, resolved against this host's sessions now
    /// and pushed where they changed. Nothing before the first apply.
    pub(crate) async fn resolve_again(&self) -> Result<ConfigApplied, RpcError> {
        let mut client = self.client.lock().await;
        let Some(cfg) = self.applied.lock().await.clone() else {
            return Ok(ConfigApplied::default());
        };
        let c = self.connected(&mut client).await?;
        let mut state = self.load_state();
        let mut out = ConfigApplied {
            path: self.config.display().to_string(),
            ..ConfigApplied::default()
        };
        let sessions = session_infos(c).await?;
        let in_force: TopologyList = call(c, methods::TOPOLOGY_GET, Value::Null).await?;
        let resolved = resolve_all(&cfg, &self.host_id, &sessions, &mut out);
        Self::push_workstreams(c, &cfg, resolved, &in_force, &mut state, &mut out).await;
        self.save_state(&state).map_err(|e| {
            RpcError::new(
                codes::IO,
                format!("cannot write {}: {e}", self.state_file.display()),
            )
        })?;
        Ok(out)
    }

    /// Resolve the workstreams again ([`FileSupervisor::resolve_again`]) whenever the set of
    /// this host's sessions (id, name, driver) changes, for the life of the daemon (a task of
    /// its own, on its own connection; ends when the daemon's endpoint goes away).
    pub(crate) fn watch_sessions(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let Ok(c) = ControlClient::connect_endpoint(
                &local_endpoint(&me.socket),
                ClientOptions::new(me.hello.clone()),
            )
            .await
            else {
                return;
            };
            let Ok(mut events) = c.subscribe(rt_topics::HOST_SESSIONS, None).await else {
                return;
            };
            let mut known: BTreeMap<String, (Option<String>, String)> = BTreeMap::new();
            let mut first = true;
            while let Some((_, v)) = events.next().await {
                let Ok(ev) = serde_json::from_value::<HostEvent>(v) else {
                    continue;
                };
                let before = known.clone();
                match ev {
                    HostEvent::Reset { sessions } => {
                        known = sessions.iter().map(identity_of).collect();
                    }
                    HostEvent::Upsert { session } => {
                        let (id, who) = identity_of(&session);
                        known.insert(id, who);
                    }
                    HostEvent::Removed { id } => {
                        known.remove(id.as_str());
                    }
                }
                // The first list is resolved too: sessions may have come between the first
                // apply's look and this subscription (an unchanged graph is a no-op push).
                if !std::mem::take(&mut first) && known == before {
                    continue;
                }
                if let Err(e) = me.resolve_again().await {
                    eprintln!("wasl: {}: {}", e.code, e.message);
                }
            }
        });
    }

    /// The connection to the daemon, made (again) when there is none.
    async fn connected<'a>(
        &self,
        client: &'a mut Option<ControlClient>,
    ) -> Result<&'a ControlClient, RpcError> {
        if client.as_ref().is_none_or(|c| c.is_closed()) {
            let c = ControlClient::connect_endpoint(
                &local_endpoint(&self.socket),
                ClientOptions::new(self.hello.clone()),
            )
            .await
            .map_err(|e| RpcError::new(codes::IO, format!("cannot reach the daemon: {e}")))?;
            *client = Some(c);
        }
        client
            .as_ref()
            .ok_or_else(|| RpcError::internal("no connection"))
    }

    async fn apply_with(
        &self,
        c: &ControlClient,
        cfg: &Config,
        state: &mut State,
        out: &mut ConfigApplied,
    ) -> Result<(), RpcError> {
        if let Some(h) = cfg.host_id.as_deref().filter(|h| *h != self.host_id) {
            out.warnings.push(format!(
                "host_id = {h:?}: this node keeps its host id {:?} (host_id only names a \
                 node on its first start)",
                self.host_id
            ));
        }
        // Everything this apply needs to know first, so a failure to ask changes nothing.
        let sessions = session_infos(c).await?;
        let in_force: TopologyList = call(c, methods::TOPOLOGY_GET, Value::Null).await?;
        let specs: LaunchSpecs = call(c, methods::LAUNCH_SPECS_GET, Value::Null).await?;
        let resolved = resolve_all(cfg, &self.host_id, &sessions, out);

        if specs != cfg.launch {
            let _: LaunchSpecs = call(c, methods::LAUNCH_SPECS_SET, &cfg.launch).await?;
        }
        out.launch_specs = cfg.launch.specs.keys().cloned().collect();

        for (host, actions, entry) in plan_peers(state, &cfg.peers) {
            let mut failed = None;
            for a in &actions {
                let r: Result<Value, RpcError> = match a {
                    PeerAction::Candidates(req) => call(c, link::LINKS_SET_CANDIDATES, req).await,
                    PeerAction::Custom(req) => call(c, link::LINK_SET_CONNECTION, req).await,
                };
                if let Err(e) = r {
                    failed = Some(e);
                    break;
                }
            }
            if let Some(e) = failed {
                out.warnings.push(format!("[peers.{host}]: {}", e.message));
                continue;
            }
            match (&entry, cfg.peers.get(&host)) {
                (Some(hash), Some(route)) => {
                    state.peers.insert(host.clone(), hash.clone());
                    if matches!(route, PeerRoute::Command(_)) {
                        state.custom_from_file.insert(host.clone());
                    } else {
                        state.custom_from_file.remove(&host);
                    }
                }
                _ => {
                    state.peers.remove(&host);
                    state.custom_from_file.remove(&host);
                }
            }
        }
        out.peers = cfg.peers.keys().cloned().collect();
        Self::push_workstreams(c, cfg, resolved, &in_force, state, out).await;
        Ok(())
    }

    /// Push the `resolved` workstreams whose graph changed and remove the file's workstreams
    /// `cfg` no longer declares; a refusal is a warning in `out`.
    async fn push_workstreams(
        c: &ControlClient,
        cfg: &Config,
        resolved: Vec<Topology>,
        in_force: &TopologyList,
        state: &mut State,
        out: &mut ConfigApplied,
    ) {
        let version_in_force = |id: &str| {
            in_force
                .workstreams
                .iter()
                .find(|t| t.workstream == id)
                .map(|t| t.version)
        };
        for mut t in resolved {
            let hash = hash_of(&t);
            let prev = state.applied.get(&t.workstream);
            t.version = next_version(prev, &hash, version_in_force(&t.workstream));
            match call::<TopologyApplied>(c, methods::TOPOLOGY_SET, &t).await {
                Ok(a) => {
                    state.applied.insert(
                        t.workstream.clone(),
                        Applied {
                            hash,
                            version: t.version,
                        },
                    );
                    out.workstreams.push(a);
                }
                Err(e) => out
                    .warnings
                    .push(format!("workstream {}: {}", t.workstream, e.message)),
            }
        }

        let declared: BTreeSet<String> = cfg.workstreams.iter().map(|w| w.id()).collect();
        let gone: Vec<(String, u64)> = state
            .applied
            .iter()
            .filter(|(id, _)| id.starts_with(WORKSTREAM_PREFIX) && !declared.contains(*id))
            .map(|(id, a)| (id.clone(), a.version))
            .collect();
        for (id, version) in gone {
            let removal = Topology {
                workstream: id.clone(),
                version: version.max(version_in_force(&id).unwrap_or(0)) + 1,
                peers: Vec::new(),
                edges: Vec::new(),
                limits: Default::default(),
                paused: false,
                launch: None,
                node_members: BTreeMap::new(),
            };
            match call::<TopologyApplied>(c, methods::TOPOLOGY_SET, &removal).await {
                Ok(_) => {
                    state.applied.remove(&id);
                    out.removed.push(id);
                }
                Err(e) => out
                    .warnings
                    .push(format!("removing workstream {id}: {}", e.message)),
            }
        }
    }

    /// The state file; a missing or unreadable one is a first apply (everything is pushed).
    fn load_state(&self) -> State {
        std::fs::read(&self.state_file)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }

    /// Writes the state file atomically.
    fn save_state(&self, state: &State) -> std::io::Result<()> {
        if let Some(dir) = self.state_file.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = self.state_file.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(state)?)?;
        std::fs::rename(&tmp, &self.state_file)
    }
}

/// This host's sessions, as [`WorkstreamDecl::resolve`](config::WorkstreamDecl) needs them.
async fn session_infos(c: &ControlClient) -> Result<Vec<SessionInfo>, RpcError> {
    let sessions: SessionList = call(c, rt::SESSIONS_LIST, Value::Null).await?;
    Ok(sessions
        .sessions
        .into_iter()
        .map(|s| SessionInfo {
            id: s.id.to_string(),
            name: s.display_name,
            driver: s.driver.to_string(),
        })
        .collect())
}

/// The workstreams of `cfg` that resolve against `sessions`; the others are warnings in `out`.
fn resolve_all(
    cfg: &Config,
    host_id: &str,
    sessions: &[SessionInfo],
    out: &mut ConfigApplied,
) -> Vec<Topology> {
    let mut resolved = Vec::new();
    for w in &cfg.workstreams {
        match w.resolve(host_id, sessions) {
            Ok(t) => resolved.push(t),
            Err(warning) => out.warnings.push(warning),
        }
    }
    resolved
}

/// What workstreams resolve a session by: its id, name and driver.
fn identity_of(s: &SessionSnapshot) -> (String, (Option<String>, String)) {
    (
        s.id.to_string(),
        (s.display_name.clone(), s.driver.to_string()),
    )
}

async fn call<T: DeserializeOwned>(
    c: &ControlClient,
    method: &str,
    params: impl Serialize,
) -> Result<T, RpcError> {
    c.request_with(method, params, RequestOpts::new(CALL_DEADLINE))
        .await
        .map_err(CallError::into_rpc)
}

/// Serves `wasl.config.reload` on the daemon's endpoint.
pub(crate) struct ConfigService(pub Arc<FileSupervisor>);

#[async_trait]
impl Service for ConfigService {
    async fn call(&self, _ctx: CallContext, method: &str, _p: Value) -> Result<Value, RpcError> {
        if method != CONFIG_RELOAD {
            return Err(RpcError::method_not_found(method));
        }
        let applied = self.0.apply().await?;
        serde_json::to_value(applied).map_err(|e| RpcError::internal(e.to_string()))
    }

    async fn subscribe(
        &self,
        _ctx: CallContext,
        topic: &str,
        _params: Value,
        _from: Option<Cursor>,
    ) -> Result<EventStream, RpcError> {
        Err(RpcError::topic_not_found(topic))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasl_proto::{LinkCandidate, LinkTarget};

    #[test]
    fn the_version_moves_only_when_the_content_does() {
        assert_eq!(next_version(None, "h1", None), 1);
        // A workstream the node holds already (state lost): past its version.
        assert_eq!(next_version(None, "h1", Some(4)), 5);
        let a = Applied {
            hash: "h1".into(),
            version: 3,
        };
        assert_eq!(next_version(Some(&a), "h1", Some(3)), 3);
        assert_eq!(next_version(Some(&a), "h2", Some(3)), 4);
        assert_eq!(next_version(Some(&a), "h2", Some(7)), 8);
        assert_eq!(hash_of(&"x"), hash_of(&"x"));
        assert_ne!(hash_of(&"x"), hash_of(&"y"));
    }

    fn cand(addr: &str) -> PeerRoute {
        PeerRoute::Candidate(LinkCandidate {
            target: LinkTarget {
                address: addr.into(),
                ..LinkTarget::default()
            },
            program: "wasl".into(),
        })
    }

    fn customs(plan: &[(String, Vec<PeerAction>, Option<String>)]) -> Vec<SetConnectionRequest> {
        plan.iter()
            .flat_map(|(_, a, _)| a)
            .filter_map(|a| match a {
                PeerAction::Custom(r) => Some(r.clone()),
                PeerAction::Candidates(_) => None,
            })
            .collect()
    }

    #[test]
    fn a_custom_connection_set_by_hand_survives_reloads() {
        // B's custom connection was set by hand; the file gives B an address.
        let mut file = BTreeMap::from([("B".to_string(), cand("b1"))]);
        let mut state = State::default();
        let plan = plan_peers(&state, &file);
        assert_eq!(plan.len(), 1);
        assert!(
            customs(&plan).is_empty(),
            "never touches B's custom connection"
        );
        state.peers.insert("B".into(), plan[0].2.clone().unwrap());
        // Unchanged: nothing at all.
        assert!(plan_peers(&state, &file).is_empty());
        // The address changes: candidates only.
        file.insert("B".into(), cand("b2"));
        let plan = plan_peers(&state, &file);
        assert!(
            matches!(&plan[0].1[..], [PeerAction::Candidates(r)] if r.candidates[0].target.address == "b2")
        );
        // B leaves the file: its candidates go, its custom connection stays.
        let plan = plan_peers(&state, &BTreeMap::new());
        assert!(matches!(&plan[0].1[..], [PeerAction::Candidates(r)] if r.candidates.is_empty()));
        assert_eq!(plan[0].2, None);
    }

    #[test]
    fn a_custom_connection_from_the_file_is_the_files_to_clear() {
        let file = BTreeMap::from([("C".to_string(), PeerRoute::Command(vec!["ssh".into()]))]);
        let state = State::default();
        let plan = plan_peers(&state, &file);
        assert_eq!(
            customs(&plan),
            [SetConnectionRequest {
                host: "C".into(),
                custom: Some(vec!["ssh".into()])
            }]
        );
        let state = State {
            peers: BTreeMap::from([("C".into(), plan[0].2.clone().unwrap())]),
            custom_from_file: BTreeSet::from(["C".to_string()]),
            ..State::default()
        };
        // The file switches C to an address: the file's command is cleared.
        let plan = plan_peers(&state, &BTreeMap::from([("C".to_string(), cand("c"))]));
        assert_eq!(customs(&plan)[0].custom, None);
        // C leaves the file: cleared too.
        let plan = plan_peers(&state, &BTreeMap::new());
        assert_eq!(customs(&plan)[0].custom, None);
    }
}
