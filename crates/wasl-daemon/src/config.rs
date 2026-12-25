//! `wasl.toml`: the standalone configuration of one host (`<root>/wasl.toml`, by default
//! `~/.wasl/wasl.toml`). Pure: reads and validates text, resolves workstreams against a list of
//! sessions, and appends a peer block; applying it is [`crate::file_supervisor`]'s job.
//!
//! ```toml
//! host_id = "A"                       # seeds the host id on a first start only
//!
//! [peers.B]                           # how this host reaches host B …
//! address = "b.example.com"           # user port jump identity_file known_hosts_file options
//! program = "wasl"                    # program launch
//! # command = ["ssh", "b"]            # … or a custom command (exclusive with address)
//!
//! [launch.worker]                     # a worker other hosts may ask this host to start
//! driver = "claude"                   # cwd model mode max_agents allowed_cwd_roots
//! allow_from = ["A"]                  # allowed_models allowed_drivers
//!
//! [[workstream]]                      # id `file:<name>`
//! name = "ws"
//! agents = { lead = "lead", rev = "B/abcdefghijkl" }
//! edges = [{ from = "lead", to = "rev", policy = "ask" }]
//! spawn = { policy = "ask", hosts = ["B"], max_agents = 4, max_depth = 2 }
//! limits = { max_depth = 4, default_deadline_secs = 1800 }
//! ```
//!
//! The file must be its owner's only (Unix mode within `0600`): it decides who may delegate to
//! whom and which commands reach other hosts. Unknown keys are errors. Every error names the
//! file and line: `<file>:<line>: <message>`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use toml::Spanned;
use wasl_proto::{
    AgentId, Edge, EdgePolicy, LaunchSettings, LaunchSpecs, Limits, LinkCandidate, LinkTarget,
    MemberDefaults, PeerCard, SpawnPolicy, Topology,
};

/// The file name under the data root.
pub(crate) const FILE_NAME: &str = "wasl.toml";

/// The id prefix of a workstream this file declares.
pub(crate) const WORKSTREAM_PREFIX: &str = "file:";

/// The configuration file of the data root `root`.
pub(crate) fn path_in(root: &Path) -> PathBuf {
    root.join(FILE_NAME)
}

/// A file that cannot be used, worded `<file>:<line>: <message>` (or `<file>: <message>` when
/// no line is to blame).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A validated `wasl.toml`.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Config {
    pub host_id: Option<String>,
    pub peers: BTreeMap<String, PeerRoute>,
    pub launch: LaunchSpecs,
    pub workstreams: Vec<WorkstreamDecl>,
}

/// How the file says to reach a peer host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PeerRoute {
    Candidate(LinkCandidate),
    /// A custom connection command (`command = [...]`).
    Command(Vec<String>),
}

/// One `[[workstream]]`, not yet resolved against this host's sessions.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WorkstreamDecl {
    pub name: String,
    /// In the file's order (by name).
    pub agents: Vec<(String, AgentRef)>,
    pub edges: Vec<(String, String, EdgePolicy)>,
    pub launch: Option<LaunchSettings>,
    pub limits: Limits,
}

/// An agent of a workstream as the file names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AgentRef {
    /// `"<host>/<session id>"`.
    Id(AgentId),
    /// A session of this host by id or name, or else an external agent's name.
    Local(String),
}

/// What [`WorkstreamDecl::resolve`] needs to know about one session of this host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionInfo {
    pub id: String,
    pub name: Option<String>,
    pub driver: String,
}

impl WorkstreamDecl {
    /// The workstream's id.
    pub(crate) fn id(&self) -> String {
        format!("{WORKSTREAM_PREFIX}{}", self.name)
    }

    /// The topology this declaration makes on host `host` (version 0: the caller versions it).
    /// A local name is a session's id, else its name (exactly one session), else the external
    /// agent of that name — whose id the name fixes, so it may attach later. `Err` is the
    /// warning that skips the workstream: a name several sessions have, or an external name an
    /// edge delegates to (an external agent cannot be prompted).
    pub(crate) fn resolve(&self, host: &str, sessions: &[SessionInfo]) -> Result<Topology, String> {
        let targets: BTreeSet<&str> = self.edges.iter().map(|(_, to, _)| to.as_str()).collect();
        let mut ids: BTreeMap<&str, AgentId> = BTreeMap::new();
        let mut peers = Vec::new();
        for (name, r) in &self.agents {
            let (agent, driver) = match r {
                AgentRef::Id(a) => {
                    let driver = (a.host == host)
                        .then(|| sessions.iter().find(|s| s.id == a.session))
                        .flatten()
                        .map_or_else(String::new, |s| s.driver.clone());
                    (a.clone(), driver)
                }
                AgentRef::Local(n) => match local_session(n, sessions)? {
                    Some(s) => (AgentId::new(host, &s.id), s.driver.clone()),
                    None if targets.contains(name.as_str()) => {
                        return Err(format!(
                            "workstream {:?}: agent {name} = {n:?}: no session of this host has \
                             that id or name (an external agent cannot be delegated to)",
                            self.name
                        ))
                    }
                    None => (
                        AgentId::new(host, wasl_node::external_session_id(n).as_str()),
                        String::new(),
                    ),
                },
            };
            ids.insert(name, agent.clone());
            peers.push(PeerCard {
                agent,
                name: name.clone(),
                driver,
                role: String::new(),
                description: String::new(),
                status: Default::default(),
            });
        }
        // Validation made sure every edge names a declared agent.
        let edges = self
            .edges
            .iter()
            .filter_map(|(from, to, policy)| {
                Some(Edge {
                    from: ids.get(from.as_str())?.clone(),
                    to: ids.get(to.as_str())?.clone(),
                    policy: *policy,
                })
            })
            .collect();
        Ok(Topology {
            workstream: self.id(),
            version: 0,
            peers,
            edges,
            limits: self.limits.clone(),
            paused: false,
            launch: self.launch.clone(),
            node_members: BTreeMap::new(),
        })
    }
}

/// The session `n` names: its id, else the one session of that name. `Ok(None)`: none.
fn local_session<'a>(
    n: &str,
    sessions: &'a [SessionInfo],
) -> Result<Option<&'a SessionInfo>, String> {
    if let Some(s) = sessions.iter().find(|s| s.id == n) {
        return Ok(Some(s));
    }
    let named: Vec<&SessionInfo> = sessions
        .iter()
        .filter(|s| s.name.as_deref() == Some(n))
        .collect();
    match named.as_slice() {
        [] => Ok(None),
        [one] => Ok(Some(one)),
        many => Err(format!(
            "{} sessions are named {n:?} ({}): name the one meant by its id",
            many.len(),
            many.iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// Reads and validates the file at `path`. A missing file is an empty configuration.
pub(crate) fn load(path: &Path) -> Result<Config, ConfigError> {
    let shown = path.display().to_string();
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Config::default()),
        Err(e) => return Err(ConfigError(format!("{shown}: cannot read: {e}"))),
    };
    check_owner_only(path).map_err(|m| ConfigError(format!("{shown}: {m}")))?;
    parse(&text, &shown)
}

/// The `host_id` of the file at `path`, if it reads and has one; anything wrong is left for the
/// first apply to report.
pub(crate) fn seed_host_id(path: &Path) -> Option<String> {
    load(path).ok()?.host_id
}

/// Unix: the mode must lie within `0600`.
#[cfg(unix)]
fn check_owner_only(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path)
        .map_err(|e| format!("cannot read its permissions: {e}"))?
        .permissions()
        .mode()
        & 0o777;
    if mode & !0o600 != 0 {
        return Err(format!(
            "must be readable and writable by its owner only (mode {mode:04o}; run chmod 600)"
        ));
    }
    Ok(())
}

/// Windows: a file under the user's profile is the user's; no mode to check.
#[cfg(not(unix))]
fn check_owner_only(_path: &Path) -> Result<(), String> {
    Ok(())
}

// ── The file's shape ────────────────────────────────────────────────────────

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    host_id: Option<Spanned<String>>,
    #[serde(default)]
    peers: BTreeMap<String, Spanned<RawPeer>>,
    #[serde(default)]
    launch: BTreeMap<String, Spanned<RawLaunch>>,
    #[serde(default)]
    workstream: Vec<Spanned<RawWorkstream>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPeer {
    address: Option<String>,
    user: Option<String>,
    port: Option<u16>,
    #[serde(default)]
    jump: Vec<String>,
    identity_file: Option<String>,
    known_hosts_file: Option<String>,
    #[serde(default)]
    options: Vec<String>,
    program: Option<String>,
    /// The launch spec names on that host this host means to use. Checked for form only: the
    /// host that holds a spec decides who may use it (its `allow_from`).
    #[serde(default)]
    launch: Vec<String>,
    command: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLaunch {
    driver: Option<String>,
    cwd: Option<String>,
    model: Option<String>,
    mode: Option<String>,
    #[serde(default)]
    allow_from: Vec<String>,
    max_agents: Option<u32>,
    #[serde(default)]
    allowed_cwd_roots: Vec<String>,
    #[serde(default)]
    allowed_models: Vec<String>,
    #[serde(default)]
    allowed_drivers: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkstream {
    name: Spanned<String>,
    #[serde(default)]
    agents: BTreeMap<String, Spanned<String>>,
    #[serde(default)]
    edges: Vec<Spanned<RawEdge>>,
    spawn: Option<RawSpawn>,
    limits: Option<RawLimits>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEdge {
    from: String,
    to: String,
    #[serde(default)]
    policy: EdgePolicy,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSpawn {
    #[serde(default)]
    policy: SpawnPolicy,
    #[serde(default)]
    hosts: Vec<String>,
    max_agents: Option<u32>,
    max_depth: Option<u32>,
    #[serde(default)]
    handoffs_always_allow: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLimits {
    max_depth: Option<u32>,
    default_deadline_secs: Option<u64>,
    budget_usd: Option<f64>,
}

/// Parses and validates `text`; `file` names it in errors.
pub(crate) fn parse(text: &str, file: &str) -> Result<Config, ConfigError> {
    let at = |span: Range<usize>, msg: String| {
        ConfigError(format!("{file}:{}: {msg}", line_of(text, span.start)))
    };
    let raw: RawConfig = toml::from_str(text).map_err(|e| {
        let msg = e.message().trim().to_string();
        match e.span() {
            Some(span) => at(span, msg),
            None => ConfigError(format!("{file}: {msg}")),
        }
    })?;
    let host_id = match raw.host_id {
        Some(h) if h.get_ref().trim().is_empty() => {
            return Err(at(h.span(), "host_id must not be empty".into()))
        }
        Some(h) => Some(h.into_inner()),
        None => None,
    };
    let mut peers = BTreeMap::new();
    for (host, p) in raw.peers {
        let span = p.span();
        let route = peer_route(&host, p.into_inner()).map_err(|m| at(span, m))?;
        peers.insert(host, route);
    }
    let mut launch = LaunchSpecs::default();
    for (name, l) in raw.launch {
        let span = l.span();
        if name.trim().is_empty() {
            return Err(at(span, "a launch spec needs a name".into()));
        }
        launch.specs.insert(name, launch_spec(l.into_inner()));
    }
    let mut workstreams: Vec<WorkstreamDecl> = Vec::new();
    for w in raw.workstream {
        let span = w.span();
        let decl = workstream(w.into_inner(), &at)?;
        if workstreams.iter().any(|o| o.name == decl.name) {
            return Err(at(
                span,
                format!("a second workstream named {:?}", decl.name),
            ));
        }
        workstreams.push(decl);
    }
    Ok(Config {
        host_id,
        peers,
        launch,
        workstreams,
    })
}

/// The 1-based line of byte `offset` in `text`.
fn line_of(text: &str, offset: usize) -> usize {
    let end = offset.min(text.len());
    text.as_bytes()[..end]
        .iter()
        .filter(|b| **b == b'\n')
        .count()
        + 1
}

fn valid_host(host: &str) -> Result<(), String> {
    if host.trim().is_empty() || host.contains('/') {
        return Err(format!("{host:?} is not a host id (non-empty, no '/')"));
    }
    Ok(())
}

fn peer_route(host: &str, p: RawPeer) -> Result<PeerRoute, String> {
    valid_host(host).map_err(|m| format!("[peers.{host}]: {m}"))?;
    if let Some(n) = p.launch.iter().find(|n| n.trim().is_empty()) {
        return Err(format!("[peers.{host}]: launch names a blank spec {n:?}"));
    }
    match (p.address, p.command) {
        (Some(_), Some(_)) => Err(format!(
            "[peers.{host}]: address and command exclude each other"
        )),
        (None, None) => Err(format!("[peers.{host}]: needs an address or a command")),
        (None, Some(command)) => {
            let ssh_keys = p.user.is_some()
                || p.port.is_some()
                || !p.jump.is_empty()
                || p.identity_file.is_some()
                || p.known_hosts_file.is_some()
                || !p.options.is_empty()
                || p.program.is_some();
            if ssh_keys {
                return Err(format!(
                    "[peers.{host}]: a command replaces the ssh route: user, port, jump, \
                     identity_file, known_hosts_file, options and program do not apply"
                ));
            }
            if command.is_empty() || command[0].trim().is_empty() {
                return Err(format!("[peers.{host}]: command must name a program"));
            }
            Ok(PeerRoute::Command(command))
        }
        (Some(address), None) => {
            if address.trim().is_empty() {
                return Err(format!("[peers.{host}]: address must not be empty"));
            }
            Ok(PeerRoute::Candidate(LinkCandidate {
                target: LinkTarget {
                    address,
                    user: p.user,
                    port: p.port,
                    jump: p.jump,
                    identity_file: p.identity_file,
                    known_hosts_file: p.known_hosts_file,
                    options: p.options,
                },
                program: p.program.unwrap_or_else(|| "wasl".into()),
            }))
        }
    }
}

fn launch_spec(l: RawLaunch) -> LaunchSettings {
    let base = LaunchSettings::default();
    LaunchSettings {
        max_agents: l.max_agents.unwrap_or(base.max_agents),
        allowed_drivers: l.allowed_drivers,
        allowed_models: l.allowed_models,
        allowed_cwd_roots: l.allowed_cwd_roots,
        defaults: MemberDefaults {
            driver: l.driver,
            model: l.model,
            cwd: l.cwd,
            mode: l.mode,
        },
        allow_from: l.allow_from,
        ..base
    }
}

fn workstream(
    w: RawWorkstream,
    at: &impl Fn(Range<usize>, String) -> ConfigError,
) -> Result<WorkstreamDecl, ConfigError> {
    let name_span = w.name.span();
    let name = w.name.into_inner();
    if name.trim().is_empty() {
        return Err(at(name_span, "a workstream needs a name".into()));
    }
    let mut agents = Vec::new();
    for (agent, value) in w.agents {
        let span = value.span();
        let v = value.into_inner();
        let r = if v.contains('/') {
            AgentRef::Id(
                v.parse()
                    .map_err(|e| at(span.clone(), format!("agent {agent}: {e}")))?,
            )
        } else if v.trim().is_empty() {
            return Err(at(span, format!("agent {agent} names no session")));
        } else {
            AgentRef::Local(v)
        };
        agents.push((agent, r));
    }
    let mut edges = Vec::new();
    for e in w.edges {
        let span = e.span();
        let e = e.into_inner();
        for end in [&e.from, &e.to] {
            if !agents.iter().any(|(n, _)| n == end) {
                return Err(at(
                    span,
                    format!(
                        "edge {} -> {}: {end} is not one of the workstream's agents",
                        e.from, e.to
                    ),
                ));
            }
        }
        edges.push((e.from, e.to, e.policy));
    }
    let launch = match w.spawn {
        None => None,
        Some(s) => {
            if let Some(h) = s.hosts.iter().find(|h| valid_host(h).is_err()) {
                return Err(at(
                    name_span,
                    format!("workstream {name:?}: spawn.hosts: {h:?} is not a host id"),
                ));
            }
            let base = LaunchSettings::default();
            Some(LaunchSettings {
                spawn_policy: s.policy,
                handoffs_always_allow: s.handoffs_always_allow,
                max_agents: s.max_agents.unwrap_or(base.max_agents),
                max_depth: s.max_depth.unwrap_or(base.max_depth),
                hosts: s.hosts,
                ..base
            })
        }
    };
    let limits = match w.limits {
        None => Limits::default(),
        Some(l) => {
            let base = Limits::default();
            Limits {
                max_depth: l.max_depth.unwrap_or(base.max_depth),
                default_deadline_secs: l
                    .default_deadline_secs
                    .unwrap_or(base.default_deadline_secs),
                budget_usd: l.budget_usd,
            }
        }
    };
    Ok(WorkstreamDecl {
        name,
        agents,
        edges,
        launch,
        limits,
    })
}

// ── Appending a peer (`wasl pair`) ──────────────────────────────────────────

/// What [`append_peer`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Appended {
    /// The block was added; the new text.
    Added(String),
    /// A block for the host with the same target is there already.
    Present,
    /// A block for the host with another target is there; nothing changed. The warning.
    Conflict(String),
}

/// Adds `[peers.<host>]` with `target` and `program` to `text` unless the file has a block for
/// `host` already. Everything else of the file (comments, order, spacing) is kept as it was.
pub(crate) fn append_peer(
    text: &str,
    host: &str,
    target: &LinkTarget,
    program: &str,
) -> Result<Appended, String> {
    use toml_edit::{value, Array, DocumentMut, Item, Table};
    let mut doc: DocumentMut = text.parse().map_err(|e| format!("{e}"))?;
    let peers = doc
        .entry("peers")
        .or_insert_with(|| {
            let mut t = Table::new();
            t.set_implicit(true);
            Item::Table(t)
        })
        .as_table_like_mut()
        .ok_or("peers is not a table")?;
    if let Some(existing) = peers.get(host) {
        let same = |k: &str, want: Option<String>| {
            existing.get(k).and_then(|v| match v.as_str() {
                Some(s) => Some(s.to_string()),
                None => v.as_integer().map(|i| i.to_string()),
            }) == want
        };
        if same("address", Some(target.address.clone()))
            && same("user", target.user.clone())
            && same("port", target.port.map(|p| p.to_string()))
        {
            return Ok(Appended::Present);
        }
        return Ok(Appended::Conflict(format!(
            "[peers.{host}] is there already with another target; it is left as it is"
        )));
    }
    let mut t = Table::new();
    t.insert("address", value(target.address.clone()));
    if let Some(u) = &target.user {
        t.insert("user", value(u.clone()));
    }
    if let Some(p) = target.port {
        t.insert("port", value(i64::from(p)));
    }
    if !target.jump.is_empty() {
        t.insert("jump", value(target.jump.iter().collect::<Array>()));
    }
    t.insert("program", value(program));
    // Last in the file (a table without a position would go after the other peers').
    t.set_position(Some(isize::MAX));
    peers.insert(host, Item::Table(t));
    Ok(Appended::Added(doc.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(text: &str) -> String {
        parse(text, "w.toml").unwrap_err().0
    }

    #[test]
    fn a_full_file_parses() {
        let c = parse(
            r#"host_id = "A"
[peers.B]
address = "b.example"
port = 2222
[peers.C]
command = ["ssh", "c"]
[launch.worker]
driver = "claude"
allow_from = ["A"]
[[workstream]]
name = "ws"
agents = { lead = "lead", rev = "B/abcdefghijkl" }
edges = [{ from = "lead", to = "rev", policy = "always_allow" }]
spawn = { policy = "always", hosts = ["B"] }
limits = { max_depth = 3 }
"#,
            "w.toml",
        )
        .unwrap();
        assert_eq!(c.host_id.as_deref(), Some("A"));
        assert!(
            matches!(&c.peers["B"], PeerRoute::Candidate(k) if k.target.port == Some(2222) && k.program == "wasl")
        );
        assert_eq!(
            c.peers["C"],
            PeerRoute::Command(vec!["ssh".into(), "c".into()])
        );
        assert_eq!(c.launch.specs["worker"].allow_from, ["A"]);
        let ws = &c.workstreams[0];
        assert_eq!(ws.id(), "file:ws");
        assert_eq!(ws.limits.max_depth, 3);
        assert_eq!(ws.launch.as_ref().unwrap().hosts, ["B"]);
        assert_eq!(
            ws.launch.as_ref().unwrap().spawn_policy,
            SpawnPolicy::Always
        );
    }

    #[test]
    fn errors_name_the_file_and_line() {
        assert!(err("host_id = \"A\"\n[[workstream]]\nthis = {broken\n").starts_with("w.toml:3: "));
        let e = err("host_id = \"A\"\n\n[peers.B]\naddress = \"b\"\nbogus = 1\n");
        assert!(e.starts_with("w.toml:5: ") && e.contains("bogus"), "{e}");
        let e = err("[peers.B]\naddress = \"b\"\ncommand = [\"x\"]\n");
        assert!(e.starts_with("w.toml:1: ") && e.contains("exclude"), "{e}");
        let e = err("[[workstream]]\nname = \"w\"\nagents = { a = \"x\" }\nedges = [\n  { from = \"a\", to = \"b\" },\n]\n");
        assert!(
            e.starts_with("w.toml:5: ") && e.contains("b is not one"),
            "{e}"
        );
        let e = err("[[workstream]]\nname = \"w\"\n[[workstream]]\nname = \"w\"\n");
        assert!(e.starts_with("w.toml:3: ") && e.contains("second"), "{e}");
        let e = err("[[workstream]]\nname = \"w\"\nlimits = { max_dept = 2 }\n");
        assert!(e.starts_with("w.toml:3: ") && e.contains("max_dept"), "{e}");
        let e = err("[[workstream]]\nname = \"w\"\nagents = { a = \"h/\" }\n");
        assert!(e.starts_with("w.toml:3: "), "{e}");
        assert!(err("unknown = 1\n").starts_with("w.toml:1: "));
    }

    #[cfg(unix)]
    #[test]
    fn a_file_others_can_read_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("wasl-config-{}", fastrand::u64(..)));
        std::fs::create_dir_all(&dir).unwrap();
        let p = path_in(&dir);
        std::fs::write(&p, "host_id = \"A\"\n").unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        let e = load(&p).unwrap_err().0;
        assert!(e.contains("owner only") && e.contains("0644"), "{e}");
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(load(&p).unwrap().host_id.as_deref(), Some("A"));
        assert_eq!(seed_host_id(&p).as_deref(), Some("A"));
        assert_eq!(load(&dir.join("none.toml")).unwrap(), Config::default());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn agents_resolve_to_sessions_ids_and_externals() {
        let c = parse(
            "[[workstream]]\nname = \"w\"\nagents = { lead = \"lead\", me = \"ext\", r = \"B/abcdefghijkl\", s = \"s1id\" }\nedges = [{ from = \"me\", to = \"lead\" }, { from = \"lead\", to = \"r\" }]\n",
            "w.toml",
        )
        .unwrap();
        let sessions = [
            SessionInfo {
                id: "aaaaaaaaaaaa".into(),
                name: Some("lead".into()),
                driver: "claude".into(),
            },
            SessionInfo {
                id: "s1id".into(),
                name: None,
                driver: "codex".into(),
            },
        ];
        let t = c.workstreams[0].resolve("A", &sessions).unwrap();
        let by_name = |n: &str| t.peers.iter().find(|p| p.name == n).unwrap().clone();
        assert_eq!(by_name("lead").agent, AgentId::new("A", "aaaaaaaaaaaa"));
        assert_eq!(by_name("lead").driver, "claude");
        assert_eq!(by_name("s").agent, AgentId::new("A", "s1id"));
        assert_eq!(
            by_name("me").agent,
            AgentId::new("A", wasl_node::external_session_id("ext").as_str())
        );
        assert_eq!(by_name("r").agent, AgentId::new("B", "abcdefghijkl"));
        assert_eq!(t.edges.len(), 2);
        assert_eq!(t.workstream, "file:w");

        // An edge into a name no session has: skipped with a warning.
        let w = c.workstreams[0].resolve("A", &sessions[1..]).unwrap_err();
        assert!(w.contains("lead") && w.contains("external"), "{w}");
        // Two sessions of one name: ambiguous.
        let two = [
            sessions[0].clone(),
            SessionInfo {
                id: "bbbbbbbbbbbb".into(),
                ..sessions[0].clone()
            },
        ];
        assert!(c.workstreams[0]
            .resolve("A", &two)
            .unwrap_err()
            .contains("2 sessions"));
    }

    #[test]
    fn appending_a_peer_keeps_the_file_as_it_was() {
        let text = "# my hosts\nhost_id = \"A\"  # me\n\n[peers.C]\n# via the gateway\ncommand = [\"ssh\", \"c\"]\n\n[[workstream]]\nname = \"w\" # the team\n";
        let target = LinkTarget {
            address: "b.example".into(),
            user: Some("me".into()),
            port: Some(2222),
            ..LinkTarget::default()
        };
        let Appended::Added(out) = append_peer(text, "B", &target, "/opt/wasl").unwrap() else {
            panic!("not added")
        };
        assert!(out.starts_with(text), "the old text is a prefix:\n{out}");
        assert!(out.contains("[peers.B]\naddress = \"b.example\"\nuser = \"me\"\nport = 2222\nprogram = \"/opt/wasl\"\n"), "{out}");
        let c = parse(&out, "w.toml").unwrap();
        assert!(
            matches!(&c.peers["B"], PeerRoute::Candidate(k) if k.target.address == "b.example")
        );
        assert_eq!(
            append_peer(&out, "B", &target, "/opt/wasl").unwrap(),
            Appended::Present
        );
        let other = LinkTarget {
            address: "elsewhere".into(),
            ..target.clone()
        };
        assert!(matches!(
            append_peer(&out, "B", &other, "wasl").unwrap(),
            Appended::Conflict(_)
        ));
        let Appended::Added(fresh) = append_peer("", "B", &target, "wasl").unwrap() else {
            panic!("not added")
        };
        assert!(parse(&fresh, "w.toml").unwrap().peers.contains_key("B"));
    }
}
