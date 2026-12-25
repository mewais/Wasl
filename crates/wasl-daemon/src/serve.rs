//! `serve`: the daemon itself.
//!
//! Order (each step only after the one before):
//!
//! 1. the starting lock, then the endpoint (`<run>/daemon.sock`) under its instance lock; a
//!    daemon already serving it is replaced when it is strictly older (`may_replace`,
//!    automatic policy), else this one exits with `EXIT_ANOTHER_INSTANCE`;
//! 2. the legacy alias endpoint, when the default root is used (it holds the legacy daemon's
//!    lock, so old clients reach this daemon; held ⇒ exit `EXIT_ANOTHER_INSTANCE`);
//! 3. moving the legacy data directory into this layout (`data_move`; while a legacy shim
//!    lives, or the rename fails, this run stays on the legacy data and runtime directories);
//! 4. adopting the flat layout and earlier machine keys (`adopt`);
//! 5. the login environment, the session runtime (re-adopting its sessions) and the Wasl node;
//! 6. the core mux: the runtime, its diagnostics, the node and `daemon.*`;
//! 7. each part's `mount`, then 8. each part's `wrap`, in registration order;
//! 9. the server, with admission; the node's supervision (a part's claim, else whoever
//!    connects with a supervisor role);
//! 10. the readiness line, then the starting lock is dropped, then `wasl.toml` is applied
//!     (`file_supervisor`, a client of the endpoint, in the background);
//! 11. serving both endpoints on the one server until a signal or `daemon.shutdown`.
//!
//! Shutdown: a replacement publishes `Restarting` on `daemon.events`; the listeners (and their
//! locks) go first, so a successor may start; connections get a goodbye (`restarting` for a
//! replacement, else `shutting_down`) within 2 s; the parts shut down in reverse order.
//! Sessions are never stopped: their shims outlive daemons.

use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use wasit_control::{
    bind_local_exclusive, codes, Admission, BindError, ConnConfig, ControlServer, Hello, Listener,
    LockError, Readiness, RpcError, Service, ServiceMux, StartingLock, EXIT_ANOTHER_INSTANCE,
    RESTARTING, UPDATE_REQUIRED,
};
use wasit_diag::{Code, ErrorInfo, HomePath, Ident};
use wasit_runtime::environment::{CaptureOptions, HostEnv};
use wasit_runtime::{Discovery, DiscoveryConfig, RuntimeService, SessionManager};
use wasl_node::{
    link_backoff, peer_gate, Links, LinksConfig, Node, NodeConfig, NodeService, PairConfig,
    Pairing, LINK_BACKOFF_INITIAL, LINK_BACKOFF_MAX,
};
use wasl_proto::daemon::{
    may_replace, DaemonEvent, DaemonIdentity, DaemonInfo, ReplacePolicy, ShutdownReason, Verdict,
    CLIENT_FEATURE,
};
use wasl_proto::diag::{count, emit, foreign, WaslEvent};

use crate::cli::Options;
use crate::client;
use crate::data_move;
use crate::diag::{self, Role};
use crate::file_supervisor::{ConfigService, FileSupervisor};
use crate::layout::Layout;
use crate::node_file::{self, HostIdentity};
use crate::part::{DaemonPart, PartCtx, Supervision};
use crate::service::{DaemonService, Events, Stopper};

/// How long connections get to close after their goodbye.
const GOODBYE_GRACE: Duration = Duration::from_secs(2);

/// One built daemon: its build id, identity and parts (in registration order).
pub(crate) struct Built {
    pub build: String,
    pub identity: DaemonIdentity,
    pub parts: Vec<Arc<dyn DaemonPart>>,
}

/// A startup step failed: recorded (content-free) and said on stderr — the daemon's log. The
/// full error goes to stderr only for a developer (`WASL_LOG`): it may quote stored data.
fn failed(
    stage: &'static str,
    exit: u8,
    error: ErrorInfo,
    full: impl std::fmt::Display,
) -> ExitCode {
    emit(WaslEvent::DaemonFailed {
        stage: Code::st(stage),
        exit: i32::from(exit),
        error,
    });
    if diag::developer() {
        eprintln!("wasl: startup failed at {stage}: {full}");
    } else {
        eprintln!("wasl: startup failed at {stage} (exit {exit}); see the diagnostics file");
    }
    ExitCode::from(exit)
}

/// Another daemon serves (or is starting): nothing on stdout (the start contract), a line on
/// stderr.
fn another(lock: &Path, words: impl std::fmt::Display) -> ExitCode {
    diag::announce();
    emit(WaslEvent::DaemonLockHeld {
        lock: HomePath::new(lock),
    });
    crate::diag::dev_line(format_args!(
        "another instance holds {}: exiting",
        lock.display()
    ));
    eprintln!("wasl: {words}");
    ExitCode::from(EXIT_ANOTHER_INSTANCE)
}

pub(crate) async fn serve(built: Built, o: Options) -> ExitCode {
    let code = serve_until_stopped(built, o).await;
    diag::finish();
    code
}

async fn serve_until_stopped(built: Built, o: Options) -> ExitCode {
    let mut layout = match o.layout() {
        Ok(l) => l,
        Err(e) => {
            eprintln!("wasl: {e}");
            return ExitCode::from(2);
        }
    };
    // While the legacy data move is undecided the data directory is not known yet: creating it
    // (or the diagnostics in it) would decide the move. That one start records from step 3 on;
    // what fails before it is said on stderr only.
    let move_pending = data_move::pending(&layout);
    if !move_pending {
        if let Err(code) = open_data(&layout, &built.build).await {
            return code;
        }
    }
    // The host id is stored before the endpoint is bound; while the data move is undecided
    // that waits for step 3 (the probe below then names this node by its stored id or host
    // name, which only the running daemon's admission sees).
    let mut identity = None;
    if !move_pending {
        match settle_host_id(&o, &layout) {
            Ok(i) => identity = Some(i),
            Err(code) => return code,
        }
    }
    let probe_host = identity
        .as_ref()
        .map_or_else(|| node_file::helper_host_id(&layout), |i| i.host_id.clone());
    let hello = client_hello(&built.build, &probe_host);
    let socket = layout.socket();

    // 1. The starting lock, then the endpoint.
    let starting = match StartingLock::try_acquire(&socket).await {
        Ok(s) => s,
        Err(LockError::Held(p)) => return another(&p, "another daemon is starting"),
        Err(e) => return failed("listen", 1, diag::ours("listen", &e), e),
    };
    let listener = match bind_or_replace(&socket, &built.identity, hello.clone()).await {
        Ok(l) => l,
        Err(code) => return code,
    };
    // 2. The legacy alias.
    let alias = match layout
        .legacy
        .as_ref()
        .filter(|_| layout.socket_override.is_none())
    {
        None => None,
        Some(l) => match bind_local_exclusive(&l.socket).await {
            Ok(a) => Some(a),
            Err(BindError::Lock(LockError::Held(p))) => {
                return another(&p, "a daemon of an earlier build serves this machine")
            }
            Err(e) => return failed("listen_legacy", 1, diag::ours("listen", &e), e),
        },
    };
    // 3. The legacy data move.
    let moved = data_move::settle(&mut layout).await;
    if move_pending {
        if let Err(code) = open_data(&layout, &built.build).await {
            return code;
        }
    }
    let identity = match identity {
        Some(i) => i,
        None => match settle_host_id(&o, &layout) {
            Ok(i) => i,
            Err(code) => return code,
        },
    };
    let host_id = identity.host_id.clone();
    let cfg = match o.runtime_config(&layout, &built.build) {
        Ok(c) => c,
        Err(e) => return failed("config", 2, diag::ours("config", &e), e),
    };
    // Shared lock on the runtime directory for the daemon's life, so a temporary-directory
    // cleaner cannot age away the sockets and locks it holds there (bound to this scope).
    let _run_dir_guard = wasit_runtime::machine::hold_dir_guard(&layout.run);
    diag::promote_to_daemon();
    diag::announce();
    emit(WaslEvent::DaemonStart {
        host: Ident::new(&host_id),
        data: HomePath::new(&layout.data),
        socket: HomePath::new(&socket),
    });
    if let Some(flag) = &identity.ignored_flag {
        emit(WaslEvent::DaemonHostIdFlagIgnored {
            stored: Ident::new(&host_id),
            flag: Ident::new(flag),
        });
    }
    data_move::record(&moved);
    if !matches!(moved, data_move::Outcome::Own) {
        crate::diag::dev_line(format_args!("legacy data: {moved:?}"));
    }
    diag::panic_point();
    // 4. Adoption (not for a daemon on a hand-picked endpoint: it is not this machine's daemon).
    if layout.socket_override.is_none() {
        crate::adopt::run(&layout, &built.build).await;
    }

    // 5. Environment, sessions, node.
    // The user's real environment (login shell), for everything this daemon starts; the setup
    // file a csh/tcsh login is sourced from goes in this daemon's private runtime directory.
    let env = HostEnv::new(CaptureOptions {
        scratch_dir: Some(layout.run.clone()),
        ..CaptureOptions::default()
    });
    env.refresh().await;
    let mut cfg = cfg;
    cfg.commands = env.commands();
    let discovery = Discovery::new(DiscoveryConfig::from_runtime(&cfg));
    let drivers = cfg.registry.clone();
    let manager = match SessionManager::new(cfg).await {
        Ok(m) => m,
        Err(e) => return failed("sessions", 1, diag::ours("sessions", &e), e),
    };
    adopt_sessions(&manager).await;
    let mut ncfg = NodeConfig::new(host_id.clone(), layout.data.join("wasl"));
    if let Some(t) = o.spawn_wait {
        ncfg.spawn_connect_wait = t;
    }
    if let Some(t) = o.spawn_reattach {
        ncfg.spawn_reattach_grace = t;
    }
    let node = match Node::open(ncfg, manager.clone()).await {
        // The node's journal is Wasl's task data: only a code, a length and a fingerprint.
        Err(e) => return failed("node", 1, foreign(&e.code, &e.message), e),
        Ok(n) => n,
    };
    let exe = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => return failed("executable", 1, ErrorInfo::io(&e), e),
    };
    // Workstreams with launch settings spawn workers here; each worker gets this daemon's
    // Wasl MCP front-end, bound to its own session id.
    {
        let (exe, socket) = (exe.clone(), socket.clone());
        node.enable_local_launch(
            discovery.clone(),
            Arc::new(move |sid| {
                wasl_mcp::mcp_server_config(&exe, &["mcp".to_string()], &socket, sid.as_str())
            }),
        );
    }

    // The direct links: the peer endpoint's server (node-to-node methods only, each checked
    // against the dialing host) and the links that dial and track other hosts.
    let peer_hello = Hello::new(built.build.clone(), host_id.clone(), "peer")
        .with_machine(layout.machine.clone());
    let peer_server = ControlServer::new(
        peer_gate(&node),
        peer_hello.clone(),
        ConnConfig {
            // A peer node is no client installation: what it stamps on frames is not trusted.
            trust_frame_client: false,
            ..ConnConfig::default()
        },
    );
    let mut links_cfg = LinksConfig::new(
        host_id.clone(),
        layout.data.join("links"),
        layout.ssh_dir(),
        peer_hello,
    );
    links_cfg.backoff = link_backoff(
        o.link_backoff_initial.unwrap_or(LINK_BACKOFF_INITIAL),
        o.link_backoff_max.unwrap_or(LINK_BACKOFF_MAX),
    );
    let links = Links::start(links_cfg, &node, peer_server.clone());
    // Pairing: the keys of this node's links and the line that lets another host's link in,
    // whose forced command is this executable's peer bridge under this daemon's layout.
    let pairing = {
        let forced_exe = std::fs::canonicalize(&exe)
            .map(|p| wasit_process::plain_path(&p))
            .unwrap_or_else(|_| exe.clone());
        let mut cfg = PairConfig::new(layout.data.join("links"), o.forced_command(&forced_exe));
        cfg.authorized_keys = o.authorized_keys();
        cfg.host_key_files = o.ssh_host_keys();
        cfg.admin_keys = wasl_node::detect_admin_keys().await;
        Pairing::new(cfg, links.clone())
    };

    // The file supervisor: `wasl.toml`, applied once ready (step 10) and on reload.
    let file_supervisor = FileSupervisor::new(
        layout.config_file(),
        &layout.data.join("wasl"),
        host_id.clone(),
        socket.clone(),
        client_hello(&built.build, &host_id),
    );

    // 6. The core mux.
    let token = CancellationToken::new();
    let stopper = Stopper::new(token.clone());
    let events = Events::new();
    let core = DaemonService {
        info: DaemonInfo {
            identity: built.identity.clone(),
            host_id: host_id.clone(),
            machine: layout.machine.clone(),
            data_dir: layout.data.display().to_string(),
            pid: std::process::id(),
            exe: exe.display().to_string(),
            socket: socket.display().to_string(),
            parts: Default::default(),
        },
        parts: built.parts.clone(),
        stopper: stopper.clone(),
        events: events.clone(),
    };
    let runtime = RuntimeService::new(
        manager.clone(),
        discovery.clone(),
        host_id.clone(),
        built.build.clone(),
    )
    .with_environment(env.clone());
    let mux = ServiceMux::new()
        .with(
            wasit_runtime::wire::ROUTES.iter().copied(),
            Arc::new(runtime),
        )
        .and_then(|m| {
            m.with(
                wasit_runtime::wire::DIAG_ROUTES.iter().copied(),
                Arc::new(wasit_runtime::DiagService::new(manager.clone())),
            )
        })
        .and_then(|m| {
            m.with(
                wasl_proto::ROUTES.iter().copied(),
                Arc::new(NodeService::new(node.clone())),
            )
        })
        .and_then(|m| {
            m.with(
                wasl_proto::links::LINK_ROUTES.iter().copied(),
                links.service(),
            )
        })
        .and_then(|m| {
            m.with(
                wasl_proto::pair::PAIR_ROUTES.iter().copied(),
                pairing.service(),
            )
        })
        .and_then(|m| {
            m.with(
                crate::file_supervisor::ROUTES.iter().copied(),
                Arc::new(ConfigService(file_supervisor.clone())),
            )
        })
        .and_then(|m| m.with(crate::service::ROUTES.iter().copied(), Arc::new(core)));
    let mut mux = match mux {
        Ok(m) => m,
        Err(e) => return failed("services", 1, diag::ours("services", &e), e),
    };

    // 7–8. The parts.
    let supervision = Supervision::default();
    let ctx_for = |part: &str| PartCtx {
        layout: layout.clone(),
        part_dir: layout.part_dir(part),
        host_id: host_id.clone(),
        identity: built.identity.clone(),
        sessions: manager.clone(),
        discovery: discovery.clone(),
        drivers: drivers.clone(),
        env: env.clone(),
        node: node.clone(),
        supervision: supervision.clone(),
        exe: exe.clone(),
        socket: socket.clone(),
        diag_dir: layout.diag(),
        shutdown: token.clone(),
    };
    for p in &built.parts {
        let phase = Instant::now();
        mux = match p.mount(&ctx_for(p.name()), mux).await {
            Ok(m) => m,
            Err(e) => return failed("part_mount", 1, e.reason, e.full),
        };
        emit(WaslEvent::DaemonPartMounted {
            part: Code::new(p.name()),
            ms: diag::ms(phase),
        });
    }
    let mut root: Arc<dyn Service> = Arc::new(mux);
    for p in &built.parts {
        root = match p.wrap(&ctx_for(p.name()), root).await {
            Ok(r) => r,
            Err(e) => return failed("part_wrap", 1, e.reason, e.full),
        };
    }

    // 9. The server.
    let features = std::iter::once(CLIENT_FEATURE.to_string())
        .chain(built.parts.iter().flat_map(|p| p.features()));
    let server = ControlServer::new(
        root,
        Hello::new(built.build.clone(), host_id, "daemon")
            .with_machine(layout.machine.clone())
            .with_features(features),
        ConnConfig::default(),
    )
    .with_admission(Arc::new(Gate {
        parts: built.parts.clone(),
    }));
    match supervision.take() {
        Some(claim) => {
            node.attach_uplink(claim.uplink);
            node.set_spawn_authority(claim.spawn_authority);
            // The claiming part is the supervisor: handoffs always raise gates here.
            node.set_supervisor_probe(Arc::new(|| true));
        }
        None => node.attach_server(&server),
    }
    // Node-to-node messages go over the direct links; the route attached above (the hub's
    // relay) stays the fallback for a host with no link. Only the transport is replaced: the
    // spawn authority and the supervisor probe set above stay.
    node.attach_transport(Arc::new(links.transport(node.peer_transport())));
    let peer_listener = match bind_peer_endpoint(&layout.peer_socket()).await {
        Ok(l) => l,
        Err(e) => return failed("listen_peer", 1, diag::ours("listen", &e), e),
    };
    let peers = PeerEndpoint {
        server: peer_server.clone(),
        links: links.clone(),
        local: node.host_id().to_string(),
    };

    // 10. Readiness.
    let ready = Readiness {
        ready: true,
        pid: std::process::id(),
        endpoint: socket.display().to_string(),
        extra: serde_json::Map::from_iter([("build".to_string(), built.build.clone().into())]),
    };
    // Whoever started this daemon may have given up and closed the pipe by now. The daemon is
    // healthy and serves anyway: that starter finds it by connecting.
    if let Err(e) = wasit_control::write_readiness(&ready).await {
        emit(WaslEvent::DaemonReadinessUnwritten {
            error: ErrorInfo::io(&e),
        });
    }
    drop(starting);
    emit(WaslEvent::DaemonReady {
        pid: std::process::id(),
    });
    // `wasl.toml`, once the endpoint serves (the supervisor is a client of it). A file that
    // does not apply leaves the node as it was; `wasl reload` says why.
    // Its workstreams follow this host's sessions from then on.
    file_supervisor.watch_sessions();
    tokio::spawn(async move {
        if let Err(e) = file_supervisor.apply().await {
            eprintln!("wasl: {}: {}", e.code, e.message);
        }
    });
    // Developer text (`WASL_LOG`): stderr only, never the diagnostics file.
    crate::diag::dev_line(format_args!(
        "serving {} at {} (pid {})",
        built.build,
        socket.display(),
        std::process::id()
    ));

    // 11. Serve until stopped.
    let (code, reason) = tokio::select! {
        r = serve_all(&server, listener, alias, peers.serve(peer_listener)) => match r {
            Ok(()) => (ExitCode::SUCCESS, "serve_ended"),
            Err(e) => {
                eprintln!("wasl: serve failed: {e}");
                (ExitCode::from(1), "serve_failed")
            }
        },
        what = termination() => (ExitCode::SUCCESS, what),
        _ = requested_and_told(&stopper, &events) => (ExitCode::SUCCESS, "request"),
    };
    // The listeners, and with them the instance locks, ended with the `select!` above: from
    // here on a successor may start.
    emit(WaslEvent::DaemonShutdown {
        reason: Code::new(reason),
    });
    crate::diag::dev_line(format_args!("shutting down ({reason})"));
    let goodbye = match stopper.reason() {
        ShutdownReason::Replace { .. } => {
            RpcError::new(RESTARTING, "the daemon is restarting as a newer build")
        }
        ShutdownReason::Requested => RpcError::new(codes::SHUTTING_DOWN, "server shutting down"),
    };
    // Each step below is bounded by its component and recorded, so a slow one is named.
    let stopping = std::time::Instant::now();
    let step = |step: Code| {
        emit(WaslEvent::DaemonStopStep {
            step,
            ms: diag::ms(stopping),
        })
    };
    token.cancel();
    // The links first (no new dials, none kept), then the connections of the peer endpoint,
    // then the clients'.
    links.shutdown().await;
    step(Code::st("links"));
    peer_server
        .shutdown_with(goodbye.clone(), GOODBYE_GRACE)
        .await;
    step(Code::st("peers"));
    server.shutdown_with(goodbye, GOODBYE_GRACE).await;
    step(Code::st("connections"));
    for p in built.parts.iter().rev() {
        p.shutdown().await;
        step(Code::new(p.name()));
    }
    step(Code::st("exiting"));
    crate::diag::dev_line(format_args!("stopped"));
    code
}

/// Creates the data directory and installs the diagnostics sink in it (every role starts on
/// the shared file; the daemon moves to `daemon.ndjson` once it holds its locks).
async fn open_data(layout: &Layout, build: &str) -> Result<(), ExitCode> {
    if let Err(e) = tokio::fs::create_dir_all(&layout.data).await {
        eprintln!("wasl: cannot create {}: {e}", layout.data.display());
        return Err(ExitCode::from(1));
    }
    diag::start(Role::Daemon, build, layout.diag());
    Ok(())
}

/// A stop was requested; a replacement's `Restarting` has reached every `daemon.events`
/// subscriber. Runs while the listeners still serve (they and their locks go when this
/// returns), so the frames leave before the goodbye. The wait is bounded by the goodbye grace:
/// a subscriber whose connection is stuck must not keep this daemon, and its successor, waiting.
async fn requested_and_told(stopper: &Stopper, events: &Events) {
    stopper.requested().await;
    if let ShutdownReason::Replace { by } = stopper.reason() {
        // Past the grace the goodbye goes out anyway; a subscriber not told sees it instead.
        let _ = tokio::time::timeout(GOODBYE_GRACE, events.finish(DaemonEvent::Restarting { by }))
            .await;
    }
}

/// Resolves this node's host id and stores it in `node.json` (atomically) before anything is
/// served under it.
fn settle_host_id(o: &Options, layout: &Layout) -> Result<HostIdentity, ExitCode> {
    let identity = o
        .clone()
        .with_config_host_id(layout)
        .host_identity(layout)
        // The text quotes the ids given: only its size and fingerprint are recorded.
        .map_err(|e| failed("host_id", 2, foreign("host_id", &e), &e))?;
    node_file::write_node_file(layout, &identity.host_id)
        .map_err(|e| failed("host_id", 1, ErrorInfo::io(&e), &e))?;
    Ok(identity)
}

/// The hello this daemon's own client calls (probing a running daemon) carry.
pub(crate) fn client_hello(build: &str, host_id: &str) -> Hello {
    let hello = Hello::new(build, host_id, "cli").with_features([CLIENT_FEATURE]);
    match crate::own_client_id() {
        Some(c) => hello.with_client(c),
        None => hello,
    }
}

/// Binds `socket` under its instance lock. When a daemon holds it, that daemon is replaced if
/// this build is strictly newer (it is asked to exit and its lock is waited for, then the bind
/// is tried once more); otherwise this one exits with `EXIT_ANOTHER_INSTANCE`.
async fn bind_or_replace(
    socket: &Path,
    own: &DaemonIdentity,
    hello: Hello,
) -> Result<impl Listener, ExitCode> {
    let held = match bind_local_exclusive(socket).await {
        Ok(l) => return Ok(l),
        Err(BindError::Lock(LockError::Held(p))) => p,
        Err(e) => return Err(failed("listen", 1, diag::ours("listen", &e), e)),
    };
    let running = match client::probe_at(socket, hello.clone()).await {
        Ok(Some(info)) => info.identity,
        // Holding the lock but not answering: it is on its way out or not a daemon of ours.
        Ok(None) => return Err(another(&held, "another daemon holds this endpoint")),
        Err(e) => {
            return Err(another(
                &held,
                format!("another daemon holds this endpoint ({e})"),
            ))
        }
    };
    let verdict = may_replace(own, &running, ReplacePolicy::Automatic);
    emit(WaslEvent::DaemonFoundRunning {
        running: Ident::new(&running.core),
        verdict: Code::st(verdict_code(&verdict)),
    });
    if let Verdict::Keep(_) = verdict {
        return Err(another(
            &held,
            format!("a daemon ({}) is already running", describe(&running)),
        ));
    }
    if let Err(e) =
        client::stop_at(socket, hello, ShutdownReason::Replace { by: own.clone() }).await
    {
        return Err(failed("replace", 1, diag::ours("replace", &e), e));
    }
    match bind_local_exclusive(socket).await {
        Ok(l) => Ok(l),
        // Another start took it after the old daemon left: that one serves.
        Err(BindError::Lock(LockError::Held(p))) => {
            Err(another(&p, "another daemon started first"))
        }
        Err(e) => Err(failed("listen", 1, diag::ours("listen", &e), e)),
    }
}

/// `core x.y.z [build …] parts a/1, b/2` for messages.
fn describe(id: &DaemonIdentity) -> String {
    let parts: Vec<String> = id
        .parts
        .iter()
        .map(|(n, p)| format!("{n}/{}", p.version))
        .collect();
    if parts.is_empty() {
        format!("core {}, build {}", id.core, id.build)
    } else {
        format!(
            "core {}, build {}, parts {}",
            id.core,
            id.build,
            parts.join(", ")
        )
    }
}

/// The verdict as a record code.
fn verdict_code(v: &Verdict) -> &'static str {
    use wasl_proto::daemon::{KeepWhy, ReplaceWhy};
    match v {
        Verdict::Keep(KeepWhy::Same) => "keep_same",
        Verdict::Keep(KeepWhy::OlderCore) => "keep_older_core",
        Verdict::Keep(KeepWhy::MissingPart(_)) => "keep_missing_part",
        Verdict::Keep(KeepWhy::OlderPart(_)) => "keep_older_part",
        Verdict::Keep(KeepWhy::Unordered) => "keep_unordered",
        Verdict::Replace(ReplaceWhy::NewerCore) => "replace_newer_core",
        Verdict::Replace(ReplaceWhy::NewerPart(_)) => "replace_newer_part",
        Verdict::Replace(ReplaceWhy::AddsPart(_)) => "replace_adds_part",
        Verdict::Replace(ReplaceWhy::DifferentBuild) => "replace_different_build",
    }
}

/// Re-adopts the session runtime's sessions and records how it went.
async fn adopt_sessions(manager: &SessionManager) {
    match manager.adopt_all().await {
        Ok(r) => {
            emit(WaslEvent::DaemonAdopted {
                running: count(r.running.len()),
                finished: count(r.finished.len()),
                errors: count(r.errors.len()),
            });
            for (dir, e) in r.errors {
                emit(WaslEvent::DaemonAdoptError {
                    session: Ident::new(
                        &dir.file_name()
                            .map_or_else(String::new, |n| n.to_string_lossy().into_owned()),
                    ),
                    // The runtime's reason can quote a file of the session: size and
                    // fingerprint only.
                    error: foreign("adopt", &e),
                });
            }
        }
        // Only `io_err` of the runtime's directory scan: an operation and the OS's reason.
        Err(e) => emit(WaslEvent::DaemonScanFailed {
            error: diag::ours("scan", &e),
        }),
    }
}

/// Serves `main` and, when there is one, the legacy `alias` on the one server, and the peer
/// endpoint (`peers`) beside them.
async fn serve_all<L: Listener, A: Listener>(
    server: &ControlServer,
    main: L,
    alias: Option<A>,
    peers: impl std::future::Future<Output = std::io::Result<()>>,
) -> std::io::Result<()> {
    let clients = async {
        match alias {
            None => server.serve(main).await,
            Some(a) => tokio::try_join!(server.serve(main), server.serve(a)).map(|_| ()),
        }
    };
    tokio::try_join!(clients, peers).map(|_| ())
}

/// Binds the peer endpoint (`<run>/peer.sock`, owner-only) under its own lock.
async fn bind_peer_endpoint(path: &Path) -> Result<impl Listener, BindError> {
    let l = bind_local_exclusive(path).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(
            |source| BindError::Io {
                path: path.display().to_string(),
                source,
            },
        )?;
    }
    Ok(l)
}

/// The peer endpoint: each connection starts with a preamble line saying which host dials and
/// which it means ([`wasl_proto::PeerOpenLine`]); the rest is a control connection served the
/// node-to-node methods, admitted only for the host the preamble named.
struct PeerEndpoint {
    server: ControlServer,
    links: Links,
    local: String,
}

impl PeerEndpoint {
    /// Accepts until the listener is dropped (with the daemon's other listeners).
    async fn serve(self, mut listener: impl Listener) -> std::io::Result<()> {
        let this = Arc::new(self);
        let mut failures = 0u32;
        loop {
            match listener.accept().await {
                Ok(Some(io)) => {
                    failures = 0;
                    tokio::spawn(this.clone().open(io));
                }
                Ok(None) => return Ok(()),
                // A transient accept failure (descriptor exhaustion, an aborted connect) must
                // not end the daemon: the same backoff as the server's own accept loop.
                Err(_) => {
                    failures = failures.saturating_add(1);
                    tokio::time::sleep(Duration::from_millis(10u64 << failures.min(7))).await;
                }
            }
        }
    }

    /// Reads the preamble of `io` and serves it, or closes it saying why.
    async fn open(self: Arc<Self>, mut io: wasit_control::BoxDuplex) {
        use tokio::io::AsyncWriteExt;
        let open = match read_preamble(&mut io).await {
            Ok(o) => o,
            Err(reason) => {
                emit(WaslEvent::LinkPeerRefused {
                    reason: Code::st(reason),
                });
                return;
            }
        };
        if let Some(to) = open.to.as_deref().filter(|to| *to != self.local) {
            emit(WaslEvent::LinkPeerRefused {
                reason: Code::st("wrong_host"),
            });
            let reason = RpcError::new(
                codes::WRONG_HOST,
                format!("this is host {}, not {to}", self.local),
            );
            let frame = wasit_control::Frame::Goodbye { reason };
            if let Ok(line) =
                wasit_control::wire::encode(&frame, wasit_control::wire::DEFAULT_MAX_FRAME)
            {
                // Best effort: the dialer may be gone already.
                let _ = io.write_all(&line).await;
                let _ = io.flush().await;
            }
            return;
        }
        self.server
            .serve_connection_with(io, self.links.peer_admission(&open.from));
    }
}

/// The preamble line of a peer connection, read byte by byte so nothing after its newline is
/// consumed (the control connection starts there). `Err` is why it is refused.
async fn read_preamble(
    io: &mut wasit_control::BoxDuplex,
) -> Result<wasl_proto::PeerOpen, &'static str> {
    use tokio::io::AsyncReadExt;
    let mut line = Vec::new();
    loop {
        let mut b = [0u8; 1];
        match io.read(&mut b).await {
            Ok(0) | Err(_) => return Err("io"),
            Ok(_) if b[0] == b'\n' => break,
            Ok(_) => {
                line.push(b[0]);
                if line.len() >= wasl_proto::links::PEER_OPEN_MAX {
                    return Err("too_long");
                }
            }
        }
    }
    serde_json::from_slice::<wasl_proto::PeerOpenLine>(&line)
        .map(|l| l.peer_open)
        .map_err(|_| "malformed")
}

/// Admission: each part in order, then the core, which requires the daemon protocol feature.
struct Gate {
    parts: Vec<Arc<dyn DaemonPart>>,
}

impl Admission for Gate {
    fn admit(&self, client: &Hello) -> Result<(), RpcError> {
        for p in &self.parts {
            p.admit(client)?;
        }
        if client.features.iter().any(|f| f == CLIENT_FEATURE) {
            Ok(())
        } else {
            Err(RpcError::new(
                UPDATE_REQUIRED,
                format!("update the Wasl client on {}", client.host_id.0),
            ))
        }
    }
}

/// Which layout a daemon would serve, for `identity` (no daemon is started).
pub(crate) async fn info_without_serving(
    built: &Built,
    o: &Options,
    layout: &Layout,
) -> DaemonInfo {
    let mut info = DaemonInfo {
        identity: built.identity.clone(),
        // What a start would choose (nothing is written: no daemon is started).
        host_id: o.helper_host_id(layout),
        machine: layout.machine.clone(),
        data_dir: layout.data.display().to_string(),
        pid: std::process::id(),
        exe: std::env::current_exe()
            .map(|p| p.display().to_string())
            .unwrap_or_default(),
        socket: layout.socket().display().to_string(),
        parts: Default::default(),
    };
    for p in &built.parts {
        info.parts.insert(p.name().to_string(), p.info().await);
    }
    info
}

#[cfg(unix)]
async fn termination() -> &'static str {
    use tokio::signal::unix::{signal, SignalKind};
    match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(mut t), Ok(mut i)) => tokio::select! {
            _ = t.recv() => "SIGTERM",
            _ = i.recv() => "SIGINT",
        },
        _ => {
            emit(WaslEvent::DaemonSignalHandlersFailed {});
            std::future::pending().await
        }
    }
}

#[cfg(windows)]
async fn termination() -> &'static str {
    match tokio::signal::ctrl_c().await {
        Ok(()) => "ctrl-c",
        Err(_) => {
            emit(WaslEvent::DaemonSignalHandlersFailed {});
            std::future::pending().await
        }
    }
}
