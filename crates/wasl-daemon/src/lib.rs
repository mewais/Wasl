//! The Wasl host daemon: a Wasit session runtime and a Wasl node behind one endpoint, its
//! lifecycle (single instance, start, replace, stop) and its helper entries, as a library a
//! binary runs with [`run`]. A build adds [`part::DaemonPart`]s (`wasl` adds none; Marsad adds
//! its host and hub parts). Wasl never depends on Marsad: everything Marsad-specific comes in
//! through parts.
//!
//! ```text
//! <bin> serve    [--root <dir>] [--run-dir <dir>] [--socket <path>] [--host-id <id>]
//!                [--adopt-host-id <id>] [options]
//! <bin> bridge   [same] [--no-start] [--peer --from <host> [--to <host>] [--forced] [--hopped]]
//! <bin> stop     [--root <dir>] [--run-dir <dir>] [--socket <path>]
//! <bin> identity [same as serve]
//! <bin> mcp      [--socket <path> | --root <dir> [--run-dir <dir>]] (--session <id> | --name <agent>)
//! <bin> shim     <wasit-shim arguments>
//! <bin> pair|peer|connect|session|gates|reload …   (standalone Wasl; see `commands`)
//! <bin> <driver wrapper> …
//! ```
//!
//! * `serve` runs the daemon (see `serve.rs` for its order, admission and shutdown). It prints
//!   one JSON readiness line once it accepts connections; with another daemon serving it exits
//!   with `wasit_control::EXIT_ANOTHER_INSTANCE` and prints nothing on stdout, unless that one
//!   is strictly older (then it replaces it).
//! * `bridge` pipes stdio to the daemon, first making sure one of this build or a newer one
//!   runs (`client::ensure_daemon`, automatic policy); `--no-start` only looks. `--peer` opens
//!   the peer endpoint for a direct link from `--from` instead. `--forced` is a pair key's
//!   forced command: the dialer's own command (`SSH_ORIGINAL_COMMAND`) must be that peer bridge
//!   for the key's host, else the bridge ends with `not_bridge`. A peer bridge for a `--to` this
//!   node is not hops, once, to the machine of the same shared root whose node is (see
//!   `hop.rs`); `--hopped` marks the far end of such a hop.
//! * `stop` asks the daemon to exit and waits until its lock is free.
//! * `identity` prints the `daemon.info` this build would serve with these flags, without
//!   starting anything (`client::identity_of_exe`).
//! * `mcp` is the stdio MCP server an agent CLI launches (see `wasl-mcp`); `shim` the
//!   per-session process holder; a driver's wrapper name runs that wrapper.
//!
//! The host id is chosen once and stored in `<data>/node.json` (see [`node_file`]): on a first
//! start `--adopt-host-id` (what a replacing daemon is started with), else `--host-id`, else
//! the machine's host name; afterwards the stored id wins and a differing `--host-id` is
//! ignored (and recorded).
//!
//! Options: `--driver-bin <driver>=<path>`, `--driver-env <driver>=<KEY>=<VALUE>`
//! (repeatable), `--handshake-timeout-ms N`, `--command-timeout-ms N`, `--stop-grace-ms N`,
//! `--spawn-wait-ms N` (how long a spawn request waits for an unreachable supervisor),
//! `--spawn-reattach-ms N` (how long an asking spawn request waits for its caller to come back),
//! `--link-backoff-initial N` (first retry delay of a dialed direct link, ms; default 5000) and
//! `--link-backoff-max N` (longest retry delay, ms; the link stops retrying once its next delay
//! would exceed it; default 900000 = 15 min), `--authorized-keys <path>` (where accepted pair
//! keys go; env `WASL_AUTHORIZED_KEYS`; default `~/.ssh/authorized_keys`), `--ssh-host-key
//! <path>` (repeatable: this machine's ssh host public keys a pairing hands out; env
//! `WASL_SSH_HOST_KEYS`, a path list; default `/etc/ssh/ssh_host_{ed25519,ecdsa,rsa}_key.pub`),
//! and each part's flags. An unknown flag is an error.

pub mod client;
pub mod layout;
pub mod node_file;
pub mod part;

mod adopt;
mod cli;
mod commands;
mod config;
mod data_move;
mod diag;
mod file_supervisor;
mod hop;
mod serve;
mod service;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::process::ExitCode;
use std::sync::Arc;

use wasit_control::{local_endpoint, Stopped};
use wasit_diag::{Code, ErrorInfo, HomePath, Ident};
use wasl_proto::daemon::{DaemonIdentity, PartIdentity, ReplacePolicy, ShutdownReason};
use wasl_proto::diag::{emit, foreign, WaslEvent};

pub use client::{ensure_daemon, identity_of_exe, probe, stop, EnsureError, EnsureSpec, Ensured};
pub use layout::{default_root, machine_key, Layout, Legacy};
pub use node_file::{resolve_host_id, HostIdSource, HostIdentity};
pub use part::{
    AlreadyClaimed, DaemonPart, FlagSpec, PartArgs, PartBuild, PartCtx, PartError, PartSpec,
    Supervision, SupervisionClaim,
};

use cli::Options;
use diag::Role;
use serve::Built;

/// The core's version: `DaemonIdentity::core`.
pub const CORE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// A binary built on this daemon.
pub struct DaemonBuild {
    /// The binary's name, for messages.
    pub name: &'static str,
    /// The exact build id (`Hello::build`, `DaemonIdentity::build`).
    pub build: String,
    /// The Rust target triple the binary was built for.
    pub target: &'static str,
    /// The parts this binary offers, in registration order.
    pub parts: Vec<PartSpec>,
    /// Commands of the binary's own, tried for a command the core does not know:
    /// `Some(exit)` when it handled it.
    pub extra: fn(&str, &[String]) -> Option<ExitCode>,
}

/// Runs the command in this process's arguments (see the crate docs).
pub fn run(build: DaemonBuild) -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let Some(cmd) = args.next() else {
        return usage(&build);
    };
    if cmd == "shim" {
        // Before anything else: the shim builds its own runtime, and its guard re-exec comes
        // back through here with the same argv.
        let rest: Vec<OsString> = args.collect();
        let code = wasit_shim::run(rest);
        return ExitCode::from(u8::try_from(code).unwrap_or(1));
    }
    let rest: Vec<String> = match args.map(|a| a.into_string()).collect() {
        Ok(v) => v,
        Err(bad) => {
            eprintln!("{}: argument is not UTF-8: {bad:?}", build.name);
            return ExitCode::from(2);
        }
    };
    let Some(cmd) = cmd.to_str().map(str::to_owned) else {
        return usage(&build);
    };
    // A driver's wrapper (the bridge of a Kilo session): the sessions this host starts launch it.
    if let Some(code) = wasit_runtime::run_wrapper(&cmd, &rest) {
        return code;
    }
    #[cfg(feature = "panic-test")]
    let rest = diag::take_panic_test(rest);
    diag::init_tracing();
    if cmd == "mcp" {
        // No sink (see `diag`), but the hook: a panic prints and records nothing unless a
        // developer asked for stderr output.
        wasit_diag::install_panic_hook(diag::developer());
        diag::panic_point();
        return wasl_mcp::run_with(&rest, own_client_id(), mcp_ensure(&build));
    }
    if let Some(code) = commands::run(&build, &cmd, &rest) {
        return code;
    }
    let known = matches!(cmd.as_str(), "serve" | "bridge" | "stop" | "identity");
    if !known {
        return (build.extra)(&cmd, &rest).unwrap_or_else(|| usage(&build));
    }
    let o = match Options::parse(&rest, &build.parts, cmd == "bridge") {
        Ok(o) => o,
        Err(e) => {
            eprintln!("{}: {e}", build.name);
            return usage(&build);
        }
    };
    let built = if cmd == "stop" {
        None
    } else {
        match build_parts(&build, &o) {
            Ok(b) => Some(b),
            Err(e) => {
                eprintln!("{}: {e}", build.name);
                return ExitCode::from(2);
            }
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("{}: cannot start the runtime: {e}", build.name);
            return ExitCode::from(1);
        }
    };
    let code = match (cmd.as_str(), built) {
        ("serve", Some(b)) => rt.block_on(serve::serve(b, o)),
        ("bridge", Some(b)) => rt.block_on(bridge(b, o)),
        ("identity", Some(b)) => rt.block_on(identity(b, o)),
        _ => rt.block_on(stop_command(&build, o)),
    };
    if cmd == "bridge" {
        // Dropped normally, as the standalone bridge always was: the runtime then waits for
        // its blocking stdin reader, so a bridge whose daemon went away lives on until its
        // dialer closes stdin. The dialing side relies on this: its link notices the loss by
        // its own liveness check instead of redialling at once, and Wasit's supervised link
        // parks after a few `bridge_unavailable` answers in a row — a daemon restarting
        // (seconds) would otherwise leave the link parked. (tests/resilience.rs
        // `sender_restart_mid_task_still_gets_the_result`.)
        drop(rt);
    } else {
        // A lock wait may still block a thread of its own; the process is ending.
        rt.shutdown_background();
    }
    code
}

/// This installation's client id (`<default root>/client_id`, created on first use), carried
/// in the hellos of the CLI and the MCP front-end so a daemon can tell this installation's
/// calls apart from others'. `None` when the file cannot be read or created: the hello then
/// goes without one (recorded).
pub(crate) fn own_client_id() -> Option<wasit_control::ClientId> {
    static ID: std::sync::OnceLock<Option<wasit_control::ClientId>> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        match wasit_control::client_id::load_or_create(&default_root().join("client_id")) {
            Ok(id) => Some(id),
            Err(e) => {
                emit(WaslEvent::ClientIdUnavailable {
                    error: ErrorInfo::io(&e),
                });
                None
            }
        }
    })
    .clone()
}

fn usage(build: &DaemonBuild) -> ExitCode {
    eprintln!(
        "usage: {n} serve|bridge|stop|identity [--root <dir>] [--run-dir <dir>] [--socket <path>] [options] | {n} pair|peer|connect|session|gates|reload … | {n} mcp [--socket <path>] [--root <dir>] [--run-dir <dir>] (--session <id> | --name <agent>) | {n} shim <args>",
        n = build.name
    );
    ExitCode::from(2)
}

/// The `mcp` hook that finds or starts the machine daemon (automatic policy) when no socket
/// is given, so `mcp --name <agent>` works without a daemon running beforehand. `None` when
/// this build cannot make its own identity (then `mcp` needs `--socket`).
fn mcp_ensure(build: &DaemonBuild) -> Option<wasl_mcp::EnsureDaemon> {
    let defaults = Options::parse(&[], &build.parts, false).ok()?;
    let built = build_parts(build, &defaults).ok()?;
    let (own, build_id) = (built.identity, built.build);
    Some(Box::new(move |at: wasl_mcp::DaemonLocation| {
        Box::pin(async move {
            let opts = Options {
                root: at.root,
                run_dir: at.run_dir,
                ..defaults
            };
            let (info, _, _) = commands::ensure_running(&opts, own, &build_id).await?;
            Ok(std::path::PathBuf::from(info.socket))
        })
    }))
}

/// Builds the parts these options enable, and the identity they make.
fn build_parts(build: &DaemonBuild, o: &Options) -> Result<Built, String> {
    let mut parts: Vec<Arc<dyn DaemonPart>> = Vec::new();
    let mut ids = BTreeMap::new();
    for (spec, args) in build.parts.iter().zip(&o.parts) {
        if let Some(p) = (spec.build)(args)? {
            ids.insert(
                spec.name.to_string(),
                PartIdentity {
                    version: spec.version.to_string(),
                    satisfies: spec.satisfies.iter().map(|s| s.to_string()).collect(),
                },
            );
            parts.push(Arc::from(p));
        }
    }
    Ok(Built {
        build: build.build.clone(),
        identity: DaemonIdentity {
            core: CORE_VERSION.to_string(),
            build: build.build.clone(),
            target: build.target.to_string(),
            parts: ids,
        },
        parts,
    })
}

async fn identity(built: Built, o: Options) -> ExitCode {
    let layout = match o.layout() {
        Ok(l) => l,
        Err(e) => {
            eprintln!("wasl: {e}");
            return ExitCode::from(2);
        }
    };
    let info = serve::info_without_serving(&built, &o, &layout).await;
    match serde_json::to_string(&info) {
        Ok(line) => {
            println!("{line}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("wasl: {e}");
            ExitCode::from(1)
        }
    }
}

async fn bridge(built: Built, o: Options) -> ExitCode {
    let code = bridge_inner(built, o).await;
    diag::finish();
    code
}

async fn bridge_inner(built: Built, o: Options) -> ExitCode {
    let layout = match o.layout() {
        Ok(l) => l,
        Err(e) => {
            // No data directory, so nothing is recorded; the hub is still told why.
            let why = e.to_string();
            return bridge_unavailable(None, false, &why, foreign("layout", &why)).await;
        }
    };
    // A short-lived process of the machine: its few records go to the shared file.
    diag::start(Role::Bridge, &built.build, layout.diag());
    diag::panic_point();
    let host_id = o.helper_host_id(&layout);
    emit(WaslEvent::BridgeStart {
        host_id: Ident::new(&host_id),
        pid: std::process::id(),
        data: HomePath::new(&layout.data),
    });
    let mut peer = o.peer.clone();
    let mut hopped = o.hopped;
    // A pair key's forced command: what the dialer asked for is checked before anything else
    // happens, and only the peer bridge for the key's own host goes on.
    if o.forced {
        let from = peer.as_ref().map_or("", |p| p.from.as_str());
        let original = std::env::var("SSH_ORIGINAL_COMMAND").ok();
        match cli::forced_ask(original.as_deref(), from) {
            Ok(ask) => {
                if let Some(p) = peer.as_mut() {
                    p.to = ask.to;
                }
                hopped |= ask.hopped;
            }
            Err(why) => return not_bridge(why).await,
        }
    }
    // A peer link that landed on another host than the one dialed: said before anything is
    // started here, so the dialer parks the route instead of linking to the wrong node —
    // unless this is another machine of the host's shared home, which hops on to it.
    if let Some(p) = &peer {
        if let Some(to) = p.to.as_deref().filter(|to| *to != host_id) {
            if hopped {
                return wrong_host(to, &host_id).await;
            }
            return match node_file::hosts_serving(&layout, to).as_slice() {
                [] => wrong_host(to, &host_id).await,
                [hostname] => hop::run(&o, &p.from, to, hostname).await,
                many => hop_ambiguous(to, many).await,
            };
        }
    }
    let hello = serve::client_hello(&built.build, &host_id);
    let exe = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => {
            emit(WaslEvent::BridgeDaemon {
                outcome: Code::st("failed"),
                error: Some(ErrorInfo::io(&e)),
            });
            let why = format!("cannot locate the executable: {e}");
            return bridge_unavailable(Some(&layout.socket()), false, &why, ErrorInfo::io(&e))
                .await;
        }
    };
    let spec = EnsureSpec {
        layout: layout.clone(),
        exe,
        args: std::iter::once("serve".to_string())
            .chain(o.raw.iter().cloned())
            .map(OsString::from)
            .collect(),
        env: Vec::new(),
        own: built.identity.clone(),
        policy: ReplacePolicy::Automatic,
        hello: hello.clone(),
    };
    let found = if o.no_start {
        client::find_running(&layout, &hello)
            .await
            .map(|r| r.map(|(socket, _)| (socket, "running")))
    } else {
        client::ensure_daemon(spec.clone()).await.map(|e| {
            let how = match e {
                Ensured::Running(_) => "running",
                Ensured::Started(_) => "started",
                Ensured::Replaced { .. } => "replaced",
            };
            Some((std::path::PathBuf::from(&e.info().socket), how))
        })
    };
    let socket = match found {
        Ok(Some((socket, how))) => {
            emit(WaslEvent::BridgeDaemon {
                outcome: Code::st(how),
                error: None,
            });
            socket
        }
        // `--no-start` and nothing runs: the bridge reports the daemon unavailable below.
        Ok(None) => {
            emit(WaslEvent::BridgeDaemon {
                outcome: Code::st("unavailable"),
                error: None,
            });
            layout.socket()
        }
        Err(e) => {
            let outcome = match e {
                EnsureError::UpdateRequired(_) => "update_required",
                _ => "failed",
            };
            emit(WaslEvent::BridgeDaemon {
                outcome: Code::st(outcome),
                // What a running daemon or the OS said: code, length and fingerprint only.
                error: Some(foreign(outcome, &e.to_string())),
            });
            let error = foreign(outcome, &e.to_string());
            let why = format!("starting the daemon failed: {e}");
            return bridge_unavailable(Some(&layout.socket()), true, &why, error).await;
        }
    };
    let no_start = o.no_start;
    // Called only when the daemon found above has gone before the bridge connected.
    let start = move || async move {
        if no_start {
            return Err(std::io::Error::other(
                "the daemon is not running (--no-start)",
            ));
        }
        client::ensure_daemon(spec)
            .await
            .map(|_| ())
            .map_err(std::io::Error::other)
    };
    // A peer bridge opens the daemon's peer endpoint and says first who dials and whom it
    // means; the daemon serves it only the node-to-node methods.
    let (endpoint, options) = match &peer {
        None => (socket, wasit_control::BridgeOptions::default()),
        Some(p) => (
            layout.peer_socket(),
            wasit_control::BridgeOptions {
                preamble: Some(
                    wasl_proto::PeerOpenLine {
                        peer_open: wasl_proto::PeerOpen {
                            from: p.from.clone(),
                            to: p.to.clone(),
                        },
                    }
                    .encode(),
                ),
                ..wasit_control::BridgeOptions::default()
            },
        ),
    };
    match wasit_control::bridge(
        tokio::io::stdin(),
        tokio::io::stdout(),
        &local_endpoint(&endpoint),
        start,
        options,
    )
    .await
    {
        Ok(()) => {
            emit(WaslEvent::BridgeEnd {
                reason: Code::st("ended"),
                error: None,
            });
            ExitCode::SUCCESS
        }
        Err(e) => {
            let (reason, error) = match &e {
                wasit_control::BridgeError::Io(io) => ("io_error", ErrorInfo::io(io)),
                // The message carries what the OS or a start said: not kept as text.
                wasit_control::BridgeError::Unavailable(m) => {
                    ("no_daemon", foreign("unavailable", m))
                }
            };
            emit(WaslEvent::BridgeEnd {
                reason: Code::st(reason),
                error: Some(error),
            });
            eprintln!("wasl bridge: {e}");
            ExitCode::from(1)
        }
    }
}

/// Ends a bridge that has no daemon to copy to, the way `wasit_control::bridge` does when its
/// start fails: the hub's connector reads frames on stdout, not stderr, so it is told with a
/// `progress` frame (when a start was attempted) and a `goodbye` with code
/// `bridge_unavailable` carrying `why`, worded as that function words it.
async fn bridge_unavailable(
    socket: Option<&std::path::Path>,
    started: bool,
    why: &str,
    error: ErrorInfo,
) -> ExitCode {
    use wasit_control::{codes, RpcError};
    let message = match socket {
        Some(s) => format!(
            "bridge cannot reach the daemon at {:?}: {why}",
            local_endpoint(s)
        ),
        None => format!("bridge cannot reach the daemon: {why}"),
    };
    goodbye(
        started,
        RpcError::new(codes::BRIDGE_UNAVAILABLE, message),
        "no_daemon",
        Some(error),
    )
    .await
}

/// Ends a peer bridge that runs on another host than the one its dialer meant (`to`): a
/// `goodbye` with code `wrong_host`.
async fn wrong_host(to: &str, here: &str) -> ExitCode {
    use wasit_control::{codes, RpcError};
    goodbye(
        false,
        RpcError::new(codes::WRONG_HOST, format!("this is host {here}, not {to}")),
        "wrong_host",
        None,
    )
    .await
}

/// Ends a forced bridge (a pair key's login) that was asked for something other than the peer
/// bridge of its key's host: a `goodbye` with code `not_bridge`.
async fn not_bridge(why: String) -> ExitCode {
    use wasit_control::{codes, RpcError};
    goodbye(
        false,
        RpcError::new(codes::NOT_BRIDGE, why),
        "not_bridge",
        None,
    )
    .await
}

/// Ends a peer bridge whose host is served by several other machines of this shared home: the
/// hop cannot choose (`goodbye` with code `config`).
async fn hop_ambiguous(to: &str, hostnames: &[String]) -> ExitCode {
    goodbye(
        false,
        wasit_control::RpcError::new(
            wasl_proto::codes::CONFIG,
            format!(
                "several machines of this shared home serve host {to} ({}): the hop cannot choose",
                hostnames.join(", ")
            ),
        ),
        "hop_ambiguous",
        None,
    )
    .await
}

/// Tells the dialer on stdout why this bridge ends (a `progress` frame first when a daemon
/// start was attempted, then `goodbye` with `reason`), records the end and exits with 1.
async fn goodbye(
    started: bool,
    reason: wasit_control::RpcError,
    end: &'static str,
    error: Option<ErrorInfo>,
) -> ExitCode {
    use tokio::io::AsyncWriteExt;
    use wasit_control::wire::{encode, DEFAULT_MAX_FRAME};
    use wasit_control::{Frame, STEP_STARTING_DAEMON};
    let message = reason.message.clone();
    let mut frames = Vec::new();
    if started {
        frames.push(Frame::Progress {
            step: STEP_STARTING_DAEMON.into(),
        });
    }
    frames.push(Frame::Goodbye { reason });
    let mut stdout = tokio::io::stdout();
    // Best effort: if stdout is gone there is nobody to tell.
    for f in &frames {
        if let Ok(line) = encode(f, DEFAULT_MAX_FRAME) {
            let _ = stdout.write_all(&line).await;
        }
    }
    let _ = stdout.flush().await;
    emit(WaslEvent::BridgeEnd {
        reason: Code::st(end),
        error,
    });
    eprintln!("wasl bridge: {message}");
    ExitCode::from(1)
}

async fn stop_command(build: &DaemonBuild, o: Options) -> ExitCode {
    let layout = match o.layout() {
        Ok(l) => l,
        Err(e) => {
            eprintln!("{}: {e}", build.name);
            return ExitCode::from(2);
        }
    };
    diag::start(Role::Stop, &build.build, layout.diag());
    let began = std::time::Instant::now();
    let hello = serve::client_hello(&build.build, &o.helper_host_id(&layout));
    let mut sockets = vec![layout.socket()];
    if layout.socket_override.is_none() {
        // A daemon of an earlier build, when this daemon does not serve its alias.
        sockets.extend(layout.legacy.as_ref().map(|l| l.socket.clone()));
    }
    let mut code = ExitCode::SUCCESS;
    let mut outcome = "not_running";
    let mut error = None;
    for s in sockets {
        match client::stop_at(&s, hello.clone(), ShutdownReason::Requested).await {
            Ok(Stopped::Stopped) => {
                outcome = "stopped";
                println!("stopped");
            }
            Ok(Stopped::NotRunning) => {}
            Err(e) => {
                outcome = match e {
                    wasit_control::StopError::Unreachable(_) => "unreachable",
                    wasit_control::StopError::Lock(_) => "lock_error",
                };
                error = Some(foreign(outcome, &e.to_string()));
                eprintln!("{}: {e}", build.name);
                code = ExitCode::from(1);
            }
        }
    }
    if outcome == "not_running" {
        println!("no daemon running");
    }
    emit(WaslEvent::StopEnd {
        outcome: Code::st(outcome),
        ms: diag::ms(began),
        error,
    });
    diag::finish();
    code
}
