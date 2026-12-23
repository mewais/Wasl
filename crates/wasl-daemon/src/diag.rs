//! The daemon's diagnostics wiring: which file each process role writes, the panic hook, the
//! `tracing` bridge, and the one place where error text from a `Display` is recorded.
//!
//! * `serve` installs a sink on the shared `<data>/diag/aux.ndjson` and **promotes** it to
//!   `daemon.ndjson` once its single-instance lock is held ([`promote_to_daemon`]): a daemon
//!   that loses the race leaves its record in the shared file and never touches
//!   `daemon.ndjson`. The daemon also keeps `aux.ndjson` within bounds.
//! * `bridge` and `stop` are short-lived: they append to `aux.ndjson` and end with [`finish`].
//! * `shim` installs its own sink inside `wasit_shim`; `mcp` runs inside an agent CLI, knows no
//!   data directory and has no sink, only the panic hook (a panic there prints and records
//!   nothing unless a developer asked for stderr output).
//!
//! `tracing` output is counted per minute, never written as text unless a developer sets
//! [`DEV_ENV`] (then plain text on stderr, and a panic prints its usual message too).

use std::path::PathBuf;
use std::time::Instant;

use tracing_subscriber::prelude::*;
use wasit_diag::{Code, ErrorInfo, Ident, Ms, RotateShared, SinkConfig};

use crate::layout::{DIAG_AUX, DIAG_DAEMON};

/// The developer override: plain `tracing` text on stderr, and the usual panic message.
pub const DEV_ENV: &str = "WASL_LOG";

/// A writer of the shared `aux.ndjson` skips (and counts) records once the file holds this much.
const AUX_CAP: u64 = 4 << 20;
/// The daemon rotates `aux.ndjson` when it holds more than this (one older generation is kept).
const AUX_ROTATE: u64 = 1 << 20;
/// `daemon.ndjson` is rotated before a record would take it past this size.
const DAEMON_MAX_BYTES: u64 = 8 << 20;
/// Older generations of `daemon.ndjson` kept (`.1` … `.3`).
const DAEMON_GENERATIONS: u32 = 3;

/// The process roles that write diagnostics; the record's `src`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    Daemon,
    Bridge,
    Stop,
}

impl Role {
    fn src(self) -> &'static str {
        match self {
            Role::Daemon => "daemon",
            Role::Bridge => "bridge",
            Role::Stop => "stop",
        }
    }
}

/// [`DEV_ENV`] is set (and not empty).
pub(crate) fn developer() -> bool {
    std::env::var_os(DEV_ENV).is_some_and(|v| !v.is_empty())
}

/// Installs this process's sink in `dir` (every role starts on the shared file) and the panic
/// hook; a short-lived role records `process.start` at once, a daemon once it holds its lock
/// ([`announce`]). A failed install says so on stderr and the process runs without a sink.
pub(crate) fn start(role: Role, build: &str, dir: PathBuf) {
    let mut cfg = SinkConfig::shared(
        Code::st(role.src()),
        Ident::new(build),
        dir,
        DIAG_AUX,
        AUX_CAP,
    );
    if role == Role::Daemon {
        cfg.max_bytes = DAEMON_MAX_BYTES;
        cfg.generations = DAEMON_GENERATIONS;
        cfg.rotate_shared = Some(RotateShared {
            file: DIAG_AUX.to_owned(),
            max_bytes: AUX_ROTATE,
            generations: 1,
        });
    }
    match wasit_diag::install(cfg) {
        Ok(()) => {
            if role != Role::Daemon {
                wasit_diag::announce_process();
            }
        }
        Err(e) => eprintln!("wasl: no diagnostics: {e}"),
    }
    wasit_diag::install_panic_hook(developer());
}

/// A daemon that holds its lock: from the next record on, its records go to `daemon.ndjson`.
pub(crate) fn promote_to_daemon() {
    if let Err(e) = wasit_diag::promote(DIAG_DAEMON) {
        eprintln!("wasl: diagnostics stay in the shared file: {e}");
    }
}

/// Records `process.start` (a daemon after [`promote_to_daemon`], or when it lost the race).
pub(crate) fn announce() {
    wasit_diag::announce_process();
}

/// Waits (bounded) until this process's records are written: the last thing a process does.
pub(crate) fn finish() {
    // A timeout or a writer that cannot write changes nothing for a process that is ending.
    let _written = wasit_diag::shutdown();
}

/// `tracing` is counted into the sink; its text goes to stderr only with [`DEV_ENV`] set.
pub(crate) fn init_tracing() {
    let text = developer().then(|| {
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(std::io::stderr)
            .with_filter(
                tracing_subscriber::EnvFilter::try_from_env(DEV_ENV)
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
            )
    });
    let dev = text.is_some();
    // Only fails when a subscriber is already set.
    let installed = tracing_subscriber::registry()
        .with(wasit_diag::tracing_layer())
        .with(text)
        .try_init()
        .is_ok();
    if dev && installed {
        dev_line(format_args!(
            "{DEV_ENV} is set: developer log text goes to stderr"
        ));
    }
}

/// One line of developer text on stderr, only with [`DEV_ENV`] set: plain text, never in a
/// diagnostics file. Wasl's own code says what happens with a `WaslEvent`, not `tracing` (see
/// the `wasl` package's `tests/diag_sites.rs`); this is the readable companion a developer
/// watching a daemon or bridge gets for the lifecycle steps. Its words may name paths of the
/// daemon's own files, never stored or peer content.
pub(crate) fn dev_line(text: std::fmt::Arguments<'_>) {
    if developer() {
        use std::io::Write;
        // Not `eprintln!`: it panics when stderr is closed (a detached daemon's log may be gone).
        let _ = writeln!(std::io::stderr().lock(), "wasl: {text}");
    }
}

/// Milliseconds since `since`.
pub(crate) fn ms(since: Instant) -> Ms {
    Ms::of(since.elapsed())
}

/// The `Display` of one of Wasl's or Wasit's own error types, as a record field. The one
/// `ErrorInfo::ours` call of this crate (pinned by the `wasl` package's `tests/diag_sites.rs`):
/// callers pass errors whose text names an operation and the OS's reason or a path of the
/// daemon's own files (the session runtime's directory scan, a bind, a mux registration),
/// never what a session, a peer or a CLI wrote; that goes through
/// `wasl_proto::diag::foreign`.
pub(crate) fn ours(code: &'static str, e: &impl std::fmt::Display) -> ErrorInfo {
    ErrorInfo::ours(Code::st(code), e)
}

/// `--panic-test <marker>`: the marker, set once by `run` (see the `panic-test` feature).
#[cfg(feature = "panic-test")]
static PANIC_MARKER: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Takes `--panic-test <marker>` out of `args` (any subcommand).
#[cfg(feature = "panic-test")]
pub(crate) fn take_panic_test(mut args: Vec<String>) -> Vec<String> {
    if let Some(i) = args.iter().position(|a| a == "--panic-test") {
        if i + 1 < args.len() {
            let marker = args.remove(i + 1);
            args.remove(i);
            let _ = PANIC_MARKER.set(marker);
        }
    }
    args
}

/// Panics with the `--panic-test` marker, if one was given (called once diagnostics are set up).
#[cfg(feature = "panic-test")]
pub(crate) fn panic_point() {
    if let Some(m) = PANIC_MARKER.get() {
        panic!("wasl panic test: {m}");
    }
}

#[cfg(not(feature = "panic-test"))]
pub(crate) fn panic_point() {}
