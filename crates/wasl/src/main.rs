//! `wasl`: Wasl without Marsad — the `wasl-daemon` core with no parts (a Wasit session runtime
//! and a Wasl node behind one endpoint) and its helper entries in one binary. Commands, flags,
//! layout and lifecycle are `wasl_daemon`'s (see its crate docs); this binary adds nothing.
//!
//! Diagnostics (`wasit-diag`): typed, content-free events. The daemon's go to
//! `<data>/diag/daemon.ndjson` once it holds its lock; `bridge` and `stop` append theirs to the
//! machine's shared `<data>/diag/aux.ndjson`; `mcp` has no sink. Developer override:
//! `WASL_LOG=<filter>` prints plain `tracing` text on stderr.

use std::process::ExitCode;

fn main() -> ExitCode {
    wasl_daemon::run(wasl_daemon::DaemonBuild {
        name: "wasl",
        // An identifier without `/`: it is also the diagnostics' build field.
        build: concat!("wasl-", env!("CARGO_PKG_VERSION")).to_string(),
        target: env!("WASL_TARGET"),
        parts: Vec::new(),
        extra: |_, _| None,
    })
}
