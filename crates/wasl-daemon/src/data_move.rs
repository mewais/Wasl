//! Moving the legacy machine directory into this layout (S9, serve step 3).
//!
//! A machine that ran the builds before this layout has its data in
//! `<legacy root>/machines/<key>` and none in `<root>/machines/<key>` yet. Holding both its own
//! lock and the legacy one (steps 1–2), the daemon renames that directory into place once no
//! session shim of the legacy runtime directory is alive: a live shim writes its journal by path
//! and keeps its lock and endpoint under the legacy runtime directory, so while one runs this
//! daemon serves the legacy data and runtime directories for the whole run, and the move is
//! tried again at the next start. A failed rename (another filesystem, a file held open on
//! Windows) is recorded and also leaves the daemon on the legacy data for this run. Only this
//! machine's directory is ever touched.

use std::path::{Path, PathBuf};

use wasit_runtime::wire::SessionId;
use wasit_shim::ShimState;
use wasl_proto::diag::{emit, WaslEvent};

use crate::layout::{Layout, Legacy};

/// Where this run's data is, once [`settle`] has decided.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// Nothing to move: the layout's own data (or no legacy install).
    Own,
    /// The legacy directory was renamed into the layout's data directory.
    Moved,
    /// A legacy session's shim still runs: this run stays on the legacy directories.
    LiveShims,
    /// The rename failed: this run stays on the legacy directories. Recorded by [`record`],
    /// once the diagnostics sink is installed (it lives in the data directory decided here).
    Failed(std::io::Error),
}

/// Whether a move is to be decided: legacy data of this machine and no data of its own yet.
/// The daemon must not create its own data directory (nor its diagnostics in it) before
/// [`settle`] when this holds, else the move would never happen.
pub(crate) fn pending(layout: &Layout) -> bool {
    pending_legacy(layout).is_some()
}

fn pending_legacy(layout: &Layout) -> Option<&Legacy> {
    if layout.socket_override.is_some() {
        // A daemon on a hand-picked endpoint is not this machine's daemon.
        return None;
    }
    layout
        .legacy
        .as_ref()
        .filter(|l| l.data.is_dir() && !layout.data.exists())
}

/// Decides and performs the move (see the module docs). On a stay the layout is pointed at the
/// legacy root, data and runtime directories for this run. Must run holding both locks.
pub(crate) async fn settle(layout: &mut Layout) -> Outcome {
    let Some(legacy) = pending_legacy(layout).cloned() else {
        return Outcome::Own;
    };
    if any_live_shim(&legacy).await {
        stay_legacy(layout, legacy);
        return Outcome::LiveShims;
    }
    match rename_into(&legacy.data, &layout.data).await {
        Ok(()) => Outcome::Moved,
        Err(e) => {
            stay_legacy(layout, legacy);
            Outcome::Failed(e)
        }
    }
}

/// Records what [`settle`] decided, when it is worth a record.
pub(crate) fn record(outcome: &Outcome) {
    if let Outcome::Failed(e) = outcome {
        emit(WaslEvent::DaemonMigrateFailed {
            step: wasit_diag::Code::st("data_move"),
            error: wasit_diag::ErrorInfo::io(e),
        });
    }
}

fn stay_legacy(layout: &mut Layout, legacy: Legacy) {
    layout.root = legacy.root;
    layout.data = legacy.data;
    layout.sessions_run = legacy.run;
}

async fn rename_into(from: &Path, to: &Path) -> std::io::Result<()> {
    if let Some(parent) = to.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    tokio::fs::rename(from, to).await
}

/// Whether any session of the legacy data directory has a running shim (entries that are not
/// session directories are skipped). The lock is looked for
/// in the legacy runtime directory and, for shims of the flat layout's builds, in the session
/// directory itself. A probe that cannot tell counts as live: staying costs one more run on the
/// legacy directories, moving under a live shim would cut it off its journal.
async fn any_live_shim(legacy: &Legacy) -> bool {
    let sessions = legacy.data.join("sessions");
    let mut rd = match tokio::fs::read_dir(&sessions).await {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return false,
        Err(_) => return true,
    };
    loop {
        let entry = match rd.next_entry().await {
            Ok(Some(e)) => e,
            Ok(None) => return false,
            Err(_) => return true,
        };
        // Only session directories have shims: the runtime keeps files of its own there too
        // (the deleted sessions' ids, `.deleted`), which a probe cannot read as a session.
        let is_session = entry
            .file_name()
            .to_str()
            .and_then(SessionId::parse)
            .is_some()
            && entry.file_type().await.is_ok_and(|t| t.is_dir());
        if !is_session {
            continue;
        }
        let dir = entry.path();
        let run: PathBuf = legacy.run.join("sessions").join(entry.file_name());
        for state in [
            wasit_shim::probe_at(&dir, &run).await,
            wasit_shim::probe(&dir).await,
        ] {
            if !matches!(state, Ok(ShimState::Exited(_) | ShimState::Dead)) {
                return true;
            }
        }
    }
}
