//! Adopting what earlier builds left: the flat layout, and this machine under an earlier key.
//!
//! Ported from Marsad's `migrate.rs`. Builds before the per-machine layout kept everything
//! directly in the data root: `<root>/marsad.sock` (+ `.lock`), `<root>/sessions/<id>/` (with
//! each shim's `shim.lock` and `ctl.sock` inside), `<root>/wasl` and `<root>/store`. On a home
//! directory shared by several machines that layout belongs to whichever machine ran it. At
//! start, holding this machine's own lock, the daemon:
//!
//! 1. looks at the flat layout's daemon: its lock free ⇒ nobody runs it; held and its endpoint
//!    answers ⇒ an earlier build on THIS machine (sockets are per-kernel) — it is asked to exit;
//!    held but the endpoint refuses ⇒ another machine's daemon: the flat layout is left alone;
//! 2. claims each flat session by renaming its directory into `<data>/sessions/` (same
//!    filesystem: a live shim keeps writing through its open descriptors; the old path becomes
//!    a symlink to the new one while that shim runs, since it reopens its journal by path — on
//!    Windows a live session's directory cannot be renamed and is claimed once it has exited):
//!    finished sessions and sessions whose shim answers locally are claimed; a session whose
//!    shim lock is held but whose socket refuses (another machine's) is left; a session with no
//!    live shim and no exit record written in the last 10 minutes is left for a later start (it
//!    may belong to a machine whose locks this one cannot see);
//! 3. moves `wasl/` and `store/` when this machine does not have its own yet (`store/` is the
//!    Marsad hub's: knowing its name is migration, the hub part takes it from there), and
//!    removes the flat socket and lock files once nothing is left to protect;
//! 4. adopts the sessions this machine left under an earlier machine key
//!    (`wasit_runtime::rehome`).
//!
//! The flat layout is looked for under the legacy root when the default root is used (that is
//! where those builds ran), else under the root itself. Every step is a rename or a removal of
//! something this machine owns; nothing is copied, and a failure is recorded and leaves the
//! file where it was.

use std::path::Path;
use std::time::{Duration, SystemTime};

use serde_json::Value;
use wasit_control::{
    local_endpoint, lock_path_for, stop_daemon, Hello, InstanceLock, LockError, StopSpec, Stopped,
};
use wasit_diag::{Code, ErrorInfo};
use wasit_shim::{ShimClient, ShimState};
use wasl_proto::daemon::{CLIENT_FEATURE, SHUTDOWN};
use wasl_proto::diag::{count, emit, WaslEvent};

use crate::layout::{self, Layout};

/// A session without an exit record touched more recently than this is not claimed yet.
const RECENT: Duration = Duration::from_secs(600);
/// How long a flat session's shim may take to answer before it counts as another machine's
/// (its socket is reachable on a shared filesystem but nobody on this kernel serves it). The
/// same bounded liveness probe Marsad's `migrate::claimable` used: a shim of this machine
/// answers its control socket at once, and one that does not must not block the daemon's
/// start, which runs this before it serves. Its only effect is "leave the session for a later
/// start", never a loss.
const SHIM_ANSWER: Duration = Duration::from_secs(3);
/// The flat layout's daemon endpoint.
const FLAT_SOCKET: &str = "marsad.sock";

/// What happened (for the record and tests).
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Report {
    pub foreign_daemon: bool,
    pub stopped_daemon: bool,
    pub claimed: Vec<String>,
    pub left: Vec<String>,
    /// Sessions adopted from this machine's directory under an earlier key.
    pub rehomed: Vec<String>,
}

/// Adopts what earlier builds left (see the module docs); `build` names this daemon to the
/// earlier daemon it may ask to exit.
pub(crate) async fn run(layout: &Layout, build: &str) -> Report {
    let r = adopt_all(layout, build, &layout::node_hostname()).await;
    if r != Report::default() {
        emit(WaslEvent::DaemonMigrated {
            claimed: count(r.claimed.len()),
            left: count(r.left.len()),
            rehomed: count(r.rehomed.len()),
            stopped_daemon: r.stopped_daemon,
            foreign_daemon: r.foreign_daemon,
        });
    }
    r
}

async fn adopt_all(layout: &Layout, build: &str, hostname: &str) -> Report {
    let flat = layout.legacy.as_ref().map_or(&layout.root, |l| &l.root);
    let mut r = adopt_flat(flat, layout, build).await;
    let re = wasit_runtime::rehome::adopt_same_host(
        &layout.root,
        &layout.machine,
        hostname,
        &layout.sessions_run,
    )
    .await;
    r.rehomed = re.adopted.iter().map(|id| id.to_string()).collect();
    r
}

fn failed(step: &'static str, e: &std::io::Error) {
    emit(WaslEvent::DaemonMigrateFailed {
        step: Code::st(step),
        error: ErrorInfo::io(e),
    });
}

async fn adopt_flat(root: &Path, layout: &Layout, build: &str) -> Report {
    let mut report = Report::default();
    let flat_sessions = root.join("sessions");
    let flat_socket = root.join(FLAT_SOCKET);
    let flat_lock = lock_path_for(&flat_socket);
    if !flat_sessions.exists() && !flat_lock.exists() && !flat_socket.exists() {
        return report;
    }
    // 1. The flat layout's daemon.
    let lock = match take_lock(&flat_lock).await {
        Some(l) => Some(l),
        None => {
            if stop_flat_daemon(&flat_socket, &flat_lock, build).await {
                report.stopped_daemon = true;
                wait_lock(&flat_lock).await
            } else {
                None
            }
        }
    };
    if lock.is_none() && flat_lock.exists() {
        report.foreign_daemon = true;
        return report;
    }
    // 2. Sessions.
    let target = layout.data.join("sessions");
    if let Err(e) = tokio::fs::create_dir_all(&target).await {
        failed("sessions_dir", &e);
        return report;
    }
    if let Ok(mut rd) = tokio::fs::read_dir(&flat_sessions).await {
        while let Ok(Some(entry)) = rd.next_entry().await {
            let dir = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            let Ok(meta) = tokio::fs::symlink_metadata(&dir).await else {
                continue;
            };
            if meta.file_type().is_symlink() {
                // Left by an earlier claim of a live session; gone once its shim is.
                let stale = !matches!(wasit_shim::probe(&dir).await, Ok(ShimState::Running));
                if stale
                    && tokio::fs::read_link(&dir)
                        .await
                        .is_ok_and(|t| t.starts_with(&target))
                {
                    let _ = tokio::fs::remove_file(&dir).await;
                } else {
                    report.left.push(name);
                }
                continue;
            }
            if !meta.is_dir() {
                continue;
            }
            let Some(live) = claimable(&dir).await else {
                report.left.push(name);
                continue;
            };
            let to = target.join(&name);
            match tokio::fs::rename(&dir, &to).await {
                Ok(()) => {
                    // A live shim of the earlier build reopens its journal by path: keep that
                    // path working until it exits.
                    #[cfg(unix)]
                    if live {
                        if let Err(e) = tokio::fs::symlink(&to, &dir).await {
                            failed("session_link", &e);
                        }
                        link_runtime(layout, &name, &to).await;
                    }
                    #[cfg(not(unix))]
                    let _ = live;
                    report.claimed.push(name)
                }
                // Another machine claimed it first, or it cannot move: leave it.
                Err(e) => {
                    failed("session_claim", &e);
                    report.left.push(name);
                }
            }
        }
    }
    if report.left.is_empty() {
        // Empty now (a concurrent writer would make this fail, which is fine).
        let _ = tokio::fs::remove_dir(&flat_sessions).await;
    }
    // 3. Node journal and hub store, when this machine has none yet.
    for d in ["wasl", "store"] {
        let from = root.join(d);
        let to = layout.data.join(d);
        if from.is_dir() && !to.exists() {
            if let Err(e) = tokio::fs::rename(&from, &to).await {
                failed("move", &e);
            }
        }
    }
    let log = root.join("marsad-agent.log");
    if log.is_file() && !layout.log().exists() {
        let _ = tokio::fs::rename(&log, layout.log()).await;
    }
    // Stale flat endpoint files never block anything, but are removed by their owner.
    if lock.is_some() {
        let _ = tokio::fs::remove_file(&flat_socket).await;
        drop(lock);
        let _ = tokio::fs::remove_file(&flat_lock).await;
    }
    report
}

/// Asks the flat layout's daemon to exit and waits until its lock is free; `false` when
/// nobody on this machine answers there (another machine's, or none).
async fn stop_flat_daemon(socket: &Path, lock: &Path, build: &str) -> bool {
    let spec = StopSpec {
        endpoint: local_endpoint(socket),
        lock: lock.to_path_buf(),
        hello: Hello::new(build, "wasl-adopt", "cli").with_features([CLIENT_FEATURE]),
        method: SHUTDOWN,
        params: Value::Null,
    };
    matches!(stop_daemon(spec, |_| {}).await, Ok(Stopped::Stopped))
}

async fn take_lock(path: &Path) -> Option<InstanceLock> {
    if !path.exists() {
        return None;
    }
    match InstanceLock::try_acquire(path).await {
        Ok(l) => Some(l),
        Err(LockError::Held(_)) => None,
        Err(e) => {
            emit(WaslEvent::DaemonMigrateFailed {
                step: Code::st("flat_lock"),
                error: crate::diag::ours("flat_lock", &e),
            });
            None
        }
    }
}

/// The flat lock once it is free and taken, waiting as long as the stopped daemon takes to
/// exit (`InstanceLock::wait_free`). `None` when it cannot be taken at all.
async fn wait_lock(path: &Path) -> Option<InstanceLock> {
    loop {
        if let Err(e) = InstanceLock::wait_free(path).await {
            failed("flat_lock", &e);
            return None;
        }
        match InstanceLock::try_acquire(path).await {
            Ok(l) => return Some(l),
            // Another process took it between the two requests: wait for that one to go too.
            Err(LockError::Held(_)) => continue,
            Err(e) => {
                emit(WaslEvent::DaemonMigrateFailed {
                    step: Code::st("flat_lock"),
                    error: crate::diag::ours("flat_lock", &e),
                });
                return None;
            }
        }
    }
}

/// Whether a flat session directory belongs to this machine (see the module docs):
/// `Some(live)` when it does.
async fn claimable(dir: &Path) -> Option<bool> {
    match wasit_shim::probe(dir).await {
        Ok(ShimState::Exited(_)) => Some(false),
        Ok(ShimState::Running) => matches!(
            tokio::time::timeout(SHIM_ANSWER, ShimClient::connect(dir)).await,
            Ok(Ok(_))
        )
        .then_some(true),
        Ok(ShimState::Dead) => {
            let journal = dir.join(wasit_shim::JOURNAL_FILE);
            let recent = tokio::fs::metadata(&journal)
                .await
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| SystemTime::now().duration_since(t).ok())
                .is_some_and(|age| age < RECENT);
            (!recent).then_some(false)
        }
        Err(_) => None,
    }
}

/// A live shim of an earlier build keeps its lock and socket in its (moved) data directory:
/// point this machine's runtime directory for the session at them, so the runtime finds it
/// where it looks for every session.
#[cfg(unix)]
async fn link_runtime(layout: &Layout, name: &str, data: &Path) {
    let run = layout.sessions_run.join("sessions").join(name);
    if let Err(e) = tokio::fs::create_dir_all(&run).await {
        failed("runtime_dir", &e);
        return;
    }
    for f in [wasit_shim::LOCK_FILE, "ctl.sock"] {
        if let Err(e) = tokio::fs::symlink(data.join(f), run.join(f)).await {
            failed("runtime_link", &e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sibling directory recorded with this host name is this machine's under an earlier key:
    /// its session moves here and its generation is ended.
    #[tokio::test]
    async fn sessions_of_an_earlier_key_on_this_host_are_adopted() {
        let t = std::env::temp_dir().join(format!("wasl-rehome-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&t);
        let root = t.join("home");
        let run = t.join("run");
        let layout = Layout::resolve_with_machine(&root, Some(run), "newkey".into()).unwrap();
        let old = root.join("machines/oldkey");
        let id = "abcdefgh2345";
        std::fs::create_dir_all(old.join("sessions").join(id)).unwrap();
        std::fs::write(
            old.join("node.json"),
            r#"{"key":"oldkey","hostname":"node-a","last_seen_ms":1}"#,
        )
        .unwrap();
        std::fs::write(
            old.join("sessions").join(id).join(wasit_shim::JOURNAL_FILE),
            "{\"seq\":1,\"t\":1,\"kind\":\"spawned\",\"data\":{}}\n",
        )
        .unwrap();
        let r = adopt_all(&layout, "test", "node-a").await;
        assert_eq!(r.rehomed, vec![id.to_string()]);
        let journal = std::fs::read_to_string(
            layout
                .data
                .join("sessions")
                .join(id)
                .join(wasit_shim::JOURNAL_FILE),
        )
        .unwrap();
        assert!(journal.contains("machine changed"), "{journal}");
        // Another host's name: nothing moves.
        let other = adopt_all(&layout, "test", "node-b").await;
        assert!(other.rehomed.is_empty());
        let _ = std::fs::remove_dir_all(&t);
    }

    /// A dead flat session (no live shim, journal untouched for longer than [`RECENT`]) is
    /// claimed into this machine's data, and the emptied flat directory is removed; a recent
    /// one would be left.
    #[tokio::test]
    async fn a_dead_flat_session_is_claimed() {
        let t = std::env::temp_dir().join(format!("wasl-flat-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&t);
        let root = t.join("home");
        let layout = Layout::resolve_with_machine(&root, Some(t.join("run")), "k".into()).unwrap();
        let id = "flatsession1";
        let dir = root.join("sessions").join(id);
        std::fs::create_dir_all(&dir).unwrap();
        let journal = dir.join(wasit_shim::JOURNAL_FILE);
        std::fs::write(
            &journal,
            "{\"seq\":1,\"t\":1,\"kind\":\"spawned\",\"data\":{}}\n",
        )
        .unwrap();
        std::fs::File::options()
            .write(true)
            .open(&journal)
            .unwrap()
            .set_modified(SystemTime::now() - RECENT * 2)
            .unwrap();
        let r = adopt_all(&layout, "test", "node-x").await;
        assert_eq!(r.claimed, vec![id.to_string()], "{r:?}");
        assert!(layout.data.join("sessions").join(id).is_dir());
        assert!(!root.join("sessions").exists());
        let _ = std::fs::remove_dir_all(&t);
    }
}
