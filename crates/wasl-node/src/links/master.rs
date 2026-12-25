//! The watch on the shared ssh connections' directory: an ssh master that appears at a host's
//! master path (`<master dir>/l-<hex>`) is told to the links' actor, which dials that host's
//! waiting link at once. Driven by the file system's own events (inotify and its kin through
//! the `notify` crate), never by polling: the directory is machine-local, where those events
//! are reliable.

use std::path::Path;

use notify::event::{EventKind, ModifyKind};
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc;
use wasit_diag::ErrorInfo;
use wasl_proto::diag::{emit, foreign, WaslEvent};

use super::Msg;

/// A running watch; it stops when dropped.
pub(super) struct MasterWatch {
    _watcher: RecommendedWatcher,
}

impl MasterWatch {
    /// Creates `dir` (`0700`) and watches it (not its subdirectories). `None` when either
    /// fails (recorded): links then still ride a master they find at their next dial.
    pub fn start(dir: &Path, actor: mpsc::UnboundedSender<Msg>) -> Option<MasterWatch> {
        if let Err(e) = wasit_runtime::machine::ensure_private_dir(dir) {
            emit(WaslEvent::LinkMasterWatchFailed {
                error: ErrorInfo::io(&e),
            });
            return None;
        }
        let handler = move |res: notify::Result<notify::Event>| {
            let Ok(event) = res else { return };
            // ssh binds its master socket under a temporary name and then links (a create) or
            // renames (a name change) it to the final one.
            if !matches!(
                event.kind,
                EventKind::Create(_) | EventKind::Modify(ModifyKind::Name(_))
            ) {
                return;
            }
            for path in &event.paths {
                if let Some(hex) = master_hex_of(path) {
                    let _ = actor.send(Msg::MasterAppeared {
                        hex: hex.to_string(),
                    });
                }
            }
        };
        let watched = notify::recommended_watcher(handler)
            .and_then(|mut w| w.watch(dir, RecursiveMode::NonRecursive).map(|()| w));
        match watched {
            Ok(w) => Some(MasterWatch { _watcher: w }),
            Err(e) => {
                let error = match &e.kind {
                    notify::ErrorKind::Io(io) => ErrorInfo::io(io),
                    _ => foreign("notify", &e.to_string()),
                };
                emit(WaslEvent::LinkMasterWatchFailed { error });
                None
            }
        }
    }
}

/// The `<hex>` of a master path's file name `l-<hex>` (16 lowercase hex digits).
fn master_hex_of(path: &Path) -> Option<&str> {
    let hex = path.file_name()?.to_str()?.strip_prefix("l-")?;
    (hex.len() == 16 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))).then_some(hex)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::links::dial::master_path;

    #[test]
    fn only_master_names_are_taken() {
        let p = master_path(Path::new("/run/ssh"), "b");
        assert_eq!(master_hex_of(&p), Some("3e23e8160039594a"));
        assert_eq!(
            master_hex_of(Path::new("/run/ssh/l-3e23e8160039594a.tmp")),
            None
        );
        assert_eq!(
            master_hex_of(Path::new("/run/ssh/x-3e23e8160039594a")),
            None
        );
        assert_eq!(
            master_hex_of(Path::new("/run/ssh/l-3E23E8160039594A")),
            None
        );
    }

    #[tokio::test]
    async fn a_name_appearing_in_the_directory_is_told() {
        let dir = std::env::temp_dir().join(format!("wasl-master-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watch = MasterWatch::start(&dir, tx).expect("watch starts");
        std::fs::write(dir.join("unrelated"), b"").unwrap();
        std::fs::write(master_path(&dir, "b"), b"").unwrap();
        let got = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(Msg::MasterAppeared { hex }) = rx.recv().await {
                    return hex;
                }
            }
        })
        .await
        .expect("an event arrives");
        assert_eq!(got, "3e23e8160039594a");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
