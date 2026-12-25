//! Where a Wasl daemon keeps its files on a machine.
//!
//! The data root (`~/.wasl`; Windows `%LOCALAPPDATA%\Wasl`) may be a home directory several
//! machines share (NFS and similar), so durable data is per machine and sockets are in a
//! machine-local runtime directory:
//!
//! ```text
//! <root>/machines/<key>/                   durable data of ONE machine (`Layout::data`):
//!     sessions/<id>/…                      session journals, blobs, attachments
//!     wasl/                                Wasl node journal and audit trail
//!     parts/<part>/                        a part's own data (`Layout::part_dir`)
//!     diag/                                diagnostics (private: 0700 / 0600):
//!         daemon.ndjson[.1-.3]                 the daemon's records, once it holds its lock
//!         aux.ndjson[.1]                       short-lived processes' records
//!     daemon.log                           the daemon's stderr: raw crash output only
//! <run>/                                   machine-local runtime dir (0700, owner-checked):
//!     daemon.sock, daemon.sock.lock        daemon endpoint + single-instance lock
//!     peer.sock                            direct peer links (block 3)
//!     sessions/<id>/{ctl.sock, shim.lock}  each shim's endpoint + liveness lock
//!     ssh/                                 shared ssh connections
//! ```
//!
//! `<run>` is `<runtime base>/<8 hex of the root path>` (so two roots on one machine — tests —
//! never share sockets). Overrides: [`MACHINE_KEY_ENV`], [`NODE_HOSTNAME_ENV`],
//! [`RUNTIME_DIR_ENV`]. There is deliberately no fallback to the `MARSAD_*` names: Wasl does
//! not depend on Marsad.
//!
//! **Legacy.** Builds before this layout were Marsad's daemon under `~/.marsad`. When the
//! default root is used, [`Layout::legacy`] names that install so the daemon can serve its
//! alias socket and (S9) move its data; a root given explicitly has no legacy, nor does a
//! machine without a legacy install. Knowing that path is migration, not a dependency on Marsad.

use std::io;
use std::path::{Path, PathBuf};

use wasit_runtime::machine;

/// The daemon's diagnostics file in [`Layout::diag`] (rotated to `.1` … `.3`).
pub const DIAG_DAEMON: &str = "daemon.ndjson";
/// The file short-lived processes of a machine append their diagnostics to, in
/// [`Layout::diag`] (rotated to `.1`).
pub const DIAG_AUX: &str = "aux.ndjson";
/// The daemon's stderr file is cut to nothing, when a starter opens it, if it is larger.
pub const LOG_MAX_BYTES: u64 = 1 << 20;

/// Environment override of the machine key.
pub const MACHINE_KEY_ENV: &str = "WASL_MACHINE_KEY";
/// Environment override of this node's host name (the one its `node.json` records and
/// same-host rehoming matches on).
pub const NODE_HOSTNAME_ENV: &str = "WASL_NODE_HOSTNAME";
/// Environment override of the runtime base directory.
pub const RUNTIME_DIR_ENV: &str = "WASL_RUNTIME_DIR";

/// The runtime base's application name (`<base>/wasl/<tag>`).
const APP: &str = "wasl";
/// The application name the legacy (Marsad) daemon used for its runtime base.
const LEGACY_APP: &str = "marsad";
/// The legacy daemon's endpoint file name in its runtime directory.
const LEGACY_SOCKET: &str = "marsad.sock";

/// The install of the builds before this layout (see the module docs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Legacy {
    /// `~/.marsad` (Windows `%LOCALAPPDATA%\Marsad`).
    pub root: PathBuf,
    /// `<legacy root>/machines/<key>`.
    pub data: PathBuf,
    /// The legacy daemon's runtime directory.
    pub run: PathBuf,
    /// The legacy daemon's endpoint (`<legacy run>/marsad.sock`): the alias a new daemon
    /// serves so that old clients still find it.
    pub socket: PathBuf,
}

/// Resolved layout of one data root on this machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// The (possibly shared) data root.
    pub root: PathBuf,
    /// This machine's key.
    pub machine: String,
    /// `<root>/machines/<key>`.
    pub data: PathBuf,
    /// Machine-local runtime directory.
    pub run: PathBuf,
    /// The runtime directory the session runtime keeps shim sockets and locks under. It is
    /// [`Layout::run`]; it is a field of its own because a daemon that stays on the legacy data
    /// for a run (S9) must find live legacy shims under the legacy runtime directory.
    pub sessions_run: PathBuf,
    /// The legacy install, only when the default root is used and one is there.
    pub legacy: Option<Legacy>,
    /// `--socket`: an endpoint other than [`Layout::socket`]'s default (tests, a second
    /// daemon by hand). `None` for every normal daemon.
    pub socket_override: Option<PathBuf>,
}

/// The default data root: `~/.wasl` (Windows `%LOCALAPPDATA%\Wasl`). Without a home directory
/// it is `.wasl` relative to the working directory, which [`Layout::resolve`] then uses as
/// given (the daemon must run somewhere; an explicit `--root` is the remedy).
pub fn default_root() -> PathBuf {
    app_root("Wasl", ".wasl").unwrap_or_else(|| PathBuf::from(".wasl"))
}

/// The legacy (Marsad) data root, when there is a home directory.
fn legacy_root() -> Option<PathBuf> {
    app_root("Marsad", ".marsad")
}

fn app_root(windows: &str, unix: &str) -> Option<PathBuf> {
    if cfg!(windows) {
        std::env::var_os("LOCALAPPDATA")
            .filter(|v| !v.is_empty())
            .map(|d| PathBuf::from(d).join(windows))
    } else {
        std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(|h| PathBuf::from(h).join(unix))
    }
}

/// This node's key under the data root `root`: the [`MACHINE_KEY_ENV`] override, else derived
/// from the machine id and [`node_hostname`] (`wasit_runtime::machine::resolve_key`).
///
/// `legacy` is the legacy root, when there is one: while `root` has no `machines` directory yet
/// the key is resolved against the legacy root's, so an install that moves (S9) keeps the key
/// its sessions and node records were written under.
pub fn machine_key(root: &Path, legacy: Option<&Path>) -> io::Result<String> {
    let key_env = std::env::var(MACHINE_KEY_ENV).ok();
    let explicit = machine::check_explicit_key(key_env.as_deref())?;
    let own = root.join("machines");
    let machines = match legacy {
        Some(l) if !own.exists() => l.join("machines"),
        _ => own,
    };
    Ok(machine::resolve_key(&machines, explicit, &node_hostname()))
}

/// This node's host name: the [`NODE_HOSTNAME_ENV`] override, else the kernel's.
pub fn node_hostname() -> String {
    match std::env::var(NODE_HOSTNAME_ENV)
        .ok()
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty())
    {
        Some(h) => h.to_string(),
        None => machine::kernel_host_name(),
    }
}

impl Layout {
    /// Resolve (and create the runtime directory of) the layout for `root`. `run` overrides the
    /// runtime directory itself.
    pub fn resolve(root: impl Into<PathBuf>, run: Option<PathBuf>) -> io::Result<Layout> {
        let root = root.into();
        let legacy = legacy_root_for(&root);
        let machine = machine_key(&root, legacy.as_deref())?;
        Self::resolve_with_machine(root, run, machine)
    }

    /// [`Layout::resolve`] for a machine key already known (see [`machine_key`]): asking the
    /// machine for its key runs processes on some platforms.
    pub fn resolve_with_machine(
        root: impl Into<PathBuf>,
        run: Option<PathBuf>,
        machine: String,
    ) -> io::Result<Layout> {
        let root = root.into();
        // The runtime base override names this machine's runtime base: the legacy daemon's
        // directory is found under it too (two machines of a shared home that share one real
        // machine, as in tests, keep apart only by it).
        let base_env = std::env::var_os(RUNTIME_DIR_ENV)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let run = match run {
            Some(r) => {
                tighten_explicit_run_dir(&r)?;
                machine::ensure_private_dir(&r)?;
                r
            }
            None => runtime_dir_for(APP, base_env.as_deref(), &root)?,
        };
        let legacy = match legacy_root_for(&root) {
            Some(l) => {
                let legacy_run = runtime_dir_for(LEGACY_APP, base_env.as_deref(), &l)?;
                Some(Legacy {
                    data: l.join("machines").join(&machine),
                    socket: legacy_run.join(LEGACY_SOCKET),
                    run: legacy_run,
                    root: l,
                })
            }
            None => None,
        };
        Ok(Layout {
            data: root.join("machines").join(&machine),
            root,
            machine,
            sessions_run: run.clone(),
            run,
            legacy,
            socket_override: None,
        })
    }

    /// This layout with its endpoint at `socket` (see [`Layout::socket_override`]).
    pub fn with_socket(mut self, socket: Option<PathBuf>) -> Layout {
        self.socket_override = socket;
        self
    }

    /// The daemon endpoint path (on Windows the path its named pipe derives from):
    /// `<run>/daemon.sock` unless overridden.
    pub fn socket(&self) -> PathBuf {
        self.socket_override
            .clone()
            .unwrap_or_else(|| self.run.join("daemon.sock"))
    }

    /// This host's standalone configuration, `<root>/wasl.toml` (see `config`).
    pub fn config_file(&self) -> PathBuf {
        crate::config::path_in(&self.root)
    }

    /// The endpoint of direct peer links (block 3).
    pub fn peer_socket(&self) -> PathBuf {
        self.run.join("peer.sock")
    }

    /// The control sockets (and logs) of shared ssh connections.
    pub fn ssh_dir(&self) -> PathBuf {
        self.run.join("ssh")
    }

    /// The diagnostics directory (`0700`; its files `0600` on Unix; created by the sink).
    pub fn diag(&self) -> PathBuf {
        self.data.join("diag")
    }

    /// The daemon's stderr file: raw crash output (and developer text), never diagnostics
    /// records. Opened by whoever starts a daemon (`wasit_control::open_log`).
    pub fn log(&self) -> PathBuf {
        self.data.join("daemon.log")
    }

    /// A part's own data directory.
    pub fn part_dir(&self, part: &str) -> PathBuf {
        self.data.join("parts").join(part)
    }
}

/// The legacy root, when `root` is the default one (compared as absolute paths) and a legacy
/// install is there (its `machines` directory: the legacy daemon kept its data in it). Without
/// one nothing is made for it (no runtime directory, no alias).
fn legacy_root_for(root: &Path) -> Option<PathBuf> {
    let abs = |p: &Path| std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
    (abs(root) == abs(&default_root()))
        .then(legacy_root)
        .flatten()
        .filter(|l| l.join("machines").is_dir())
}

/// A runtime directory named with `--run-dir` that the user made with the usual umask
/// (readable by others, `0755`) is made owner-only, so `ensure_private_dir` accepts it: the
/// user chose it for this daemon's sockets. Only when nobody else could have written into it
/// (no group or other *write* bit) and it is ours: otherwise something may already have been
/// planted there, and `ensure_private_dir` refuses it as before. A missing directory is left
/// for `ensure_private_dir` to create owner-only.
fn tighten_explicit_run_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let m = match std::fs::symlink_metadata(dir) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let ours = m.is_dir() && m.uid() == wasit_process::effective_uid();
        if ours && m.mode() & 0o077 != 0 && m.mode() & 0o022 == 0 {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// `<runtime base of app>/<8 hex of root>`, created private.
fn runtime_dir_for(app: &str, base: Option<&Path>, root: &Path) -> io::Result<PathBuf> {
    let r = machine::runtime_dir(app, base)?.join(root_tag(root));
    machine::ensure_private_dir(&r)?;
    Ok(r)
}

/// 8 hex characters naming a data root inside the runtime base.
fn root_tag(root: &Path) -> String {
    let abs = std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf());
    machine::key_from_raw(&format!("root:{}", abs.display()))[..8].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_is_per_machine_and_per_root() {
        let t = std::env::temp_dir().join(format!("wasl-layout-{}", std::process::id()));
        let a =
            Layout::resolve_with_machine(t.join("a"), Some(t.join("run-a")), "m1".into()).unwrap();
        assert_eq!(a.data, t.join("a").join("machines").join("m1"));
        assert_eq!(a.socket(), t.join("run-a").join("daemon.sock"));
        assert_eq!(a.peer_socket(), t.join("run-a").join("peer.sock"));
        assert_eq!(a.log(), a.data.join("daemon.log"));
        assert_eq!(a.part_dir("x"), a.data.join("parts").join("x"));
        assert_eq!(a.sessions_run, a.run);
        assert!(a.legacy.is_none(), "an explicit root has no legacy");
        let moved = a.clone().with_socket(Some(t.join("s.sock")));
        assert_eq!(moved.socket(), t.join("s.sock"));
        assert_ne!(root_tag(&t.join("a")), root_tag(&t.join("b")));
        let _ = std::fs::remove_dir_all(&t);
    }
}
