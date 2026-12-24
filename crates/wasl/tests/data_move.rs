//! Legacy data move (S9): the default root (`~/.wasl`) adopts an earlier install under
//! `~/.marsad`, renaming its machine directory once no live shim remains and refusing old
//! clients at the alias socket.
#![cfg(target_os = "linux")]

mod common;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use common::{hello, MACHINE_KEY};
use tokio::io::AsyncBufReadExt;
use wasit_control::{local_endpoint, ClientOptions, ControlClient, Hello as CHello, RequestOpts};
use wasit_runtime::wire::{CreateSession, SessionSnapshot};
use wasl_proto::daemon::{DaemonInfo, INFO};

const HELLO_BUILD: &str = "test";
const HOST: &str = "legacy-host";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_dir_is_renamed_on_first_start_without_live_shims() {
    let home = TempHome::new();
    let paths = Paths::new(&home, MACHINE_KEY);

    // Legacy data with a session, node journal and store contents; another machine untouched.
    std::fs::create_dir_all(paths.legacy_sessions().join("s1")).unwrap();
    write(paths.legacy_wasl().join("journal"), "node");
    write(paths.legacy_store().join("file"), "store");
    let other = paths.legacy_root.join("machines").join("other");
    std::fs::create_dir_all(&other).unwrap();
    write(other.join("keep"), "other");

    let mut daemon = start_daemon(&home, &paths, None).await;
    daemon.wait_ready().await;

    // The machine directory moves to the default root; content is preserved; the other machine
    // remains under the legacy root.
    assert!(paths.data_dir().is_dir(), "new data dir missing");
    assert!(
        !paths.legacy_machine().exists(),
        "legacy machine dir still present"
    );
    assert_eq!(read(paths.data_dir().join("wasl").join("journal")), "node");
    assert_eq!(read(paths.data_dir().join("store").join("file")), "store");
    assert!(other.join("keep").is_file(), "other machine altered");

    daemon.kill().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_data_kept_with_live_shim_then_moved_after_exit() {
    let home = TempHome::new();
    let paths = Paths::new(&home, MACHINE_KEY);

    // Start on the legacy root to create a live session shim.
    let mut legacy = start_daemon(&home, &paths, Some(paths.legacy_root.clone())).await;
    legacy.wait_ready().await;

    // Legacy shim listens at the legacy run dir's daemon.sock (serve on legacy root).
    let session = start_session(&paths.legacy_run_dir().join("daemon.sock"), &paths).await;
    legacy.kill().await; // leave the shim running in the legacy runtime dir

    // A fresh daemon uses the legacy data while the shim lives.
    let mut fresh = start_daemon(&home, &paths, None).await;
    fresh.wait_ready().await;
    let info = daemon_info(&paths.socket(), "client-live").await;
    assert_eq!(PathBuf::from(&info.data_dir), paths.legacy_machine());

    // The session is listed and still runs.
    let snap = snapshot_until_idle(&paths.socket(), &session, "client-live").await;
    assert_eq!(snap.phase.name(), "idle");

    // End the shim, restart: the move happens now and the legacy directory disappears.
    delete_session(&paths.socket(), &session, "client-live").await;
    fresh.kill().await;

    let mut moved = start_daemon(&home, &paths, None).await;
    moved.wait_ready().await;
    assert!(paths.data_dir().is_dir());
    assert!(
        !paths.legacy_machine().exists(),
        "legacy dir still present after restart"
    );
    moved.kill().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_alias_refuses_old_clients() {
    let home = TempHome::new();
    let paths = Paths::new(&home, MACHINE_KEY);
    std::fs::create_dir_all(paths.legacy_machine()).unwrap();

    let mut daemon = start_daemon(&home, &paths, None).await;
    daemon.wait_ready().await;

    // Dial the legacy socket with no client feature: refused with UPDATE_REQUIRED.
    let opts = ClientOptions::new(CHello::new("old", "old", "old"));
    let err = ControlClient::connect_endpoint(&local_endpoint(&paths.legacy_socket()), opts)
        .await
        .expect_err("legacy alias accepted old client");
    match err {
        wasit_control::ConnectError::Refused(r) | wasit_control::ConnectError::Rejected(r) => {
            assert_eq!(
                r.code,
                wasit_control::UPDATE_REQUIRED,
                "wrong refusal code: {r:?}"
            );
        }
        other => panic!("expected refusal, got {other:?}"),
    }

    daemon.kill().await;
}

// ── helpers ─────────────────────────────────────────────────────────────────────────────

struct TempHome(PathBuf);

impl TempHome {
    fn new() -> Self {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "wasl-data-move-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        TempHome(path)
    }
}

impl std::ops::Deref for TempHome {
    type Target = PathBuf;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for TempHome {
    fn drop(&mut self) {
        // End daemons and shims under this tree before cleanup.
        wasit_fake_cli::harness::stop_all_under_as(
            &self.0,
            hello(HELLO_BUILD, "cleanup", "cleanup"),
        );
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Paths {
    #[allow(dead_code)]
    home: PathBuf,
    machine: String,
    runtime_base: PathBuf,
    legacy_root: PathBuf,
    root: PathBuf,
}

impl Paths {
    fn new(home: &Path, machine: &str) -> Self {
        let runtime_base = home.join("run");
        std::fs::create_dir_all(&runtime_base).unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&runtime_base, std::fs::Permissions::from_mode(0o700)).unwrap();
        Paths {
            home: home.to_path_buf(),
            machine: machine.to_string(),
            runtime_base,
            legacy_root: home.join(".marsad"),
            root: home.join(".wasl"),
        }
    }

    fn data_dir(&self) -> PathBuf {
        self.root.join("machines").join(&self.machine)
    }

    fn legacy_machine(&self) -> PathBuf {
        self.legacy_root.join("machines").join(&self.machine)
    }

    fn legacy_sessions(&self) -> PathBuf {
        self.legacy_machine().join("sessions")
    }

    fn legacy_wasl(&self) -> PathBuf {
        self.legacy_machine().join("wasl")
    }

    fn legacy_store(&self) -> PathBuf {
        self.legacy_machine().join("store")
    }

    fn socket(&self) -> PathBuf {
        self.run_dir("wasl").join("daemon.sock")
    }

    fn legacy_run_dir(&self) -> PathBuf {
        self.run_dir_for("marsad", &self.legacy_root)
    }

    fn legacy_socket(&self) -> PathBuf {
        self.legacy_run_dir().join("marsad.sock")
    }

    fn run_dir(&self, app: &str) -> PathBuf {
        self.run_dir_for(app, &self.root)
    }

    fn run_dir_for(&self, app: &str, root: &Path) -> PathBuf {
        let base = wasit_runtime::machine::runtime_dir(app, Some(&self.runtime_base)).unwrap();
        base.join(root_tag(root))
    }
}

fn root_tag(root: &Path) -> String {
    let abs = std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf());
    wasit_runtime::machine::key_from_raw(&format!("root:{}", abs.display()))[..8].to_string()
}

struct DaemonProcess {
    child: tokio::process::Child,
}

impl DaemonProcess {
    async fn wait_ready(&mut self) {
        let mut line = String::new();
        tokio::time::timeout(
            common::BOUND,
            tokio::io::BufReader::new(self.child.stdout.take().unwrap()).read_line(&mut line),
        )
        .await
        .expect("daemon start timed out")
        .expect("read readiness line");
        assert!(
            line.contains("ready"),
            "daemon did not report ready: {line}"
        );
    }

    async fn kill(&mut self) {
        if self.child.id().is_some() {
            let _ = self.child.kill().await;
            let _ = self.child.wait().await;
        }
    }
}

async fn start_daemon(home: &Path, paths: &Paths, root_override: Option<PathBuf>) -> DaemonProcess {
    std::fs::create_dir_all(&paths.runtime_base).unwrap();
    let mut cmd = tokio::process::Command::new(common::wasl_bin());
    cmd.arg("serve");

    if let Some(root) = root_override {
        let run = paths.run_dir_for("marsad", &root);
        cmd.args(["--root", root.to_string_lossy().as_ref()]);
        cmd.args(["--run-dir", run.to_string_lossy().as_ref()]);
    }

    // Driver setup (fake CLI) + host id.
    let fake = common::fake();
    cmd.args([
        "--host-id",
        HOST,
        "--driver-bin",
        &format!("claude={}", fake.display()),
        "--driver-env",
        "claude=WASIT_FAKE_PERSONA=claude",
        "--handshake-timeout-ms",
        "20000",
        "--stop-grace-ms",
        "500",
    ]);

    cmd.env("HOME", home)
        .env("WASL_RUNTIME_DIR", &paths.runtime_base)
        .env("WASL_MACHINE_KEY", &paths.machine)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    let child = cmd.spawn().expect("spawn wasl serve");
    DaemonProcess { child }
}

async fn daemon_info(socket: &Path, host: &str) -> DaemonInfo {
    let opts = ClientOptions::new(hello(HELLO_BUILD, host, "cli"));
    let client = ControlClient::connect_endpoint(&local_endpoint(socket), opts)
        .await
        .expect("connect daemon");
    client
        .request_with(INFO, serde_json::Value::Null, RequestOpts::unbounded())
        .await
        .expect("daemon.info")
}

async fn snapshot(
    socket: &Path,
    id: &wasit_runtime::wire::SessionId,
    host: &str,
) -> SessionSnapshot {
    let client = runtime(socket, host);
    tokio::time::timeout(Duration::from_secs(10), client.snapshot(id))
        .await
        .expect("snapshot timed out")
        .unwrap()
}

async fn snapshot_until_idle(
    socket: &Path,
    id: &wasit_runtime::wire::SessionId,
    host: &str,
) -> SessionSnapshot {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let snap = snapshot(socket, id, host).await;
        if snap.phase.name() == "idle" {
            return snap;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("session did not reach idle: phase={}", snap.phase.name());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn delete_session(socket: &Path, id: &wasit_runtime::wire::SessionId, host: &str) {
    let client = runtime(socket, host);
    tokio::time::timeout(Duration::from_secs(10), client.delete(id))
        .await
        .expect("session delete timed out")
        .unwrap();
}

async fn start_session(socket: &Path, paths: &Paths) -> wasit_runtime::wire::SessionId {
    let client = runtime(socket, "legacy");
    let mut req = CreateSession::new("claude");
    req.cwd = Some(paths.legacy_machine().to_string_lossy().into_owned());
    let scenario_path = paths.legacy_machine().join("scenario.json");
    std::fs::create_dir_all(scenario_path.parent().unwrap()).unwrap();
    wasit_fake_cli::scenario::Scenario::default()
        .write_to(&scenario_path)
        .unwrap();
    req.config.env = vec![(
        "WASIT_FAKE_SCENARIO".into(),
        scenario_path.to_string_lossy().into_owned(),
    )];
    tokio::time::timeout(Duration::from_secs(10), client.create(req))
        .await
        .expect("session create timed out")
        .unwrap()
        .id
}

fn runtime(socket: &Path, host: &str) -> wasit_runtime::RuntimeClient {
    wasit_runtime::RuntimeClient::connect_endpoint(
        local_endpoint(socket),
        hello(HELLO_BUILD, host, "client"),
    )
    .with_deadlines(common::BOUND, common::BOUND)
}

fn write(path: impl AsRef<Path>, contents: &str) {
    if let Some(parent) = path.as_ref().parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, contents).unwrap();
}

fn read(path: impl AsRef<Path>) -> String {
    std::fs::read_to_string(path).unwrap()
}
