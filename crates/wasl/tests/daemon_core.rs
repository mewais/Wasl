//! Block 1 core daemon behaviour (S4–S6): plain wasl-daemon with no Marsad parts, new flags
//! (`--root`, `--run-dir`, `--socket`, `--host-id`, driver flags), admission feature
//! `wasl.daemon/1`, and bridge/start/stop/identity semantics. Black-box: real `wasl` binary
//! (`CARGO_BIN_EXE_wasl`).

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{fake, wasl_bin, within, Scratch, BOUND};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::AsyncBufReadExt;
use tokio::process::{Child, Command};
use wasit_control::command::{CommandSpec, CommandTransport};
use wasit_control::{local_endpoint, CallError, ClientOptions, ConnectError, Hello, RequestOpts};
use wasit_runtime::wire::{CreateSession, SessionEventKind};
use wasit_runtime::RuntimeClient;
use wasl_daemon::layout::{Layout, NODE_HOSTNAME_ENV};
use wasl_daemon::{resolve_host_id, HostIdSource};
use wasl_proto::daemon::{DaemonInfo, CLIENT_FEATURE, INFO, SHUTDOWN};

struct Harness {
    _scratch: Scratch,
    root: PathBuf,
    run: PathBuf,
    machine: String,
}

impl Harness {
    fn new() -> Self {
        let s = Scratch::new();
        let root = s.0.join("root");
        let run = s.0.join("run");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&run).unwrap();
        Harness {
            _scratch: s,
            root,
            run,
            machine: "machine-test".into(),
        }
    }

    fn socket(&self) -> PathBuf {
        self.run.join("daemon.sock")
    }

    fn data_dir(&self) -> PathBuf {
        self.root.join("machines").join(&self.machine)
    }
}

async fn spawn_daemon(h: &Harness, host: &str, extra: &[&str]) -> (Child, RuntimeClient, Value) {
    let fake_cli = fake();
    let mut cmd = Command::new(wasl_bin());
    cmd.arg("serve")
        .arg("--root")
        .arg(&h.root)
        .arg("--run-dir")
        .arg(&h.run)
        .args(["--host-id", host])
        .args(["--driver-bin", &format!("claude={}", fake_cli.display())])
        .args(["--driver-env", "claude=WASIT_FAKE_PERSONA=claude"])
        .args(extra.iter().map(|s| s.to_string()))
        .env("WASL_MACHINE_KEY", &h.machine)
        .env_remove("WASL_LOG")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(h.run.join("serve.log")).unwrap())
        .kill_on_drop(true);

    let mut child = cmd.spawn().expect("spawn wasl serve");
    let mut line = String::new();
    let stdout = child.stdout.take().expect("serve stdout");
    within(
        "serve readiness",
        tokio::io::BufReader::new(stdout).read_line(&mut line),
    )
    .await
    .expect("read readiness");
    let readiness: Value = serde_json::from_str(line.trim()).expect("readiness json");
    assert_eq!(
        readiness.get("ready"),
        Some(&Value::Bool(true)),
        "{readiness:?}"
    );

    let hello = Hello::new("test-build", "client", "test")
        .with_features([CLIENT_FEATURE])
        .with_machine("client-machine");
    let client = RuntimeClient::connect_endpoint(local_endpoint(&h.socket()), hello)
        .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    client
        .link()
        .wait_connected(BOUND)
        .await
        .expect("client connected");

    (child, client, readiness)
}

async fn spawn_daemon_with(
    h: &Harness,
    host: Option<&str>,
    extra: &[&str],
    envs: &[(&str, &str)],
) -> (Child, RuntimeClient, Value) {
    let fake_cli = fake();
    let mut cmd = Command::new(wasl_bin());
    cmd.arg("serve")
        .arg("--root")
        .arg(&h.root)
        .arg("--run-dir")
        .arg(&h.run);
    if let Some(hid) = host {
        cmd.args(["--host-id", hid]);
    }
    cmd.args(["--driver-bin", &format!("claude={}", fake_cli.display())])
        .args(["--driver-env", "claude=WASIT_FAKE_PERSONA=claude"])
        .args(extra.iter().map(|s| s.to_string()))
        .env("WASL_MACHINE_KEY", &h.machine)
        .env_remove("WASL_LOG");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(h.run.join("serve.log")).unwrap())
        .kill_on_drop(true);

    let mut child = cmd.spawn().expect("spawn wasl serve");
    let mut line = String::new();
    let stdout = child.stdout.take().expect("serve stdout");
    within(
        "serve readiness",
        tokio::io::BufReader::new(stdout).read_line(&mut line),
    )
    .await
    .expect("read readiness");
    let readiness: Value = serde_json::from_str(line.trim()).expect("readiness json");
    assert_eq!(
        readiness.get("ready"),
        Some(&Value::Bool(true)),
        "{readiness:?}"
    );

    let hello = Hello::new("test-build", "client", "test")
        .with_features([CLIENT_FEATURE])
        .with_machine("client-machine");
    let client = RuntimeClient::connect_endpoint(local_endpoint(&h.socket()), hello)
        .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    client
        .link()
        .wait_connected(BOUND)
        .await
        .expect("client connected");

    (child, client, readiness)
}

#[derive(Debug, Deserialize)]
struct NodeRecord {
    host_id: String,
    hostname: String,
}

fn read_node_record(h: &Harness) -> NodeRecord {
    let node_path = h.data_dir().join("node.json");
    let text = std::fs::read_to_string(&node_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", node_path.display()));
    serde_json::from_str(&text).unwrap()
}

fn diag_contents(h: &Harness) -> String {
    let path = h.data_dir().join("diag").join("daemon.ndjson");
    std::fs::read_to_string(path).unwrap_or_default()
}

async fn stop_child(mut child: Child) {
    let _ = child.kill().await;
}

#[tokio::test]
async fn serve_prints_readiness_and_accepts_connections() {
    let h = Harness::new();
    let (child, client, readiness) = spawn_daemon(&h, "host-a", &[]).await;
    assert!(readiness.get("pid").is_some());
    let endpoint = readiness
        .get("endpoint")
        .and_then(Value::as_str)
        .unwrap_or("");
    assert!(endpoint.contains("daemon.sock"), "endpoint: {endpoint}");

    client
        .link()
        .wait_connected(BOUND)
        .await
        .expect("connected twice ok");

    stop_child(child).await;
}

#[tokio::test]
async fn daemon_info_has_empty_parts_and_layout_paths() {
    let h = Harness::new();
    let (child, client, _) = spawn_daemon(&h, "host-b", &[]).await;
    let info: DaemonInfo = client
        .link()
        .request(
            INFO,
            Value::Null,
            RequestOpts::new(Duration::from_secs(20)),
            Duration::from_secs(10),
        )
        .await
        .expect("daemon.info");

    assert_eq!(info.identity.parts.len(), 0, "identity.parts");
    assert!(info.parts.is_empty(), "parts payloads must be empty");
    assert_eq!(info.host_id, "host-b");
    assert_eq!(info.machine, h.machine);
    assert_eq!(Path::new(&info.data_dir), h.data_dir());
    assert_eq!(Path::new(&info.socket), h.socket());

    stop_child(child).await;
}

#[tokio::test]
async fn fake_cli_session_can_prompt() {
    use wasit_core::Command as RtCommand;
    use wasit_fake_cli::scenario::{Scenario, Turn};

    let h = Harness::new();
    let (child, client, _) = spawn_daemon(&h, "host-c", &[]).await;

    let scenario = Scenario::builder()
        .turn(Turn::builder().say("ready").say("done"))
        .build();
    let scenario_path = h.run.join("scenario.json");
    scenario.write_to(&scenario_path).unwrap();

    let mut req = CreateSession::new("claude");
    req.cwd = Some(h.run.to_string_lossy().into_owned());
    req.config.env = vec![(
        "WASIT_FAKE_SCENARIO".into(),
        scenario_path.to_string_lossy().into_owned(),
    )];
    let session = client.create(req).await.expect("create session").id;

    client
        .command(&session, RtCommand::prompt("ping"))
        .await
        .expect("prompt");

    let history = client.history(&session, None, 128).await.expect("history");
    assert!(
        history
            .events
            .iter()
            .any(|e| matches!(e.kind, SessionEventKind::Input { .. })),
        "no input recorded"
    );

    stop_child(child).await;
    drop(session);
    drop(history);
    drop(client);
}

#[tokio::test]
async fn pty_start_is_unavailable_without_parts() {
    let h = Harness::new();
    let (child, client, _) = spawn_daemon(&h, "host-d", &[]).await;

    let err = client
        .link()
        .request::<Value>(
            "pty.start",
            json!({"target": {"session": "s-unknown"}}),
            RequestOpts::new(Duration::from_secs(5)),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    match err {
        CallError::Rpc(r) => assert_eq!(r.code, wasit_control::wire::codes::METHOD_NOT_FOUND),
        other => panic!("expected Rpc error, got {other:?}"),
    }

    stop_child(child).await;
}

#[tokio::test]
async fn host_id_from_hostname_persists_and_ignores_flag_on_restart() {
    let h = Harness::new();
    let hostname = "node-hostname-core";
    let (child, client, _) =
        spawn_daemon_with(&h, None, &[], &[(NODE_HOSTNAME_ENV, hostname)]).await;

    let node = read_node_record(&h);
    assert_eq!(node.host_id, hostname);
    assert_eq!(node.hostname, hostname);

    let info: DaemonInfo = client
        .link()
        .request(
            INFO,
            Value::Null,
            RequestOpts::new(Duration::from_secs(20)),
            Duration::from_secs(10),
        )
        .await
        .expect("daemon.info");
    assert_eq!(info.host_id, hostname);

    stop_child(child).await;

    let diag_before = diag_contents(&h);
    let (child2, client2, _) = spawn_daemon_with(
        &h,
        Some("flagged-host"),
        &[],
        &[(NODE_HOSTNAME_ENV, hostname)],
    )
    .await;

    let node2 = read_node_record(&h);
    assert_eq!(node2.host_id, hostname, "stored host id must win");
    assert_eq!(node2.hostname, hostname);
    let info2: DaemonInfo = client2
        .link()
        .request(
            INFO,
            Value::Null,
            RequestOpts::new(Duration::from_secs(20)),
            Duration::from_secs(10),
        )
        .await
        .expect("daemon.info after restart");
    assert_eq!(info2.host_id, hostname);
    let diag_after = diag_contents(&h);
    assert!(
        diag_after.contains("wasl.daemon.host_id_flag_ignored"),
        "flag mismatch must be recorded: {diag_after}"
    );
    assert!(diag_after.len() >= diag_before.len());

    stop_child(child2).await;
}

#[tokio::test]
async fn adopt_flag_seeds_host_identity() {
    let h = Harness::new();
    let hostname = "node-hostname-adopt";
    let adopt = "adopted-host-id";
    let (child, client, _) = spawn_daemon_with(
        &h,
        Some("flag-host"),
        &["--adopt-host-id", adopt],
        &[(NODE_HOSTNAME_ENV, hostname)],
    )
    .await;

    let node = read_node_record(&h);
    assert_eq!(node.host_id, adopt);
    assert_eq!(node.hostname, hostname);
    let info: DaemonInfo = client
        .link()
        .request(
            INFO,
            Value::Null,
            RequestOpts::new(Duration::from_secs(20)),
            Duration::from_secs(10),
        )
        .await
        .expect("daemon.info after adopt");
    assert_eq!(info.host_id, adopt);

    stop_child(child).await;
}

#[test]
fn resolve_host_id_prefers_stored_then_adopt_then_flag_then_hostname() {
    let root = std::env::temp_dir().join(format!("wasl-host-id-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let layout = Layout::resolve_with_machine(&root, Some(root.join("run")), "machine-x".into())
        .expect("layout");
    std::fs::create_dir_all(&layout.data).unwrap();
    std::fs::write(
        layout.data.join("node.json"),
        r#"{"host_id":"stored-id","hostname":"stored-host"}"#,
    )
    .unwrap();

    let stored = resolve_host_id(&layout, Some("adopt-id".into()), Some("flag-id".into()))
        .expect("resolve stored");
    assert_eq!(stored.host_id, "stored-id");
    assert!(matches!(stored.source, HostIdSource::Stored));
    assert_eq!(stored.ignored_flag.as_deref(), Some("flag-id"));

    let root2 = root.join("second");
    let _ = std::fs::remove_dir_all(&root2);
    let layout2 = Layout::resolve_with_machine(&root2, Some(root2.join("run")), "machine-y".into())
        .expect("layout2");
    std::fs::create_dir_all(&layout2.data).unwrap();
    let adopted = resolve_host_id(&layout2, Some("adopt-win".into()), Some("flagged".into()))
        .expect("resolve adopt");
    assert_eq!(adopted.host_id, "adopt-win");
    assert!(matches!(adopted.source, HostIdSource::Adopted));

    let flag_only =
        resolve_host_id(&layout2, None, Some("flag-only".into())).expect("resolve flag");
    assert_eq!(flag_only.host_id, "flag-only");
    assert!(matches!(flag_only.source, HostIdSource::Flag));

    let hostname_only = resolve_host_id(&layout2, None, None).expect("resolve hostname");
    assert!(matches!(hostname_only.source, HostIdSource::Hostname));

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn client_without_feature_is_refused() {
    let h = Harness::new();
    let (child, _client, _) = spawn_daemon(&h, "host-e", &[]).await;

    let hello = Hello::new("build-x", "old-client", "test");
    let err = wasit_control::ControlClient::connect_endpoint(
        &local_endpoint(&h.socket()),
        ClientOptions::new(hello),
    )
    .await
    .expect_err("must refuse missing feature");
    match err {
        ConnectError::Refused(r) => {
            assert_eq!(r.code, wasit_control::UPDATE_REQUIRED);
            assert!(r.message.contains("update the Wasl client"));
        }
        other => panic!("expected refusal, got {other:?}"),
    }

    stop_child(child).await;
}

#[tokio::test]
async fn second_serve_exits_quietly_with_code_three() {
    let h = Harness::new();
    let (first, _client, _) = spawn_daemon(&h, "host-f", &[]).await;

    let output = Command::new(wasl_bin())
        .arg("serve")
        .arg("--root")
        .arg(&h.root)
        .arg("--run-dir")
        .arg(&h.run)
        .args(["--host-id", "host-f"]) // same run dir
        .output()
        .await
        .expect("spawn second serve");
    assert_eq!(output.status.code(), Some(3));
    assert!(output.stdout.is_empty(), "stdout must be empty");

    stop_child(first).await;
}

#[tokio::test]
async fn stop_command_stops_daemon_and_frees_lock() {
    let h = Harness::new();
    let (child, _client, _) = spawn_daemon(&h, "host-g", &[]).await;

    let status = Command::new(wasl_bin())
        .arg("stop")
        .arg("--root")
        .arg(&h.root)
        .arg("--run-dir")
        .arg(&h.run)
        .args(["--host-id", "host-g"])
        .env("WASL_MACHINE_KEY", &h.machine)
        .status()
        .await
        .expect("run wasl stop");
    assert!(status.success(), "stop status {status}");

    // Lock freed: another serve starts and reaches readiness.
    let (_second, _client2, readiness) = spawn_daemon(&h, "host-g", &[]).await;
    assert_eq!(readiness.get("ready"), Some(&Value::Bool(true)));

    stop_child(child).await;
}

#[tokio::test]
async fn identity_command_outputs_identity() {
    let h = Harness::new();
    let (child, _client, _) = spawn_daemon(&h, "host-h", &[]).await;

    let output = Command::new(wasl_bin())
        .arg("identity")
        .arg("--root")
        .arg(&h.root)
        .arg("--run-dir")
        .arg(&h.run)
        .args(["--host-id", "host-h"])
        .env("WASL_MACHINE_KEY", &h.machine)
        .output()
        .await
        .expect("wasl identity");
    assert!(output.status.success(), "identity exit {output:?}");
    let info: DaemonInfo = serde_json::from_slice(&output.stdout).expect("identity json");
    assert!(info.parts.is_empty());
    assert!(info.identity.parts.is_empty());

    stop_child(child).await;
}

#[tokio::test]
async fn data_flag_is_rejected() {
    let h = Harness::new();
    let output = Command::new(wasl_bin())
        .arg("serve")
        .args(["--data", &h.root.to_string_lossy()])
        .arg("--root")
        .arg(&h.root)
        .arg("--run-dir")
        .arg(&h.run)
        .args(["--host-id", "host-i"])
        .output()
        .await
        .expect("run serve with data flag");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--data"), "stderr missing flag: {stderr}");
}

#[tokio::test]
async fn bridge_starts_daemon_and_handles_requests() {
    let h = Harness::new();
    let fake_cli = fake();
    let argv = vec![
        wasl_bin().to_string_lossy().into_owned(),
        "bridge".into(),
        "--root".into(),
        h.root.to_string_lossy().into_owned(),
        "--run-dir".into(),
        h.run.to_string_lossy().into_owned(),
        "--host-id".into(),
        "host-j".into(),
        "--driver-bin".into(),
        format!("claude={}", fake_cli.display()),
        "--driver-env".into(),
        "claude=WASIT_FAKE_PERSONA=claude".into(),
    ];
    let mut spec = CommandSpec::new(argv);
    spec.env
        .push(("WASL_MACHINE_KEY".into(), h.machine.clone()));

    let hello = Hello::new("bridge-test", "hub", "hub")
        .with_features([CLIENT_FEATURE])
        .with_machine("client-machine");
    let client = CommandTransport::connect(&spec, ClientOptions::new(hello))
        .await
        .expect("bridge client");

    let info: DaemonInfo = client
        .request(INFO, Value::Null, Duration::from_secs(20))
        .await
        .expect("daemon.info over bridge");
    assert_eq!(info.host_id, "host-j");
    assert!(Path::new(&info.socket).exists());

    client
        .request::<Value>(SHUTDOWN, Value::Null, Duration::from_secs(10))
        .await
        .unwrap_or_default();
}
