//! Block 1 core daemon behaviour (S4–S6): plain wasl-daemon with no Marsad parts, new flags
//! (`--root`, `--run-dir`, `--socket`, `--host-id`, driver flags), admission feature
//! `wasl.daemon/1`, and bridge/start/stop/identity semantics. Black-box: real `wasl` binary
//! (`CARGO_BIN_EXE_wasl`).

mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{fake, wasl_bin, within, Scratch, BOUND};
use serde_json::{json, Value};
use tokio::io::AsyncBufReadExt;
use tokio::process::{Child, Command};
use wasit_control::command::{CommandSpec, CommandTransport};
use wasit_control::{local_endpoint, CallError, ClientOptions, ConnectError, Hello, RequestOpts};
use wasit_runtime::wire::{CreateSession, SessionEventKind};
use wasit_runtime::RuntimeClient;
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
