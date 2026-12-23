//! A start that loses the daemon's lock to a process that never serves waits for that process
//! (no start storm), and `WASL_LOG` gives a developer plain text on the daemon's stderr (never
//! in the diagnostics file). Black-box: real `wasl` processes.

mod common;

use std::path::{Path, PathBuf};
use std::process::Stdio;

use common::{hello, wasl_bin, within, Scratch};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt};
use tokio::process::Command;
use wasit_control::{join_duplex, lock_path_for, ClientOptions, ControlClient, RequestOpts};
use wasl_proto::daemon::{DaemonInfo, INFO};

const MACHINE: &str = "machine-lock";

struct Dirs {
    _scratch: Scratch,
    root: PathBuf,
    run: PathBuf,
    socket: PathBuf,
}

impl Dirs {
    fn new() -> Dirs {
        let s = Scratch::new();
        let root = s.0.join("root");
        let run = s.0.join("run");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&run).unwrap();
        let socket = run.join("d.sock");
        Dirs {
            _scratch: s,
            root,
            run,
            socket,
        }
    }

    fn diag(&self) -> PathBuf {
        self.root.join("machines").join(MACHINE).join("diag")
    }

    fn cmd(&self, sub: &str) -> Command {
        let mut c = Command::new(wasl_bin());
        c.arg(sub)
            .arg("--root")
            .arg(&self.root)
            .arg("--run-dir")
            .arg(&self.run)
            .arg("--socket")
            .arg(&self.socket)
            .args(["--host-id", "host-l"])
            .env("WASL_MACHINE_KEY", MACHINE)
            .env_remove("WASL_LOG")
            .kill_on_drop(true);
        c
    }
}

/// Every record of the `.ndjson` files under `dir` whose name starts with `prefix`.
fn records(dir: &Path, prefix: &str) -> Vec<Value> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for f in entries.flatten().map(|e| e.path()) {
        let name = f.file_name().unwrap().to_string_lossy().into_owned();
        if !name.starts_with(prefix) || !name.contains(".ndjson") {
            continue;
        }
        for l in std::fs::read_to_string(&f).unwrap().lines() {
            let v: Value = serde_json::from_str(l).unwrap_or_else(|e| panic!("{f:?} ({e}): {l}"));
            if v.get("diag_file").is_none() {
                out.push(v);
            }
        }
    }
    out
}

fn count(recs: &[Value], src: &str, ev: &str) -> usize {
    recs.iter()
        .filter(|r| r["ev"] == ev && (src.is_empty() || r["src"] == src))
        .count()
}

/// A process (this test) holds the daemon's instance lock and never serves the endpoint. The
/// bridge's start loses once, then waits for the holder — one daemon attempt, one `lock_held`,
/// one `waiting_for_holder` — and once the holder lets go it starts the daemon exactly once more
/// and the session through the bridge works.
#[tokio::test]
async fn bridge_waits_for_a_lock_holder_that_does_not_serve() {
    let d = Dirs::new();
    let lock = lock_path_for(&d.socket);
    let holder = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock)
        .unwrap();
    holder.lock().expect("hold the instance lock");

    let mut bridge = d
        .cmd("bridge")
        .env("WASL_LOG", "info")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn wasl bridge");
    let mut err = tokio::io::BufReader::new(bridge.stderr.take().unwrap()).lines();
    // The bridge says (developer text) when it begins to wait for the holder. Bounded only as
    // a failure guard: without the wait it never says so, and starts daemons in a loop.
    let waited = tokio::time::timeout(common::BOUND, async {
        while let Some(l) = err.next_line().await.unwrap() {
            if l.contains("waiting for the process that holds") {
                return;
            }
        }
        panic!("the bridge's stderr ended before it waited");
    })
    .await;
    if waited.is_err() {
        let recs = records(&d.diag(), "aux");
        panic!(
            "the bridge never waited for the holder: {} daemon attempts, {} lock_held records",
            count(&recs, "daemon", "process.start"),
            count(&recs, "", "wasl.daemon.lock_held"),
        );
    }
    let before = records(&d.diag(), "aux");
    assert_eq!(count(&before, "", "wasl.daemon.lock_held"), 1, "{before:?}");
    assert_eq!(count(&before, "daemon", "process.start"), 1, "{before:?}");

    // The holder lets go: the bridge starts the daemon and copies the session.
    drop(holder);
    let io = join_duplex(bridge.stdout.take().unwrap(), bridge.stdin.take().unwrap());
    let client = within(
        "connect through the bridge",
        ControlClient::connect(io, ClientOptions::new(hello("t", "hub", "hub"))),
    )
    .await
    .expect("bridge client");
    let info: DaemonInfo = within(
        "daemon.info",
        client.request_with(INFO, Value::Null, RequestOpts::unbounded()),
    )
    .await
    .expect("daemon.info over the bridge");
    assert_eq!(info.host_id, "host-l");
    drop(client);
    // Drain stderr so the bridge never blocks on it, then let it end with its stdio.
    tokio::spawn(async move { while let Ok(Some(_)) = err.next_line().await {} });
    let status = within("bridge exit", bridge.wait()).await.unwrap();
    assert!(status.success(), "bridge exit {status}");
    let stop = within("stop", d.cmd("stop").status()).await.unwrap();
    assert!(stop.success(), "stop exit {stop}");

    let aux = records(&d.diag(), "aux");
    let daemon = records(&d.diag(), "daemon");
    assert_eq!(count(&aux, "", "wasl.daemon.lock_held"), 1, "{aux:?}");
    assert_eq!(
        count(&aux, "", "wasl.daemon.waiting_for_holder"),
        1,
        "{aux:?}"
    );
    // Two daemon processes in all: the one that lost, and the one that serves.
    assert_eq!(
        count(&aux, "daemon", "process.start") + count(&daemon, "daemon", "process.start"),
        2,
        "aux {aux:?}\ndaemon {daemon:?}"
    );
    assert_eq!(
        count(&daemon, "daemon", "wasl.daemon.ready"),
        1,
        "{daemon:?}"
    );
}

/// `WASL_LOG=info`: a serve and its stop print a banner and plain-text lines on stderr — no
/// colour codes — and none of that text reaches `daemon.ndjson`.
#[tokio::test]
async fn wasl_log_prints_plain_text_on_stderr_only() {
    let d = Dirs::new();
    let mut serve = d
        .cmd("serve")
        .env("WASL_LOG", "info")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn wasl serve");
    let mut stderr = serve.stderr.take().unwrap();
    let text = tokio::spawn(async move {
        let mut s = String::new();
        stderr.read_to_string(&mut s).await.unwrap();
        s
    });
    let mut line = String::new();
    within(
        "serve readiness",
        tokio::io::BufReader::new(serve.stdout.take().unwrap()).read_line(&mut line),
    )
    .await
    .unwrap();
    assert!(line.contains("ready"), "readiness: {line:?}");
    let stop = within("stop", d.cmd("stop").status()).await.unwrap();
    assert!(stop.success(), "stop exit {stop}");
    within("serve exit", serve.wait()).await.unwrap();
    let text = within("stderr", text).await.unwrap();

    assert!(
        text.contains("WASL_LOG is set: developer log text goes to stderr"),
        "{text}"
    );
    assert!(text.contains("serving"), "{text}");
    assert!(text.contains("shutting down"), "{text}");
    assert!(text.contains("stopped"), "{text}");
    assert!(!text.contains('\u{1b}'), "colour codes on stderr: {text:?}");

    let file = std::fs::read_to_string(d.diag().join("daemon.ndjson")).expect("daemon.ndjson");
    for words in ["WASL_LOG is set", "serving", "shutting down"] {
        assert!(!file.contains(words), "{words:?} in daemon.ndjson: {file}");
    }
}
