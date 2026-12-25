//! The hub-facing contract of `wasl bridge` when it has no daemon (stdout frames, exit code,
//! `wasl.bridge.*` records) and the progress records of a stop (`wasl.stop.step` on the
//! stopping client, `wasl.daemon.stop_step` in the daemon). Black-box: real `wasl` processes.

mod common;

use std::path::{Path, PathBuf};
use std::process::Stdio;

use common::{wasl_bin, within, Scratch};
use serde_json::Value;
use tokio::io::AsyncBufReadExt;
use tokio::process::Command;

const MACHINE: &str = "machine-diag";

struct Dirs {
    _scratch: Scratch,
    root: PathBuf,
    run: PathBuf,
}

impl Dirs {
    fn new() -> Dirs {
        let s = Scratch::new();
        let root = s.0.join("root");
        let run = s.0.join("run");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&run).unwrap();
        Dirs {
            _scratch: s,
            root,
            run,
        }
    }

    fn diag(&self) -> PathBuf {
        self.root.join("machines").join(MACHINE).join("diag")
    }

    fn cmd(&self, sub: &str, run: &Path) -> Command {
        let mut c = Command::new(wasl_bin());
        c.arg(sub)
            .arg("--root")
            .arg(&self.root)
            .arg("--run-dir")
            .arg(run)
            .args(["--host-id", "host-d"])
            .env("WASL_MACHINE_KEY", MACHINE)
            .env_remove("WASL_LOG")
            .kill_on_drop(true);
        c
    }
}

/// Every record under `dir` (headers left out), in file order per file.
fn records(dir: &Path) -> Vec<Value> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    let mut files: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    files.sort();
    for f in files {
        if !f.to_string_lossy().contains(".ndjson") {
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

fn find<'a>(recs: &'a [Value], ev: &str) -> Vec<&'a Value> {
    recs.iter().filter(|r| r["ev"] == ev).collect()
}

/// Parses `stdout` as frames, one JSON object per line.
fn frames(stdout: &[u8]) -> Vec<Value> {
    String::from_utf8_lossy(stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not a frame ({e}): {l:?}")))
        .collect()
}

fn assert_unavailable_goodbye(frames: &[Value], containing: &str) {
    let last = frames.last().expect("a goodbye frame on stdout");
    let text = last.to_string();
    assert!(
        text.contains("goodbye"),
        "last frame is not a goodbye: {text}"
    );
    assert!(
        text.contains("bridge_unavailable"),
        "goodbye without bridge_unavailable: {text}"
    );
    assert!(
        text.contains(containing),
        "goodbye reason lacks {containing:?}: {text}"
    );
}

fn assert_bridge_records(d: &Dirs) {
    let recs = records(&d.diag());
    let start = find(&recs, "wasl.bridge.start");
    assert_eq!(start.len(), 1, "one wasl.bridge.start: {recs:?}");
    assert_eq!(start[0]["host_id"], "host-d");
    assert!(start[0]["pid"].as_u64().is_some());
    assert!(start[0].get("data").is_some());
    let end = find(&recs, "wasl.bridge.end");
    assert_eq!(end.len(), 1, "one wasl.bridge.end: {recs:?}");
    assert_eq!(end[0]["reason"], "no_daemon");
    assert!(end[0].get("error").is_some_and(|e| !e.is_null()));
}

/// The daemon cannot be started (its socket would be under a regular file): the hub still reads a
/// `progress` frame and a `bridge_unavailable` goodbye with the start's failure.
#[tokio::test]
async fn bridge_whose_daemon_cannot_start_says_goodbye_bridge_unavailable() {
    let d = Dirs::new();
    let blocker = d.run.join("not-a-dir");
    std::fs::write(&blocker, b"x").unwrap();
    let out = within(
        "bridge",
        d.cmd("bridge", &d.run)
            .arg("--socket")
            .arg(blocker.join("daemon.sock"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output(),
    )
    .await
    .expect("run wasl bridge");
    assert!(!out.status.success(), "bridge exit {:?}", out.status);
    let f = frames(&out.stdout);
    assert!(
        f.iter().any(|x| x.to_string().contains("progress")),
        "no progress frame: {f:?}"
    );
    assert_unavailable_goodbye(&f, "starting the daemon failed");
    assert_bridge_records(&d);
}

/// `--no-start` and nothing runs: the goodbye says so.
#[tokio::test]
async fn bridge_no_start_without_daemon_says_goodbye_bridge_unavailable() {
    let d = Dirs::new();
    let out = within(
        "bridge",
        d.cmd("bridge", &d.run)
            .arg("--no-start")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output(),
    )
    .await
    .expect("run wasl bridge");
    assert!(!out.status.success(), "bridge exit {:?}", out.status);
    assert_unavailable_goodbye(&frames(&out.stdout), "--no-start");
    assert_bridge_records(&d);
}

/// `stop` records `acked`, `closed`, `lock_free` in that order; the daemon records its own
/// shutdown steps in order: `links`, `peers`, `connections`, then `exiting` last (plain wasl
/// has no parts to stop).
#[tokio::test]
async fn stop_records_its_steps_in_order() {
    let d = Dirs::new();
    let mut serve = d
        .cmd("serve", &d.run)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn wasl serve");
    let mut line = String::new();
    within(
        "serve readiness",
        tokio::io::BufReader::new(serve.stdout.take().unwrap()).read_line(&mut line),
    )
    .await
    .expect("readiness");
    assert!(line.contains("ready"), "readiness: {line:?}");

    let status = within("stop", d.cmd("stop", &d.run).status())
        .await
        .expect("run wasl stop");
    assert!(status.success(), "stop exit {status}");
    // The daemon writes its last records before it exits.
    within("serve exit", serve.wait())
        .await
        .expect("serve exit");

    let recs = records(&d.diag());
    let steps: Vec<&str> = find(&recs, "wasl.stop.step")
        .iter()
        .map(|r| r["step"].as_str().unwrap())
        .collect();
    assert_eq!(steps, ["acked", "closed", "lock_free"], "{recs:?}");
    for r in find(&recs, "wasl.stop.step") {
        assert!(r["ms"].as_u64().is_some(), "{r}");
    }
    let daemon: Vec<&str> = find(&recs, "wasl.daemon.stop_step")
        .iter()
        .map(|r| r["step"].as_str().unwrap())
        .collect();
    assert_eq!(
        daemon,
        ["links", "peers", "connections", "exiting"],
        "{recs:?}"
    );
}
