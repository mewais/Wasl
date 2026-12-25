//! Direct node-to-node links over ssh (block 3), no hub.
//!
//! Real `wasl serve` daemons and real sshd targets (wasit-testkit), three machines (A, B, C).
//! Each ssh target's login environment points at its daemon (`WASL_RUNTIME_DIR` and
//! `WASL_MACHINE_KEY`), and exposes the in-test `wasl` binary as `wasl` on the PATH. Link
//! candidates are pushed with `wasl.links.set_candidates`; link state is observed via the
//! `wasl.links` topic and `wasl.link.status`; ssh attempts are counted from diagnostics
//! (expected: one record per attempt, `wasl.link.attempt`).
//!
//! Unix-only: it uses `UnixStream` and the sshd testkit, which is compiled for Unix only. The
//! whole file is gated so that non-Unix targets (e.g. the Windows check) compile it to nothing.
#![cfg(unix)]

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{topology, within, Daemon, Scratch, MACHINE_KEY};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use wasit_control::{
    codes, BoxDuplex, CallError, ClientOptions, ConnectError, ControlClient, RequestOpts,
    Subscription,
};
use wasit_fake_cli::scenario::{Scenario, Turn};
use wasit_testkit::sshd::Sshd;
use wasl_proto::{
    methods, AgentId, CancelRemoteRequest, DeliverRequest, EdgePolicy, Limits, LinkCandidate,
    LinkDirection, LinkStateView, LinkTarget, LinkView, LinksEvent, NeedsConnectionCode,
    PeerStatusRequest, ResultStatus, Task, TaskId, TaskIds, TaskMode, TaskResult, TaskState,
    TaskStates, UpdateRequest,
};

const ATTEMPT_DIAG: &str = "wasl.link.attempt";
const BACKOFF_MS: &str = "20";
/// Retry schedule for the tests that must exhaust backoff: 50, 100, 200, 400 ms, then the next
/// delay (800 ms) exceeds the max and the link parks as unreachable within about a second.
const EXHAUST_BACKOFF: &[&str] = &["--link-backoff-initial", "50", "--link-backoff-max", "400"];

struct Machine {
    daemon: Daemon,
    sshd: Sshd,
}

impl Machine {
    async fn start(scratch: &Scratch, host: &str) -> Machine {
        Self::start_with_args(scratch, host, &["--link-backoff-initial", BACKOFF_MS]).await
    }

    async fn start_with_args(scratch: &Scratch, host: &str, extra: &[&str]) -> Machine {
        let daemon = Daemon::start_args(scratch, host, extra).await;
        let wrapper = daemon.dir.join("wasl-wrapper.sh");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexec {} \"$@\" --root {} --run-dir {}\n",
                common::wasl_bin().display(),
                daemon.root.display(),
                daemon.dir.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&wrapper).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&wrapper, perms).unwrap();
        }
        let runtime = daemon.dir.to_string_lossy().into_owned();
        let sshd = Sshd::builder(&scratch.0)
            .name(host)
            .program("wasl", &wrapper)
            .login_env("WASL_RUNTIME_DIR", &runtime)
            .login_env("WASL_MACHINE_KEY", MACHINE_KEY)
            .start();
        Machine { daemon, sshd }
    }

    fn known_hosts_for(&self, dialed_for: &str) -> PathBuf {
        let content = std::fs::read_to_string(&self.sshd.known_hosts).unwrap();
        let mut parts = content.split_whitespace();
        let _ = parts.next();
        let typ = parts.next().unwrap_or_default();
        let key = parts.next().unwrap_or_default();
        let mapped = format!("wasl-{dialed_for} {typ} {key}\n");
        let path = self.daemon.dir.join(format!("known_hosts-{}", dialed_for));
        std::fs::write(&path, mapped).unwrap();
        path
    }

    fn candidate_to(&self, dialed_for: &str) -> LinkCandidate {
        LinkCandidate {
            target: LinkTarget {
                address: "127.0.0.1".into(),
                user: Some(self.sshd.user.clone()),
                port: Some(self.sshd.port),
                jump: Vec::new(),
                identity_file: Some(self.sshd.key.to_string_lossy().into_owned()),
                known_hosts_file: Some(
                    self.known_hosts_for(dialed_for)
                        .to_string_lossy()
                        .into_owned(),
                ),
                options: Vec::new(),
            },
            program: "wasl".into(),
        }
    }

    async fn set_candidates(&self, host: &str, candidates: Vec<LinkCandidate>) -> LinkView {
        self.daemon
            .call(
                "wasl.links.set_candidates",
                json!({"host": host, "candidates": candidates}),
            )
            .await
    }

    async fn set_connection(&self, host: &str, custom: Option<Vec<String>>) -> LinkView {
        self.daemon
            .call(
                "wasl.link.set_connection",
                json!({"host": host, "custom": custom}),
            )
            .await
    }

    async fn retry(&self, host: &str) -> LinkView {
        self.daemon
            .call("wasl.link.retry", json!({"host": host}))
            .await
    }
}

fn worker(msg: &str) -> Scenario {
    Scenario::builder().turn(Turn::builder().say(msg)).build()
}

fn ssh_base(sshd: &Sshd, key: &Path) -> Vec<String> {
    vec![
        "ssh".into(),
        "-F".into(),
        "/dev/null".into(),
        "-p".into(),
        sshd.port.to_string(),
        "-i".into(),
        key.to_string_lossy().into_owned(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "IdentityAgent=none".into(),
        "-o".into(),
        "StrictHostKeyChecking=yes".into(),
        "-o".into(),
        format!("UserKnownHostsFile={}", sshd.known_hosts.display()),
        "-o".into(),
        "GlobalKnownHostsFile=/dev/null".into(),
        format!("{}@127.0.0.1", sshd.user),
    ]
}

/// Takes the sshd down and kills its live sessions. The sessions are snapshotted while the
/// listener is still up (they are its children; `connection_pids` needs its pid), then the
/// listener is stopped so no new session is accepted, then the snapshot is killed.
#[cfg(unix)]
fn drop_connections(sshd: &mut Sshd) {
    let pids = sshd.connection_pids();
    sshd.stop();
    for pid in pids {
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
    }
}

#[cfg(not(unix))]
fn drop_connections(sshd: &mut Sshd) {
    sshd.stop();
}

/// A subscription to the `wasl.links` topic plus the link map it has delivered so far.
///
/// Event-driven: each wait consumes pushed events until the predicate holds, so no polling. The
/// map persists across waits, so a state already delivered by an earlier event still counts.
struct LinkWatch {
    sub: Subscription,
    current: BTreeMap<String, LinkView>,
}

impl LinkWatch {
    async fn open(machine: &Machine) -> LinkWatch {
        let client = machine
            .daemon
            .client
            .link()
            .wait_connected(Duration::from_secs(5))
            .await
            .expect("link connected");
        let sub = client.subscribe("wasl.links", None).await.unwrap();
        LinkWatch {
            sub,
            current: BTreeMap::new(),
        }
    }

    async fn next_event(&mut self) -> LinksEvent {
        let (_, v) = self.sub.next().await.expect("links topic");
        serde_json::from_value(v).expect("links event")
    }

    /// Waits until the link to `host` satisfies `pred` (guarded by [`within`]).
    async fn until(&mut self, host: &str, pred: impl Fn(&LinkView) -> bool) -> LinkView {
        within(&format!("link {host} state"), async {
            loop {
                if let Some(l) = self.current.get(host) {
                    if pred(l) {
                        return l.clone();
                    }
                }
                match self.next_event().await {
                    LinksEvent::Snapshot { links } => {
                        self.current = links.into_iter().map(|v| (v.host.clone(), v)).collect();
                    }
                    LinksEvent::Changed { link } => {
                        self.current.insert(link.host.clone(), link);
                    }
                    LinksEvent::Removed { host: h } => {
                        self.current.remove(&h);
                    }
                }
            }
        })
        .await
    }
}

fn diag_records(machine: &Machine) -> Vec<Value> {
    let mut files = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else {
                    out.push(p);
                }
            }
        }
    }
    walk(&machine.daemon.dir.join("diag"), &mut files);
    let mut out = Vec::new();
    for f in files {
        if let Ok(text) = std::fs::read_to_string(&f) {
            for line in text.lines() {
                if let Ok(v) = serde_json::from_str::<Value>(line) {
                    if v.get("diag_file").is_none() {
                        out.push(v);
                    }
                }
            }
        }
    }
    out
}

fn count_attempts(machine: &Machine) -> usize {
    diag_records(machine)
        .into_iter()
        .filter(|v| v.get("ev").is_some_and(|e| e == ATTEMPT_DIAG))
        .count()
}

fn refusal(e: CallError) -> wasit_control::RpcError {
    match e {
        CallError::Rpc(r) => r,
        other => panic!("expected RPC error, got {other:?}"),
    }
}

async fn connect_peer(
    daemon: &Daemon,
    from: &str,
    hello_host: &str,
) -> Result<ControlClient, ConnectError> {
    let path = daemon.dir.join("peer.sock");
    let mut stream = UnixStream::connect(&path).await.unwrap();
    let line = format!(
        "{{\"peer_open\":{{\"from\":\"{from}\",\"to\":\"{}\"}}}}\n",
        daemon.host
    );
    stream.write_all(line.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut opts = ClientOptions::new(common::hello("test", hello_host, "peer"));
    opts.await_ready = true;
    let io: BoxDuplex = Box::new(stream);
    ControlClient::connect(io, opts).await
}

#[tokio::test]
async fn t1_a_to_b_link_connects_and_task_finishes() {
    let s = Scratch::new();
    let a = Machine::start(&s, "a").await;
    let b = Machine::start(&s, "b").await;
    let _c = Machine::start(&s, "c").await;

    let orch = a.daemon.session(&Scenario::builder().build()).await;
    let worker = b.daemon.session(&worker("done")).await;
    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    let mut a_links = LinkWatch::open(&a).await;
    let mut b_links = LinkWatch::open(&b).await;
    a.set_candidates("b", vec![b.candidate_to("b")]).await;

    let a_connected = a_links
        .until("b", |l| {
            matches!(
                l.state,
                LinkStateView::Connected {
                    direction: LinkDirection::Dialed
                }
            )
        })
        .await;
    assert_eq!(
        a_connected.state,
        LinkStateView::Connected {
            direction: LinkDirection::Dialed
        }
    );

    let b_connected = b_links
        .until("a", |l| {
            matches!(
                l.state,
                LinkStateView::Connected {
                    direction: LinkDirection::Inbound
                }
            )
        })
        .await;
    assert_eq!(
        b_connected.state,
        LinkStateView::Connected {
            direction: LinkDirection::Inbound
        }
    );

    let task = a.daemon.delegate1(&orch, &worker, "hi").await;
    let done = a.daemon.wait_done(&task.id).await;
    assert!(matches!(done, TaskState::Completed { .. }));
}

#[tokio::test]
async fn t2_only_b_dials_a_rides_inbound_link() {
    let s = Scratch::new();
    let a = Machine::start(&s, "a").await;
    let b = Machine::start(&s, "b").await;

    let orch_a = a.daemon.session(&Scenario::builder().build()).await;
    let worker_a = a.daemon.session(&worker("from-a")).await;
    let orch_b = b.daemon.session(&Scenario::builder().build()).await;
    let worker_b = b.daemon.session(&worker("from-b")).await;

    let topo = topology(
        1,
        &[
            (&orch_a, "orch-a"),
            (&worker_a, "worker-a"),
            (&orch_b, "orch-b"),
            (&worker_b, "worker-b"),
        ],
        &[
            (&orch_a, &worker_b, EdgePolicy::AlwaysAllow),
            (&orch_b, &worker_a, EdgePolicy::AlwaysAllow),
        ],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    let mut a_links = LinkWatch::open(&a).await;
    let mut b_links = LinkWatch::open(&b).await;

    b.set_candidates("a", vec![a.candidate_to("a")]).await;

    b_links
        .until("a", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    a_links
        .until("b", |l| {
            matches!(
                l.state,
                LinkStateView::Connected {
                    direction: LinkDirection::Inbound
                }
            )
        })
        .await;

    let to_a = b.daemon.delegate1(&orch_b, &worker_a, "ping").await;
    let done_a = b.daemon.wait_done(&to_a.id).await;
    assert!(matches!(done_a, TaskState::Completed { .. }));

    assert_eq!(count_attempts(&a), 0, "A must not dial");
    assert!(count_attempts(&b) > 0, "B dialed A");

    let to_b = a.daemon.delegate1(&orch_a, &worker_b, "pong").await;
    let done_b = a.daemon.wait_done(&to_b.id).await;
    assert!(matches!(done_b, TaskState::Completed { .. }));
    assert_eq!(count_attempts(&a), 0, "A still never dialed");
}

#[tokio::test]
async fn t3_peer_clients_are_refused() {
    let s = Scratch::new();
    let a = Machine::start(&s, "a").await;

    let err = connect_peer(&a.daemon, "b", "c").await.unwrap_err();
    assert!(matches!(err, ConnectError::Refused(_)));

    let client = connect_peer(&a.daemon, "b", "b").await.unwrap();
    for method in [
        "sessions.list",
        "sessions.subscribe",
        "frame",
        "wasl.links.set_candidates",
        "wasl.link.set_connection",
        "wasl.link.status",
        "wasl.links",
        "peers.list",
    ] {
        let e = refusal(
            client
                .call(method, json!({}), RequestOpts::new(Duration::from_secs(5)))
                .await
                .unwrap_err(),
        );
        assert_eq!(e.code, codes::LINK_REFUSED, "{method}");
    }

    let deliver = DeliverRequest {
        task: Task {
            id: TaskId("tdeadbeef".into()),
            workstream: "ws".into(),
            from: AgentId::new("c", "x"),
            to: AgentId::new("a", "y"),
            mode: TaskMode::Consult,
            instruction: "refuse".into(),
            attachments: vec![],
            deadline_ms: 0,
            created_ms: 0,
            chain: vec![AgentId::new("c", "x")],
            hop: 1,
            parent: None,
        },
    };
    let e = refusal(
        client
            .call(
                methods::NODE_DELIVER,
                json!(deliver),
                RequestOpts::new(Duration::from_secs(5)),
            )
            .await
            .unwrap_err(),
    );
    assert_eq!(e.code, codes::LINK_REFUSED);

    let e = refusal(
        client
            .call(
                methods::NODE_UPDATE,
                json!(UpdateRequest {
                    id: TaskId("tdeadbeef".into()),
                    state: TaskState::Completed {
                        result: TaskResult {
                            status: ResultStatus::Success,
                            summary: "refused".into(),
                            artifacts: vec![],
                            usage: None,
                        },
                    },
                }),
                RequestOpts::new(Duration::from_secs(5)),
            )
            .await
            .unwrap_err(),
    );
    assert_eq!(e.code, codes::LINK_REFUSED);

    let e = refusal(
        client
            .call(
                methods::NODE_CANCEL,
                json!(CancelRemoteRequest {
                    id: TaskId("tdeadbeef".into()),
                    reason: "nope".into(),
                    expired: false,
                }),
                RequestOpts::new(Duration::from_secs(5)),
            )
            .await
            .unwrap_err(),
    );
    assert_eq!(e.code, codes::LINK_REFUSED);

    let e = refusal(
        client
            .call(
                methods::NODE_PEER_STATUS,
                json!(PeerStatusRequest {
                    sessions: vec!["nope".into()],
                }),
                RequestOpts::new(Duration::from_secs(5)),
            )
            .await
            .unwrap_err(),
    );
    assert_eq!(e.code, codes::LINK_REFUSED);
}

#[tokio::test]
async fn t4_closed_port_runs_out_backoff_and_parks_unreachable() {
    let s = Scratch::new();
    let a = Machine::start_with_args(&s, "a", EXHAUST_BACKOFF).await;
    let b = Machine::start_with_args(&s, "b", EXHAUST_BACKOFF).await;

    let orch = a.daemon.session(&Scenario::builder().build()).await;
    let worker = b.daemon.session(&worker("nope")).await;
    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    let mut links = LinkWatch::open(&a).await;
    let _owed = a.daemon.delegate1(&orch, &worker, "owed").await;
    let mut bad = b.candidate_to("b");
    bad.target.port = Some(9);
    a.set_candidates("b", vec![bad]).await;
    a.retry("b").await;

    let parked = links
        .until("b", |l| {
            matches!(
                l.state,
                LinkStateView::NeedsConnection {
                    code: NeedsConnectionCode::Unreachable
                }
            )
        })
        .await;
    assert_eq!(parked.owed, 1);

    let attempts = count_attempts(&a);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        count_attempts(&a),
        attempts,
        "no further dials after unreachable"
    );
}

#[tokio::test]
async fn t5_recover_with_set_candidates_set_connection_and_retry() {
    let s = Scratch::new();
    let a = Machine::start_with_args(&s, "a", EXHAUST_BACKOFF).await;
    let mut b = Machine::start_with_args(&s, "b", EXHAUST_BACKOFF).await;

    let orch = a.daemon.session(&Scenario::builder().build()).await;
    let worker = b.daemon.session(&worker("ok")).await;
    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    let mut links = LinkWatch::open(&a).await;
    let mut bad = b.candidate_to("b");
    bad.target.port = Some(9);
    a.set_candidates("b", vec![bad]).await;
    a.retry("b").await;
    links
        .until("b", |l| {
            matches!(
                l.state,
                LinkStateView::NeedsConnection {
                    code: NeedsConnectionCode::Unreachable
                }
            )
        })
        .await;

    let before = count_attempts(&a);
    let good = b.candidate_to("b");
    a.set_candidates("b", vec![good]).await;
    let connected = links
        .until("b", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    assert_eq!(
        connected.state,
        LinkStateView::Connected {
            direction: LinkDirection::Dialed
        }
    );
    assert!(count_attempts(&a) > before);
    let task = a.daemon.delegate1(&orch, &worker, "go").await;
    assert!(matches!(
        a.daemon.wait_done(&task.id).await,
        TaskState::Completed { .. }
    ));

    // Force a custom route with set_connection.
    drop_connections(&mut b.sshd);
    links
        .until("b", |l| {
            matches!(l.state, LinkStateView::NeedsConnection { .. })
        })
        .await;
    let custom = ssh_base(&b.sshd, &b.sshd.key);
    a.set_connection("b", Some(custom)).await;
    b.sshd.start_again();
    let connected = links
        .until("b", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    assert_eq!(connected.host, "b");

    drop_connections(&mut b.sshd);
    links
        .until("b", |l| {
            matches!(l.state, LinkStateView::NeedsConnection { .. })
        })
        .await;
    b.sshd.start_again();
    a.retry("b").await;
    links
        .until("b", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
}

#[tokio::test]
async fn t7_concurrent_owed_tasks_keep_one_link_per_pair() {
    let s = Scratch::new();
    let a = Machine::start(&s, "a").await;
    let b = Machine::start(&s, "b").await;

    let orch_a = a.daemon.session(&Scenario::builder().build()).await;
    let worker_a = a.daemon.session(&worker("from-a")).await;
    let orch_b = b.daemon.session(&Scenario::builder().build()).await;
    let worker_b = b.daemon.session(&worker("from-b")).await;

    let topo = topology(
        1,
        &[
            (&orch_a, "orch-a"),
            (&worker_a, "worker-a"),
            (&orch_b, "orch-b"),
            (&worker_b, "worker-b"),
        ],
        &[
            (&orch_a, &worker_b, EdgePolicy::AlwaysAllow),
            (&orch_b, &worker_a, EdgePolicy::AlwaysAllow),
        ],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;
    a.set_candidates("b", vec![b.candidate_to("b")]).await;
    b.set_candidates("a", vec![a.candidate_to("a")]).await;

    let mut a_links = LinkWatch::open(&a).await;
    let mut b_links = LinkWatch::open(&b).await;

    let t_ab = a.daemon.delegate1(&orch_a, &worker_b, "ab");
    let t_ba = b.daemon.delegate1(&orch_b, &worker_a, "ba");
    let (t_ab, t_ba) = tokio::join!(t_ab, t_ba);
    let done_ab = a.daemon.wait_done(&t_ab.id);
    let done_ba = b.daemon.wait_done(&t_ba.id);
    let (done_ab, done_ba) = tokio::join!(done_ab, done_ba);
    assert!(matches!(done_ab, TaskState::Completed { .. }));
    assert!(matches!(done_ba, TaskState::Completed { .. }));

    let a_view = a_links
        .until("b", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    let b_view = b_links
        .until("a", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    let (dialed, inbound) = match (&a_view.state, &b_view.state) {
        (
            LinkStateView::Connected {
                direction: LinkDirection::Dialed,
            },
            LinkStateView::Connected {
                direction: LinkDirection::Inbound,
            },
        ) => ("a", "b"),
        (
            LinkStateView::Connected {
                direction: LinkDirection::Inbound,
            },
            LinkStateView::Connected {
                direction: LinkDirection::Dialed,
            },
        ) => ("b", "a"),
        other => panic!("unexpected directions: {other:?}"),
    };
    assert!(dialed == "a" || dialed == "b");
    assert_ne!(dialed, inbound);
}

#[tokio::test]
async fn t8_route_lands_on_c_reports_wrong_host() {
    let s = Scratch::new();
    let a = Machine::start(&s, "a").await;
    let b = Machine::start(&s, "b").await;
    let c = Machine::start(&s, "c").await;

    let orch = a.daemon.session(&Scenario::builder().build()).await;
    let worker = b.daemon.session(&worker("no-delivery")).await;
    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    let mut links = LinkWatch::open(&a).await;
    let mut wrong = c.candidate_to("b");
    wrong.target.identity_file = Some(c.sshd.key.to_string_lossy().into_owned());
    a.set_candidates("b", vec![wrong]).await;

    let fail = links
        .until("b", |l| {
            matches!(
                l.state,
                LinkStateView::NeedsConnection {
                    code: NeedsConnectionCode::WrongHost
                }
            )
        })
        .await;
    assert_eq!(
        fail.state,
        LinkStateView::NeedsConnection {
            code: NeedsConnectionCode::WrongHost
        }
    );

    let task = a.daemon.delegate1(&orch, &worker, "blocked").await;
    let states: TaskStates = a
        .daemon
        .call(
            methods::TASK_STATUS,
            json!(TaskIds {
                ids: vec![task.id.clone()]
            }),
        )
        .await;
    let state = &states.tasks[0].state;
    assert!(
        !matches!(state, TaskState::Completed { .. }),
        "task unexpectedly completed: {state:?}"
    );
}
