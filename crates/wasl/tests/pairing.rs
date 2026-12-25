//! Pairing over real sshd targets (block 4): `wasl.pair.{create,accept,pin,remove,status}` with
//! real `wasl serve` daemons and the wasit-testkit sshd, flow create(A) → accept(B) → pin(A).
//!
//! B's daemon is told the sshd's `authorized_keys` (`--authorized-keys`) and host key
//! (`--ssh-host-key`); the sshd gives every session the machine identity from its own side
//! (`SetEnv`), as a pair key's login has no other environment. A's link candidates name no
//! identity file or known_hosts, so the link's own (`<A data>/links/b/{id_ed25519,known_hosts}`,
//! written by create and pin) apply. Every wait is event-driven on the `wasl.links` topic — no
//! polling; failures are bounded by `common::BOUND`.
//!
//! Unix-only: it uses the sshd testkit, which is compiled for Unix only.
#![cfg(unix)]

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};

use common::{topology, within, Daemon, Scratch, MACHINE_KEY};
use serde_json::json;
use wasit_control::{CallError, Subscription};
use wasit_fake_cli::scenario::{Scenario, Turn};
use wasit_testkit::sshd::{Sshd, SshdBuilder};
use wasl_proto::links::{
    LinkCandidate, LinkHostRequest, LinkRoute, LinkStateView, LinkTarget, LinkTestOutcome,
    LinkTestRequest, LinkView, LinksEvent, NeedsConnectionCode, SetCandidatesRequest,
    SetConnectionRequest,
};
use wasl_proto::pair::{
    PairAcceptParams, PairAcceptResult, PairCreateParams, PairCreateResult, PairPinParams,
    PairPinResult, PairRemoveParams, PairRemoveResult, PairStatusParams, PairStatusResult,
};
use wasl_proto::{AgentId, EdgePolicy, Limits, TaskState};

const BACKOFF_MS: &str = "20";
/// The sshd setting that makes the first port refuse every key (it reads no authorized_keys);
/// the second port takes the pair key.
const KEY_NOT_ENOUGH: &str = "AuthorizedKeysFile /dev/null";

// ---------------------------------------------------------------------------------------------
// Setup
// ---------------------------------------------------------------------------------------------

/// A's daemon. Its own `authorized_keys` is a scratch file: `wasl.pair.remove` edits it, and the
/// default would be the login's real one.
async fn start_a(scratch: &Scratch) -> Daemon {
    let auth = scratch.0.join("a-authorized_keys");
    let auth = auth.to_string_lossy().into_owned();
    Daemon::start_args(
        scratch,
        "a",
        &[
            "--link-backoff-initial",
            BACKOFF_MS,
            "--authorized-keys",
            &auth,
        ],
    )
    .await
}

/// B's data (and runtime) directory as `Daemon::start_args(scratch, "b", …)` lays it out; the
/// sshd is configured before the daemon starts.
fn b_dir(scratch: &Scratch) -> PathBuf {
    scratch.0.join("b").join("machines").join(MACHINE_KEY)
}

/// An sshd whose sessions run as machine `machine_key` with runtime directory `run_dir` and
/// node host name `hostname`, set from sshd's side (pair keys) and in the harness key's login.
fn sshd_builder(
    scratch: &Scratch,
    name: &str,
    run_dir: &Path,
    machine_key: &str,
    hostname: &str,
) -> SshdBuilder {
    let run = run_dir.to_string_lossy().into_owned();
    Sshd::builder(&scratch.0)
        .name(name)
        .server_env("WASL_MACHINE_KEY", machine_key)
        .server_env("WASL_NODE_HOSTNAME", hostname)
        .server_env("WASL_RUNTIME_DIR", &run)
        .login_env("WASL_MACHINE_KEY", machine_key)
        .login_env("WASL_NODE_HOSTNAME", hostname)
        .login_env("WASL_RUNTIME_DIR", &run)
}

/// B's sshd (on B's machine).
fn sshd_b(scratch: &Scratch, second_port: Option<&str>) -> Sshd {
    let mut builder = sshd_builder(scratch, "sshd-b", &b_dir(scratch), MACHINE_KEY, "b");
    if let Some(lines) = second_port {
        builder = builder.second_port(lines);
    }
    builder.start()
}

/// B's daemon, accepting pair keys into `authorized_keys` and offering `host_keys`.
async fn start_b(scratch: &Scratch, authorized_keys: &Path, host_keys: &[PathBuf]) -> Daemon {
    let mut extra = vec![
        "--authorized-keys".to_string(),
        authorized_keys.to_string_lossy().into_owned(),
    ];
    for k in host_keys {
        extra.push("--ssh-host-key".into());
        extra.push(k.to_string_lossy().into_owned());
    }
    let refs: Vec<&str> = extra.iter().map(String::as_str).collect();
    Daemon::start_args(scratch, "b", &refs).await
}

/// An orchestrator on A and a worker on B that answers once, allowed to talk.
async fn agents(a: &Daemon, b: &Daemon) -> (AgentId, AgentId) {
    let orch = a.session(&Scenario::builder().build()).await;
    let worker = b
        .session(
            &Scenario::builder()
                .turn(Turn::builder().say("done"))
                .build(),
        )
        .await;
    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.set_topology(&topo).await;
    b.set_topology(&topo).await;
    (orch, worker)
}

/// A candidate to `sshd` on `port` with the link's own pair key and pinned host keys.
fn candidate(sshd: &Sshd, port: u16) -> LinkCandidate {
    LinkCandidate {
        target: LinkTarget {
            address: "127.0.0.1".into(),
            user: Some(sshd.user.clone()),
            port: Some(port),
            jump: Vec::new(),
            identity_file: None,
            known_hosts_file: None,
            options: Vec::new(),
        },
        program: "wasl".into(),
    }
}

async fn set_candidates(d: &Daemon, host: &str, candidates: Vec<LinkCandidate>) -> LinkView {
    d.call(
        "wasl.links.set_candidates",
        json!(SetCandidatesRequest {
            host: host.into(),
            candidates,
        }),
    )
    .await
}

async fn retry(d: &Daemon, host: &str) -> LinkView {
    d.call(
        "wasl.link.retry",
        json!(LinkHostRequest { host: host.into() }),
    )
    .await
}

// ---------------------------------------------------------------------------------------------
// Pair calls
// ---------------------------------------------------------------------------------------------

async fn pair_create(a: &Daemon, host: &str) -> PairCreateResult {
    let params = PairCreateParams {
        host: host.into(),
        rotate: false,
    };
    a.call("wasl.pair.create", json!(params)).await
}

async fn pair_accept(b: &Daemon, from: &str, public_key: &str) -> PairAcceptResult {
    let params = PairAcceptParams {
        from: from.into(),
        public_key: public_key.into(),
    };
    b.call("wasl.pair.accept", json!(params)).await
}

async fn try_pin(
    a: &Daemon,
    host: &str,
    host_keys: Vec<String>,
) -> Result<PairPinResult, CallError> {
    let params = PairPinParams {
        host: host.into(),
        host_keys,
        test: Some(true),
    };
    a.try_call("wasl.pair.pin", json!(params)).await
}

async fn pair_pin(a: &Daemon, host: &str, host_keys: Vec<String>) -> PairPinResult {
    try_pin(a, host, host_keys).await.expect("wasl.pair.pin")
}

async fn pair_remove(d: &Daemon, host: &str) -> PairRemoveResult {
    let params = PairRemoveParams { host: host.into() };
    d.call("wasl.pair.remove", json!(params)).await
}

async fn pair_status(d: &Daemon, host: &str) -> PairStatusResult {
    let params = PairStatusParams {
        host: Some(host.into()),
    };
    d.call("wasl.pair.status", json!(params)).await
}

/// create(A) → accept(B) → pin(A) with a test dial; returns the pin's result.
async fn pair(a: &Daemon, b: &Daemon) -> PairPinResult {
    let created = pair_create(a, "b").await;
    let accepted = pair_accept(b, "a", &created.public_key).await;
    assert_eq!(accepted.host_id, "b");
    pair_pin(a, "b", accepted.host_keys).await
}

/// A's pair key to `b` (from `wasl.pair.status`).
async fn pair_key(a: &Daemon) -> PathBuf {
    let status = pair_status(a, "b").await;
    PathBuf::from(&status.pairs.first().expect("a pairs with b").key)
}

// ---------------------------------------------------------------------------------------------
// Observation
// ---------------------------------------------------------------------------------------------

/// A subscription to `wasl.links` plus the link map it has delivered so far: each wait consumes
/// pushed events until the predicate holds (no polling); the map persists across waits.
struct LinkWatch {
    sub: Subscription,
    current: BTreeMap<String, LinkView>,
}

impl LinkWatch {
    async fn open(d: &Daemon) -> LinkWatch {
        let client = d
            .client
            .link()
            .wait_connected(std::time::Duration::from_secs(5))
            .await
            .expect("link connected");
        let sub = client.subscribe("wasl.links", None).await.unwrap();
        let mut w = LinkWatch {
            sub,
            current: BTreeMap::new(),
        };
        // The first event is the snapshot.
        w.apply().await;
        w
    }

    async fn apply(&mut self) {
        let (_, v) = self.sub.next().await.expect("links topic");
        match serde_json::from_value(v).expect("links event") {
            LinksEvent::Snapshot { links } => {
                self.current = links.into_iter().map(|l| (l.host.clone(), l)).collect();
            }
            LinksEvent::Changed { link } => {
                self.current.insert(link.host.clone(), link);
            }
            LinksEvent::Removed { host } => {
                self.current.remove(&host);
            }
        }
    }

    async fn until(
        &mut self,
        host: &str,
        what: &str,
        pred: impl Fn(&LinkView) -> bool,
    ) -> LinkView {
        let wait = async {
            loop {
                if let Some(v) = self.current.get(host).filter(|v| pred(v)) {
                    return v.clone();
                }
                self.apply().await;
            }
        };
        match tokio::time::timeout(common::BOUND, wait).await {
            Ok(v) => v,
            Err(_) => panic!(
                "timed out: link {host}: {what}; last seen {:?}",
                self.current.get(host)
            ),
        }
    }

    async fn connected(&mut self, host: &str) -> LinkView {
        self.until(host, "connected", |l| {
            matches!(l.state, LinkStateView::Connected { .. })
        })
        .await
    }

    /// Waits for `needs_connection{code}` with `owed` deliveries owed.
    async fn needs(&mut self, host: &str, code: NeedsConnectionCode, owed: u32) -> LinkView {
        self.until(
            host,
            &format!("needs_connection {code:?}, owed {owed}"),
            |l| {
                matches!(&l.state, LinkStateView::NeedsConnection { code: c } if *c == code)
                    && l.owed == owed
            },
        )
        .await
    }
}

async fn completed(d: &Daemon, task: &wasl_proto::TaskId) {
    let done = d.wait_done(task).await;
    assert!(
        matches!(done, TaskState::Completed { .. }),
        "task {task:?} must complete: {done:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Raw ssh
// ---------------------------------------------------------------------------------------------

/// `ssh` to `sshd` on `port` with `key`, batch mode, the sshd's own known_hosts; options, then
/// the destination, then `command`.
fn ssh_argv(sshd: &Sshd, key: &Path, port: u16, options: &[&str], command: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = [
        "ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "IdentityAgent=none",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "GlobalKnownHostsFile=/dev/null",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    v.extend([
        "-p".into(),
        port.to_string(),
        "-i".into(),
        key.to_string_lossy().into_owned(),
        "-o".into(),
        format!("UserKnownHostsFile={}", sshd.known_hosts.display()),
    ]);
    v.extend(options.iter().map(|s| s.to_string()));
    v.push(format!("{}@127.0.0.1", sshd.user));
    v.extend(command.iter().map(|s| s.to_string()));
    v
}

/// Runs `argv` with no stdin, bounded.
async fn run(argv: &[String]) -> Output {
    let child = tokio::process::Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("ssh runs");
    within(&format!("{argv:?}"), child.wait_with_output())
        .await
        .unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "status {:?}\nstdout {}\nstderr {}",
        o.status.code(),
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// Takes the sshd down, kills its live sessions (snapshotted while the listener is up: they
/// are its children), and brings it back: an established link drops.
fn drop_connections(sshd: &mut Sshd) {
    let pids = sshd.connection_pids();
    sshd.stop();
    for pid in pids {
        // SAFETY: plain syscall on a process of this test's sshd.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
    }
    sshd.start_again();
}

// ---------------------------------------------------------------------------------------------
// P1–P7
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn p1_pair_key_is_restricted_and_legit_bridge_still_works() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;
    let sshd = sshd_b(&scratch, None);
    let b = start_b(
        &scratch,
        &sshd.authorized_keys_path(),
        &[sshd.host_key_pub()],
    )
    .await;
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;

    set_candidates(&a, "b", vec![candidate(&sshd, sshd.port)]).await;
    let pinned = pair(&a, &b).await;
    let test = pinned.test.expect("pin runs a test dial");
    assert!(test.ok, "pin test dial: {test:?}");
    let key = pair_key(&a).await;

    // An arbitrary command: with a pty forced (`-tt`) the login is refused one (`no-pty`), and
    // without one the forced bridge refuses the command; it never runs.
    let marker = scratch.0.join("M");
    let touch = format!("touch {}", marker.display());
    let tty = run(&ssh_argv(
        &sshd,
        &key,
        sshd.port,
        &["-tt"],
        &["sh", "-c", &touch],
    ))
    .await;
    assert!(!tty.status.success(), "{}", text(&tty));
    assert!(
        text(&tty).contains("PTY allocation request failed"),
        "{}",
        text(&tty)
    );
    let raw = run(&ssh_argv(
        &sshd,
        &key,
        sshd.port,
        &[],
        &["sh", "-c", &touch],
    ))
    .await;
    assert!(!raw.status.success(), "{}", text(&raw));
    assert!(text(&raw).contains("not_bridge"), "{}", text(&raw));
    assert!(!marker.exists(), "the command did not run");

    // The peer bridge, but for another host than the key's.
    let mut watch_b = LinkWatch::open(&b).await;
    let bogus = run(&ssh_argv(
        &sshd,
        &key,
        sshd.port,
        &[],
        &["wasl", "bridge", "--peer", "--from", "C", "--to", "b"],
    ))
    .await;
    assert!(!bogus.status.success(), "{}", text(&bogus));
    assert!(text(&bogus).contains("not_bridge"), "{}", text(&bogus));
    // B's link map is up to date once a fresh snapshot is in: no link from C.
    watch_b = {
        drop(watch_b);
        LinkWatch::open(&b).await
    };
    assert!(
        !watch_b.current.contains_key("C"),
        "B saw no hello from C: {:?}",
        watch_b.current.keys()
    );

    // Local (direct-tcpip, as -L) and remote (-R) forwarding are refused (`restrict`).
    let target = format!("127.0.0.1:{}", sshd.port);
    let local = run(&ssh_argv(&sshd, &key, sshd.port, &["-W", &target], &[])).await;
    assert!(!local.status.success(), "{}", text(&local));
    let reverse = run(&ssh_argv(
        &sshd,
        &key,
        sshd.port,
        &[
            "-N",
            "-R",
            "0:127.0.0.1:22",
            "-o",
            "ExitOnForwardFailure=yes",
        ],
        &[],
    ))
    .await;
    assert!(!reverse.status.success(), "{}", text(&reverse));

    // The link itself works.
    let task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.connected("b").await;
    completed(&a, &task.id).await;
}

#[tokio::test]
async fn p2_wrong_host_and_garbage_keys() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;
    let sshd = sshd_b(&scratch, None);
    let b = start_b(
        &scratch,
        &sshd.authorized_keys_path(),
        &[sshd.host_key_pub()],
    )
    .await;
    // Another machine with its own host key, on the same address.
    let c_dir = scratch.0.join("c").join("machines").join(MACHINE_KEY);
    fs::create_dir_all(&c_dir).unwrap();
    let sshd_c = sshd_builder(&scratch, "sshd-c", &c_dir, MACHINE_KEY, "c").start();
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;

    let created = pair_create(&a, "b").await;
    let accepted = pair_accept(&b, "a", &created.public_key).await;

    let garbage = try_pin(&a, "b", vec!["garbage".into()])
        .await
        .expect_err("garbage host keys");
    match garbage {
        CallError::Rpc(r) => assert_eq!(r.code, "pair_invalid", "{r:?}"),
        other => panic!("unexpected error: {other:?}"),
    }

    // B's keys pinned, but the candidate lands on C's sshd.
    set_candidates(&a, "b", vec![candidate(&sshd_c, sshd_c.port)]).await;
    let pinned = pair_pin(&a, "b", accepted.host_keys).await;
    let test = pinned.test.expect("pin runs a test dial");
    assert!(!test.ok, "C's host key is not B's: {test:?}");
    assert_eq!(test.code.as_deref(), Some("host_key"), "{test:?}");

    let task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.needs("b", NeedsConnectionCode::HostKey, 1).await;
    let state = a.status(&task.id).await;
    assert!(
        !matches!(state, TaskState::Completed { .. }),
        "nothing delivered: {state:?}"
    );
}

#[tokio::test]
async fn p3_remove_is_idempotent_and_cleans_up() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;
    let mut sshd = sshd_b(&scratch, None);
    let auth = sshd.authorized_keys_path();
    let b = start_b(&scratch, &auth, &[sshd.host_key_pub()]).await;
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;

    let before = fs::read_to_string(&auth).unwrap();
    set_candidates(&a, "b", vec![candidate(&sshd, sshd.port)]).await;
    let pinned = pair(&a, &b).await;
    assert!(pinned.test.expect("test dial").ok);
    let key = pair_key(&a).await;
    assert!(key.is_file());
    let status = pair_status(&b, "a").await;
    assert!(
        status.pairs.iter().any(|p| p.host == "a" && p.authorized),
        "{status:?}"
    );

    let task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.connected("b").await;
    completed(&a, &task.id).await;

    let removed_a = pair_remove(&a, "b").await;
    let removed_b = pair_remove(&b, "a").await;
    assert_eq!(removed_b.authorized_lines, 1, "{removed_b:?}");
    let after = fs::read_to_string(&auth).unwrap();
    assert!(!after.contains("wasl-pair:a"), "{after}");
    assert_eq!(
        before.lines().collect::<Vec<_>>(),
        after.lines().collect::<Vec<_>>(),
        "the other lines are unchanged"
    );
    assert!(!Path::new(&removed_a.key).exists());
    assert!(!Path::new(&removed_a.known_hosts).exists());

    // The established link goes; the next one has no key.
    drop_connections(&mut sshd);
    let task = a.delegate1(&orch, &worker, "again").await;
    watch_a.needs("b", NeedsConnectionCode::Auth, 1).await;
    let state = a.status(&task.id).await;
    assert!(!matches!(state, TaskState::Completed { .. }), "{state:?}");

    let again_a = pair_remove(&a, "b").await;
    let again_b = pair_remove(&b, "a").await;
    assert_eq!(again_a.authorized_lines, 0);
    assert_eq!(again_b.authorized_lines, 0);

    for (d, host) in [(&a, "b"), (&b, "a")] {
        let status = pair_status(d, host).await;
        assert!(
            status.pairs.iter().all(|p| !p.pinned && !p.authorized),
            "{status:?}"
        );
    }
}

#[tokio::test]
async fn p4_second_port_custom_connection() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;
    let sshd = sshd_b(&scratch, Some(KEY_NOT_ENOUGH));
    let b = start_b(
        &scratch,
        &sshd.authorized_keys_path(),
        &[sshd.host_key_pub()],
    )
    .await;
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;

    set_candidates(&a, "b", vec![candidate(&sshd, sshd.port)]).await;
    let pinned = pair(&a, &b).await;
    let test = pinned.test.expect("test dial");
    assert_eq!(test.code.as_deref(), Some("auth"), "{test:?}");
    let task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.needs("b", NeedsConnectionCode::Auth, 1).await;

    let key = pair_key(&a).await;
    let port2 = sshd.port2.expect("second port");
    let custom = ssh_argv(&sshd, &key, port2, &[], &[]);
    let test: LinkTestOutcome = a
        .call(
            "wasl.link.test",
            json!(LinkTestRequest {
                host: "b".into(),
                route: Some(LinkRoute::Custom(custom.clone())),
            }),
        )
        .await;
    assert!(test.ok, "custom route to port2: {test:?}");

    let _: LinkView = a
        .call(
            "wasl.link.set_connection",
            json!(SetConnectionRequest {
                host: "b".into(),
                custom: Some(custom),
            }),
        )
        .await;
    retry(&a, "b").await;
    watch_a.connected("b").await;
    completed(&a, &task.id).await;
}

#[tokio::test]
async fn p5_mismatched_authorized_keys_path_fails_pin_test() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;
    let sshd = sshd_b(&scratch, None);
    // B's daemon writes a file sshd does not read.
    let wrong = scratch.0.join("wrong_authorized_keys");
    let b = start_b(&scratch, &wrong, &[sshd.host_key_pub()]).await;
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;

    set_candidates(&a, "b", vec![candidate(&sshd, sshd.port)]).await;
    let pinned = pair(&a, &b).await;
    assert!(fs::read_to_string(&wrong).unwrap().contains("wasl-pair:a"));
    let test = pinned.test.expect("test dial");
    assert!(!test.ok, "{test:?}");
    assert_eq!(test.code.as_deref(), Some("auth"), "{test:?}");
    assert!(
        test.detail
            .as_deref()
            .is_some_and(|d| d.contains("AuthorizedKeysFile")),
        "{test:?}"
    );

    let _task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.needs("b", NeedsConnectionCode::Auth, 1).await;
}

/// Writes the hop's ssh setup on n1: `config` maps `hostname` (B's node host name) to n2's
/// sshd, with the harness key and n2's known_hosts.
fn write_hop_config(config: &Path, hostname: &str, n2: &Sshd) {
    fs::write(
        config,
        format!(
            "Host {hostname}\n  HostName 127.0.0.1\n  Port {}\n  User {}\n  IdentityFile {}\n  \
             IdentitiesOnly yes\n  IdentityAgent none\n  UserKnownHostsFile {}\n  \
             GlobalKnownHostsFile /dev/null\n  StrictHostKeyChecking yes\n",
            n2.port,
            n2.user,
            n2.key.display(),
            n2.known_hosts.display()
        ),
    )
    .unwrap();
}

#[tokio::test]
async fn p6_shared_authorized_keys_and_cluster_hop() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;

    // Two machines of one shared home (root `<scratch>/b`) with one authorized_keys: n1 (key
    // `n1`) runs no daemon, n2 (key `test`) runs B's.
    let shared_auth = scratch.0.join("shared_authorized_keys");
    let n1_dir = scratch.0.join("b").join("machines").join("n1");
    fs::create_dir_all(&n1_dir).unwrap();
    // ssh reads `~/.ssh/config` of the account's passwd home, which a test must not touch: on
    // n1, `ssh` is a shim that reads the n1 login's config instead.
    let n1_home = scratch.0.join("n1-home");
    let config = n1_home.join(".ssh").join("config");
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    let shim_bin = scratch.0.join("n1-bin");
    fs::create_dir_all(&shim_bin).unwrap();
    let shim = shim_bin.join("ssh");
    fs::write(
        &shim,
        format!(
            "#!/bin/sh\nexec /usr/bin/ssh -F {} \"$@\"\n",
            config.display()
        ),
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let n1 = sshd_builder(&scratch, "sshd-n1", &n1_dir, "n1", "n1")
        .home(&n1_home)
        .server_env("PATH", &format!("{}:/usr/bin:/bin", shim_bin.display()))
        .authorized_keys(&shared_auth)
        .start();
    // The hop's far bridge is given no run directory: it resolves `<runtime base>/<root tag>`.
    // B's daemon runs in the harness's own run directory, so that one holds a link to its
    // sockets (a linked directory is refused as a runtime directory).
    let n2_base = scratch.0.join("n2-run");
    fs::create_dir_all(&n2_base).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&n2_base, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let root = scratch.0.join("b");
    let tag = wasit_runtime::machine::key_from_raw(&format!("root:{}", root.display()));
    let n2_run = n2_base.join(&tag[..8]);
    fs::create_dir_all(&n2_run).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&n2_run, fs::Permissions::from_mode(0o700)).unwrap();
    }
    for sock in ["daemon.sock", "peer.sock"] {
        std::os::unix::fs::symlink(b_dir(&scratch).join(sock), n2_run.join(sock)).unwrap();
    }
    let n2 = sshd_builder(&scratch, "sshd-n2", &n2_base, MACHINE_KEY, "n2")
        .authorized_keys(&shared_auth)
        .start();
    // A dials n1, so the pinned keys must hold n1's; B offers both machines' keys.
    let b = start_b(
        &scratch,
        &shared_auth,
        &[n1.host_key_pub(), n2.host_key_pub()],
    )
    .await;
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;
    let mut watch_b = LinkWatch::open(&b).await;

    // The hop goes to the host name B's node recorded.
    let node: serde_json::Value =
        serde_json::from_slice(&fs::read(b.dir.join("node.json")).unwrap()).unwrap();
    let hostname = node["hostname"]
        .as_str()
        .expect("node.json hostname")
        .to_string();
    write_hop_config(&config, &hostname, &n2);

    set_candidates(&a, "b", vec![candidate(&n1, n1.port)]).await;
    let pinned = pair(&a, &b).await;
    let test = pinned.test.expect("test dial");
    assert!(test.ok, "pin test dial through the hop: {test:?}");

    let task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.connected("b").await;
    watch_b.connected("a").await;
    completed(&a, &task.id).await;

    // Without the config n1 cannot reach n2 without a prompt.
    fs::remove_file(&config).unwrap();
    let mut n1 = n1;
    drop_connections(&mut n1);
    let task = a.delegate1(&orch, &worker, "again").await;
    watch_a.needs("b", NeedsConnectionCode::Hop, 1).await;

    write_hop_config(&config, &hostname, &n2);
    retry(&a, "b").await;
    watch_a.connected("b").await;
    completed(&a, &task.id).await;
}

#[tokio::test]
async fn p7_master_socket_triggers_ride_without_retry() {
    let scratch = Scratch::new();
    let a = start_a(&scratch).await;
    let sshd = sshd_b(&scratch, Some(KEY_NOT_ENOUGH));
    let b = start_b(
        &scratch,
        &sshd.authorized_keys_path(),
        &[sshd.host_key_pub()],
    )
    .await;
    let (orch, worker) = agents(&a, &b).await;
    let mut watch_a = LinkWatch::open(&a).await;

    set_candidates(&a, "b", vec![candidate(&sshd, sshd.port)]).await;
    let pinned = pair(&a, &b).await;
    let master = PathBuf::from(&pinned.link.master_path);
    let task = a.delegate1(&orch, &worker, "hi").await;
    watch_a.needs("b", NeedsConnectionCode::Auth, 1).await;

    // Someone signs in by hand (here on the port that takes the key) with a shared connection.
    let key = pair_key(&a).await;
    let control = master.to_string_lossy().into_owned();
    let port2 = sshd.port2.expect("second port");
    let argv = ssh_argv(
        &sshd,
        &key,
        port2,
        &["-M", "-N", "-f", "-o", "ControlPersist=yes", "-S", &control],
        &[],
    );
    let started = run(&argv).await;
    assert!(started.status.success(), "{}", text(&started));

    watch_a.connected("b").await;
    completed(&a, &task.id).await;

    let exit: Vec<String> = ["ssh", "-O", "exit", "-S", &control, "x"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let _ = run(&exit).await;
}
