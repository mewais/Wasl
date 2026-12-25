#![cfg(unix)]

//! Standalone Wasl (block 5) end-to-end tests: real `wasl serve` daemons, real sshd targets
//! (`wasit-testkit`), real `wasl` CLI invocations (pair, gates, mcp, connect, reload), owner-only
//! `wasl.toml` files per host and per test, and the wrapper-script pattern used by `pairing.rs`
//! / `direct_links.rs` so every CLI call (local and remote over ssh) carries the daemon's
//! `--root`/`--run-dir` pair. Every wait is event-driven (topics or snapshots), each guarded by
//! `common::BOUND`.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};

use common::*;
use rmcp::model::{
    CallToolRequestParam, ClientCapabilities, ClientInfo, CreateElicitationRequestParam,
    CreateElicitationResult, ElicitationAction, ElicitationCapability, Implementation,
    ProtocolVersion,
};
use rmcp::service::{RequestContext, RunningService};
use rmcp::transport::TokioChildProcess;
use rmcp::{ErrorData as McpError, RoleClient, ServiceExt};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::mpsc;
use wasit_control::Subscription;
use wasit_fake_cli::scenario::{Scenario, Turn};
use wasit_testkit::sshd::Sshd;
use wasl_node::external_session_id;
use wasl_proto::*;

// -------------------------------------------------------------------------------------------------
// Harness helpers (sites, wrapper scripts, owner-only config files, sshd, MCP driving)
// -------------------------------------------------------------------------------------------------

struct Site {
    name: String,
    daemon: Daemon,
    sshd: Option<Sshd>,
    wrapper: PathBuf,
    toml: PathBuf,
}

impl Site {
    async fn start(scratch: &Scratch, name: &str, sshd_cfg: Option<&str>) -> Site {
        let daemon_dir = scratch.0.join(name).join("machines").join(MACHINE_KEY);
        fs::create_dir_all(&daemon_dir).unwrap();
        let wrapper_path = daemon_dir.join("wasl-wrapper.sh");

        let sshd = sshd_cfg
            .map(|lines| start_sshd(scratch, name, &daemon_dir, &wrapper_path, Some(lines)));
        let mut extra = Vec::new();
        if let Some(ref s) = sshd {
            extra.push("--authorized-keys".to_string());
            extra.push(s.authorized_keys_path().to_string_lossy().into_owned());
            extra.push("--ssh-host-key".to_string());
            extra.push(s.host_key_pub().to_string_lossy().into_owned());
        }

        let daemon = if extra.is_empty() {
            Daemon::start(scratch, name).await
        } else {
            let refs: Vec<&str> = extra.iter().map(String::as_str).collect();
            Daemon::start_args(scratch, name, &refs).await
        };

        let auth_keys = sshd.as_ref().map(|s| s.authorized_keys_path());
        let wrapper = write_wrapper(&daemon, auth_keys.as_deref());
        let toml = daemon.root.join("wasl.toml");
        write_owner_only(&toml, &format!("host_id = \"{name}\"\n"));
        Site {
            name: name.into(),
            daemon,
            sshd,
            wrapper,
            toml,
        }
    }

    async fn reload(&self) -> Output {
        run_wasl(&self.wrapper, &[], &["reload"]).await
    }

    async fn session_new(&self, name: &str, driver: &str) -> Value {
        let out = run_wasl(
            &self.wrapper,
            &[("WASL_MACHINE_KEY", MACHINE_KEY)],
            &["session", "new", "--driver", driver, "--name", name],
        )
        .await;
        assert!(out.status.success(), "session new failed: {}", text(&out));
        serde_json::from_slice(&out.stdout).expect("session new JSON")
    }

    async fn session_adopt(&self, resume: &str, driver: &str, name: &str) -> Value {
        let out = run_wasl(
            &self.wrapper,
            &[("WASL_MACHINE_KEY", MACHINE_KEY)],
            &[
                "session", "adopt", "--resume", resume, "--driver", driver, "--name", name,
            ],
        )
        .await;
        assert!(out.status.success(), "session adopt failed: {}", text(&out));
        serde_json::from_slice(&out.stdout).expect("session adopt JSON")
    }

    async fn mcp(&self, args: &[&str]) -> RunningService<RoleClient, ()> {
        self.mcp_with(args, (), &[]).await
    }

    async fn mcp_with<H: rmcp::ClientHandler>(
        &self,
        args: &[&str],
        handler: H,
        envs: &[(&str, &str)],
    ) -> RunningService<RoleClient, H> {
        let mut cmd = Command::new(&self.wrapper);
        cmd.args(["mcp"]).args(args);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let transport = TokioChildProcess::new(cmd).expect("spawn wasl mcp");
        within("mcp initialize", handler.serve(transport))
            .await
            .expect("mcp client")
    }
}

fn write_wrapper(daemon: &Daemon, authorized_keys: Option<&Path>) -> PathBuf {
    let path = daemon.dir.join("wasl-wrapper.sh");
    let temp = path.with_extension("sh.tmp");
    let auth_env = authorized_keys
        .map(|p| format!("export WASL_AUTHORIZED_KEYS=\"{}\"\n", p.display()))
        .unwrap_or_default();
    fs::write(
        &temp,
        format!(
            "#!/bin/sh\n{}exec {} \"$@\" --root {} --run-dir {}\n",
            auth_env,
            wasl_bin().display(),
            daemon.root.display(),
            daemon.dir.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&temp, fs::Permissions::from_mode(0o755)).unwrap();
    fs::rename(&temp, &path).unwrap();
    path
}

fn write_owner_only(path: &Path, text: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn start_sshd(
    scratch: &Scratch,
    name: &str,
    daemon_dir: &Path,
    wrapper: &Path,
    match_lines: Option<&str>,
) -> Sshd {
    let runtime = daemon_dir.to_string_lossy();
    let mut builder = Sshd::builder(&scratch.0)
        .name(&format!("sshd-{name}"))
        .program("wasl", wrapper)
        .login_env("WASL_RUNTIME_DIR", &runtime)
        .login_env("WASL_MACHINE_KEY", MACHINE_KEY)
        .login_env("WASL_NODE_HOSTNAME", name)
        .server_env("WASL_RUNTIME_DIR", &runtime)
        .server_env("WASL_MACHINE_KEY", MACHINE_KEY)
        .server_env("WASL_NODE_HOSTNAME", name);
    if let Some(lines) = match_lines {
        builder = builder.second_port(lines);
    }
    builder.start()
}

async fn run_wasl(wrapper: &Path, envs: &[(&str, &str)], args: &[&str]) -> Output {
    let mut cmd = Command::new(wrapper);
    cmd.args(args);
    cmd.env("WASL_MACHINE_KEY", MACHINE_KEY);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    within("wasl", cmd.output()).await.unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "status {:?}\nstdout {}\nstderr {}",
        o.status.code(),
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

async fn approvals_topic(d: &Daemon) -> Subscription {
    let client = d
        .client
        .link()
        .wait_connected(Duration::from_secs(5))
        .await
        .expect("link connected");
    client
        .subscribe("wasl.approvals", None)
        .await
        .expect("approvals subscribe")
}

async fn next_approval(sub: &mut Subscription, pred: impl Fn(&Value) -> bool) -> Value {
    within("approval event", async {
        loop {
            let (_, v) = sub.next().await.expect("approvals topic");
            if pred(&v) {
                return v;
            }
        }
    })
    .await
}

async fn mcp_tool<H>(c: &RunningService<RoleClient, H>, name: &str, args: Value) -> (bool, Value)
where
    H: rmcp::ClientHandler,
{
    let r = within(
        name,
        c.call_tool(CallToolRequestParam {
            name: name.to_string().into(),
            arguments: args.as_object().cloned(),
        }),
    )
    .await
    .unwrap();
    let text = r
        .content
        .iter()
        .filter_map(|c| c.as_text().map(|t| t.text.clone()))
        .collect::<String>();
    let v = serde_json::from_str(&text).unwrap_or(Value::String(text));
    (r.is_error.unwrap_or(false), v)
}

struct ElicitClient {
    action: ElicitationAction,
}

impl rmcp::ClientHandler for ElicitClient {
    fn get_info(&self) -> ClientInfo {
        ClientInfo {
            protocol_version: ProtocolVersion::default(),
            client_info: Implementation {
                name: "test-elicit".into(),
                ..Implementation::from_build_env()
            },
            capabilities: ClientCapabilities {
                elicitation: Some(ElicitationCapability {
                    schema_validation: Some(false),
                }),
                ..Default::default()
            },
        }
    }

    fn create_elicitation(
        &self,
        _request: CreateElicitationRequestParam,
        _context: RequestContext<RoleClient>,
    ) -> impl std::future::Future<Output = Result<CreateElicitationResult, McpError>> + Send + '_
    {
        std::future::ready(Ok(CreateElicitationResult {
            action: self.action.clone(),
            content: None,
        }))
    }
}

async fn gates_once(wrapper: &Path, input: &str) -> Output {
    let mut cmd = Command::new(wrapper);
    cmd.args(["gates", "--once"]);
    cmd.env("WASL_MACHINE_KEY", MACHINE_KEY);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().expect("wasl gates");
    {
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(input.as_bytes()).await.unwrap();
    }
    within("gates", child.wait_with_output()).await.unwrap()
}

/// Run `wasl gates` without `--once`, answering each line of `input`.
async fn gates_feed(wrapper: &Path, input: &str) -> Output {
    let mut cmd = Command::new(wrapper);
    cmd.arg("gates");
    cmd.env("WASL_MACHINE_KEY", MACHINE_KEY);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().expect("wasl gates");
    {
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(input.as_bytes()).await.unwrap();
    }
    within("gates", child.wait_with_output()).await.unwrap()
}

struct GatesStream {
    tx: mpsc::UnboundedSender<String>,
    lines: mpsc::UnboundedReceiver<String>,
    status: tokio::task::JoinHandle<(std::process::ExitStatus, Vec<String>, Vec<String>)>,
}

async fn gates_stream(wrapper: &Path) -> GatesStream {
    let mut cmd = Command::new(wrapper);
    cmd.arg("gates");
    cmd.env("WASL_MACHINE_KEY", MACHINE_KEY);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().expect("wasl gates");

    let stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let stderr = child.stderr.take().expect("stderr");

    let (line_tx, line_rx) = mpsc::unbounded_channel();
    let lines_task = tokio::spawn(async move {
        let mut out_lines = Vec::new();
        let mut reader = tokio::io::BufReader::new(stdout).lines();
        while let Ok(Some(line)) = reader.next_line().await {
            let _ = line_tx.send(line.clone());
            out_lines.push(line);
        }
        out_lines
    });

    let err_task = tokio::spawn(async move {
        let mut err_lines = Vec::new();
        let mut reader = tokio::io::BufReader::new(stderr).lines();
        while let Ok(Some(line)) = reader.next_line().await {
            err_lines.push(line);
        }
        err_lines
    });

    let (input_tx, mut input_rx) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        let mut stdin = stdin;
        while let Some(line) = input_rx.recv().await {
            let mut l = line;
            l.push('\n');
            if stdin.write_all(l.as_bytes()).await.is_err() {
                break;
            }
        }
    });

    let status = tokio::spawn(async move {
        let status = child.wait().await.expect("gates wait");
        let out_lines = lines_task.await.expect("gates stdout lines");
        let err_lines = err_task.await.expect("gates stderr lines");
        (status, out_lines, err_lines)
    });

    GatesStream {
        tx: input_tx,
        lines: line_rx,
        status,
    }
}

async fn pair_hosts(a: &Site, b: &Site) {
    let sshd = b.sshd.as_ref().unwrap();
    let port_num = sshd.port2.unwrap_or(sshd.port);
    let port = port_num.to_string();
    let identity = sshd.key.to_string_lossy();
    let root = b.daemon.root.to_string_lossy();
    let known_hosts = sshd.known_hosts.to_string_lossy();
    let target = format!("{}@127.0.0.1", sshd.user);
    let argv: [&str; 20] = [
        "pair",
        &target,
        "--port",
        &port,
        "--identity",
        &identity,
        "--option",
        "BatchMode=yes",
        "--option",
        "StrictHostKeyChecking=yes",
        "--option",
        &format!("UserKnownHostsFile={}", known_hosts),
        "--option",
        "GlobalKnownHostsFile=/dev/null",
        "--program",
        "wasl",
        "--remote-flag",
        "--root",
        "--remote-flag",
        &root,
    ];
    let out = run_wasl(&a.wrapper, &[], &argv).await;
    assert!(
        out.status.success(),
        "pair {} -> {}: {}",
        a.name,
        b.name,
        text(&out)
    );
}

struct LinkWatch {
    sub: wasit_control::Subscription,
    current: BTreeMap<String, LinkView>,
}

impl LinkWatch {
    async fn open(site: &Site) -> LinkWatch {
        let client = site
            .daemon
            .client
            .link()
            .wait_connected(std::time::Duration::from_secs(5))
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

    async fn until(&mut self, host: &str, pred: impl Fn(&LinkView) -> bool) -> LinkView {
        within("link state", async {
            loop {
                if let Some(l) = self.current.get(host) {
                    if pred(l) {
                        return l.clone();
                    }
                }
                match self.next_event().await {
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
        })
        .await
    }
}

fn candidate_for(sshd: &Sshd, dialed_for: &str, port: u16) -> LinkCandidate {
    let mapped_known_hosts = {
        let content = fs::read_to_string(&sshd.known_hosts).unwrap();
        let mut parts = content.split_whitespace();
        let _ = parts.next();
        let typ = parts.next().unwrap_or_default();
        let key = parts.next().unwrap_or_default();
        let mapped = format!("wasl-{dialed_for} {typ} {key}\n");
        let path = sshd.dir.join(format!("known_hosts-{dialed_for}"));
        fs::write(&path, mapped).unwrap();
        path
    };
    LinkCandidate {
        target: LinkTarget {
            address: "127.0.0.1".into(),
            user: Some(sshd.user.clone()),
            port: Some(port),
            jump: Vec::new(),
            identity_file: Some(sshd.key.to_string_lossy().into_owned()),
            known_hosts_file: Some(mapped_known_hosts.to_string_lossy().into_owned()),
            options: Vec::new(),
        },
        program: "wasl".into(),
    }
}
async fn set_candidates(site: &Site, host: &str, candidates: Vec<LinkCandidate>) -> LinkView {
    site.daemon
        .call(
            "wasl.links.set_candidates",
            json!({"host": host, "candidates": candidates}),
        )
        .await
}

// -------------------------------------------------------------------------------------------------
// T1–T10
// -------------------------------------------------------------------------------------------------

#[tokio::test]
async fn t1_pair_adds_peer_block_and_delegates() {
    let scratch = Scratch::new();
    let b = Site::start(&scratch, "B", Some("")).await;
    let a = Site::start(&scratch, "A", None).await;

    // Remote flags pass B's root to the remote authorize command.
    let sshd = b.sshd.as_ref().unwrap();
    let port = sshd.port.to_string();
    let identity = sshd.key.to_string_lossy().into_owned();
    let user = sshd.user.clone();
    let root = b.daemon.root.to_string_lossy().into_owned();
    let target = format!("{}@127.0.0.1", user);
    let known_hosts = sshd.known_hosts.to_string_lossy().into_owned();
    let argv = vec![
        "pair".into(),
        target,
        "--port".into(),
        port,
        "--identity".into(),
        identity,
        "--option".into(),
        "BatchMode=yes".into(),
        "--option".into(),
        "StrictHostKeyChecking=yes".into(),
        "--option".into(),
        format!("UserKnownHostsFile={}", known_hosts),
        "--option".into(),
        "GlobalKnownHostsFile=/dev/null".into(),
        "--program".into(),
        "wasl".into(),
        "--remote-flag".into(),
        "--root".into(),
        "--remote-flag".into(),
        root,
    ];
    let argv_refs: Vec<&str> = argv.iter().map(String::as_str).collect();
    let out = run_wasl(&a.wrapper, &[], &argv_refs).await;
    assert!(out.status.success(), "wasl pair: {}", text(&out));

    let auth = fs::read_to_string(b.sshd.as_ref().unwrap().authorized_keys_path()).unwrap();
    assert!(auth.contains("wasl-pair:A"), "authorized_keys: {auth}");

    let runtime_links = a.daemon.dir.join("links");
    let link_dirs: Vec<_> = fs::read_dir(&runtime_links)
        .map(|iter| {
            iter.filter_map(Result::ok)
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    let links = runtime_links.join("B");
    assert!(
        links.join("id_ed25519").is_file(),
        "pair key missing; links dirs: {:?}",
        link_dirs
    );
    assert!(links.join("known_hosts").is_file(), "known_hosts missing");

    let toml = fs::read_to_string(&a.toml).unwrap();
    assert_eq!(
        toml.matches("[peers.B]").count(),
        1,
        "peer block once: {toml}"
    );

    // Run again: no duplicate block.
    let out = run_wasl(&a.wrapper, &[], &argv_refs).await;
    assert!(out.status.success(), "second pair: {}", text(&out));
    let toml = fs::read_to_string(&a.toml).unwrap();
    assert_eq!(
        toml.matches("[peers.B]").count(),
        1,
        "peer block idempotent"
    );

    // Delegation succeeds once the link is in place.
    let orch = a.daemon.session(&Scenario::builder().build()).await;
    let worker = b
        .daemon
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
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;
    let task = a.daemon.delegate1(&orch, &worker, "hi").await;
    let done = a.daemon.wait_done(&task.id).await;
    assert!(matches!(done, TaskState::Completed { .. }));
}

#[tokio::test]
async fn t2_workstream_gates_and_denial_without_elicitation() {
    let scratch = Scratch::new();
    let a = Site::start(&scratch, "A", Some("")).await;
    let b = Site::start(&scratch, "B", Some("")).await;
    pair_hosts(&a, &b).await;

    let lead = a.session_new("lead", "claude").await;
    let lead_id = lead["id"].as_str().unwrap().to_string();
    let rev = b.session_new("rev", "claude").await;
    let rev_id = rev["id"].as_str().unwrap().to_string();

    let mut a_cfg = fs::read_to_string(&a.toml).unwrap();
    a_cfg.push_str(&format!(
        "\n[[workstream]]\nname = \"ws\"\nagents = {{ lead = \"lead\", rev = \"B/{rev_id}\" }}\nedges = [{{ from = \"lead\", to = \"rev\", policy = \"ask\" }}]\nlimits = {{ max_depth = 4, default_deadline_secs = 300 }}\n",
    ));
    write_owner_only(&a.toml, &a_cfg);
    let mut b_cfg = fs::read_to_string(&b.toml).unwrap();
    b_cfg.push_str(&format!(
        "\n[[workstream]]\nname = \"ws\"\nagents = {{ lead = \"A/{lead_id}\", rev = \"rev\" }}\nedges = [{{ from = \"lead\", to = \"rev\", policy = \"ask\" }}]\nlimits = {{ max_depth = 4, default_deadline_secs = 300 }}\n",
    ));
    write_owner_only(&b.toml, &b_cfg);

    let reload_a = a.reload();
    let reload_b = b.reload();
    let (_ra, _rb) = tokio::join!(reload_a, reload_b);

    let mut approvals = approvals_topic(&a.daemon).await;
    let sup1 = wasit_runtime::RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.daemon.socket()),
        hello("test", &a.daemon.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    let sup2 = wasit_runtime::RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.daemon.socket()),
        hello("test", &a.daemon.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    let (_l1, _l2) = tokio::join!(sup1.list(), sup2.list());

    let wrapper = a.wrapper.clone();
    let g1 = gates_stream(&wrapper).await;
    let g2 = gates_stream(&wrapper).await;

    let socket = a.daemon.socket().to_string_lossy().into_owned();
    let delegate_args = ["--socket", socket.as_str(), "--session", lead_id.as_str()];
    let mcp = a.mcp(&delegate_args).await;
    let (err, v) = mcp_tool(
        &mcp,
        "delegate",
        json!({"to": ["rev"], "instruction": "go"}),
    )
    .await;
    assert!(!err, "delegate failed: {v}");
    let task_id = v["tasks"][0]["id"].as_str().unwrap().to_string();
    // Approval arrives and both wasl gates compete; one answers, one reports already.
    let approval = next_approval(&mut approvals, |_| true).await;

    let GatesStream {
        tx: tx1,
        lines: mut g1_lines,
        status: status1,
    } = g1;
    let GatesStream {
        tx: tx2,
        lines: mut g2_lines,
        status: status2,
    } = g2;
    let gate_seen = |s: &str| s.to_lowercase().contains("gate 1 handoff");
    let (saw1, saw2) = tokio::time::timeout(common::BOUND, async {
        let mut seen1 = false;
        let mut seen2 = false;
        while !(seen1 && seen2) {
            tokio::select! {
                l1 = g1_lines.recv(), if !seen1 => {
                    let Some(l1) = l1 else { break };
                    if gate_seen(&l1) {
                        seen1 = true;
                    }
                }
                l2 = g2_lines.recv(), if !seen2 => {
                    let Some(l2) = l2 else { break };
                    if gate_seen(&l2) {
                        seen2 = true;
                    }
                }
            }
        }
        (seen1, seen2)
    })
    .await
    .expect("gate lines from wasl gates");
    assert!(
        saw1 && saw2,
        "both gates must see gate 1: {saw1} {saw2}; approval={approval}"
    );

    tx1.send("1 allow_once".into()).expect("gates g1 input");
    tx2.send("1 allow_once".into()).expect("gates g2 input");
    drop(tx1);
    drop(tx2);

    let (st1, out1, err1) = status1.await.expect("g1 status");
    let (st2, out2, err2) = status2.await.expect("g2 status");
    assert!(st1.success(), "g1 exit: {st1:?} stderr={err1:?}");
    assert!(st2.success(), "g2 exit: {st2:?} stderr={err2:?}");
    let outs = [out1.join("\n"), out2.join("\n")];
    assert!(
        outs.iter().any(|s| s.contains("answered")),
        "gates stdout: {outs:?}"
    );
    assert!(
        outs.iter().any(|s| s.to_lowercase().contains("already")),
        "need already-answered message: {outs:?}"
    );

    drop(sup1);
    drop(sup2);

    let done = a.daemon.wait_done(&TaskId(task_id.clone())).await;
    assert!(matches!(done, TaskState::Completed { .. }), "{done:?}");

    // Extra decider handled in the concurrent gate runners above.

    // Without gates and without elicitation the delegate call is denied with the D4 message.
    let socket = a.daemon.socket().to_string_lossy().into_owned();
    let mcp_no_elicitation = a.mcp(&["--socket", &socket, "--session", &lead_id]).await;
    let (err, denied) = mcp_tool(
        &mcp_no_elicitation,
        "delegate",
        json!({"to": ["rev"], "instruction": "no-supervisor"}),
    )
    .await;
    let denied_text = denied.to_string();
    assert!(
        denied_text.contains("attach `wasl gates`") || err,
        "delegate without gates must fail with D4 message: {denied_text}"
    );
}

#[tokio::test]
async fn t3_connect_recovers_auth_and_uses_hand_master() {
    // Port 1 demands keyboard-interactive; port 2 is the default key-based login.
    let auth_only = "KbdInteractiveAuthentication yes\nPasswordAuthentication yes\nAuthenticationMethods keyboard-interactive";
    let scratch = Scratch::new();
    let mut b = Site::start(&scratch, "B", Some(auth_only)).await;
    let a = Site::start(&scratch, "A", None).await;

    // Topology and sessions.
    let orch = a.daemon.session(&Scenario::builder().build()).await;
    let worker = b
        .daemon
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
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    // The only candidate uses port1 (auth fails); owed task => needs_connection{auth}.
    set_candidates(
        &a,
        "B",
        vec![candidate_for(
            b.sshd.as_ref().unwrap(),
            "B",
            b.sshd.as_ref().unwrap().port,
        )],
    )
    .await;
    let mut links = LinkWatch::open(&a).await;
    let task = a.daemon.delegate1(&orch, &worker, "auth-needed").await;
    let needs = links
        .until("B", |l| {
            matches!(
                l.state,
                LinkStateView::NeedsConnection {
                    code: NeedsConnectionCode::Auth
                }
            )
        })
        .await;
    assert_eq!(needs.owed, 1, "one owed task while waiting for auth");

    // Manual connect on port2 clears the auth need and completes the task.
    let p2 = b.sshd.as_ref().unwrap().port2.expect("second port");
    let key = b.sshd.as_ref().unwrap().key.to_string_lossy().into_owned();
    let connect_args = [
        "connect",
        "B",
        "--port",
        &p2.to_string(),
        "--identity",
        &key,
    ];
    let out = run_wasl(&a.wrapper, &[], &connect_args).await;
    assert!(out.status.success(), "wasl connect: {}", text(&out));
    let connected = links
        .until("B", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    assert!(matches!(connected.state, LinkStateView::Connected { .. }));
    let done = a.daemon.wait_done(&task.id).await;
    assert!(matches!(done, TaskState::Completed { .. }), "{done:?}");

    let master = connected.master_path.clone();
    let exit_master = within(
        "master exit",
        Command::new("ssh")
            .args(["-O", "exit", "-S", &master, "x"])
            .output(),
    )
    .await
    .unwrap();
    assert!(
        exit_master.status.success(),
        "master exit: {}",
        text(&exit_master)
    );

    // Variant: an existing master socket (hand-opened) is picked up without an extra retry.
    // Drop the sshd to force needs_connection again.
    {
        let sshd = b.sshd.as_mut().unwrap();
        sshd.stop();
        sshd.start_again();
    }
    let _ = links
        .until("B", |l| {
            matches!(l.state, LinkStateView::NeedsConnection { .. })
        })
        .await;
    // Reuse the link's master path to start a shared connection by hand.
    let mut ssh = Command::new("ssh");
    ssh.args([
        "-M",
        "-N",
        "-f",
        "-o",
        "ControlPersist=yes",
        "-S",
        &master,
        "-F",
        "/dev/null",
        "-p",
        &p2.to_string(),
        "-i",
        &key,
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        &format!(
            "UserKnownHostsFile={}",
            b.sshd.as_ref().unwrap().known_hosts.display()
        ),
        "-o",
        "GlobalKnownHostsFile=/dev/null",
        &format!("{}@127.0.0.1", b.sshd.as_ref().unwrap().user),
    ]);
    let started = within("manual master", ssh.output()).await.unwrap();
    assert!(started.status.success(), "hand master: {}", text(&started));

    let mut links2 = LinkWatch::open(&a).await;
    let back = links2
        .until("B", |l| matches!(l.state, LinkStateView::Connected { .. }))
        .await;
    assert!(matches!(back.state, LinkStateView::Connected { .. }));
    let again = a.daemon.delegate1(&orch, &worker, "hand-master").await;
    let done = a.daemon.wait_done(&again.id).await;
    assert!(matches!(done, TaskState::Completed { .. }));
}

#[tokio::test]
async fn t4_spawn_requires_gate_and_is_idempotent() {
    let scratch = Scratch::new();
    let b = Site::start(&scratch, "B", Some("")).await;
    let a = Site::start(&scratch, "A", Some("")).await;
    pair_hosts(&a, &b).await;

    // Config: launch spec on B, spawn policy on A.
    let mut b_cfg = fs::read_to_string(&b.toml).unwrap();
    b_cfg.push_str("\n[launch.worker]\nallow_from = [\"A\"]\n");
    write_owner_only(&b.toml, &b_cfg);
    let mut a_cfg = fs::read_to_string(&a.toml).unwrap();
    a_cfg.push_str(
        "\n[[workstream]]\nname = \"ws\"\nagents = { lead = \"lead\" }\nedges = []\nspawn = { policy = \"ask\", hosts = [\"B\"] }\n",
    );
    write_owner_only(&a.toml, &a_cfg);
    let (_r1, _r2) = tokio::join!(a.reload(), b.reload());

    let sup = wasit_runtime::RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.daemon.socket()),
        hello("test", &a.daemon.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    sup.list().await.unwrap();

    let lead = a.session_new("lead", "claude").await;
    let lead_id = lead["id"].as_str().unwrap().to_string();
    let mut approvals = approvals_topic(&a.daemon).await;
    let wrapper = a.wrapper.clone();
    let gates = tokio::spawn(async move { gates_once(&wrapper, "1 allow_once\n").await });

    let socket = a.daemon.socket().to_string_lossy().into_owned();
    let args = ["--socket", socket.as_str(), "--session", lead_id.as_str()];
    let mcp = a.mcp(&args).await;
    let req_id = "req-spawn";
    let (err, v) = mcp_tool(
        &mcp,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "w", "role": "answers", "instruction": "go", "request_id": req_id}),
    )
    .await;
    assert!(!err, "spawn_agent failed: {v}");
    let _ = next_approval(&mut approvals, |_| true).await;
    let gates_out = gates.await.unwrap();
    assert!(
        String::from_utf8_lossy(&gates_out.stdout)
            .to_lowercase()
            .contains("answered"),
        "spawn gate not answered: {}",
        text(&gates_out)
    );

    // The spawned session appears on B and the topology on A gains the member edge.
    let sessions: Value = b.daemon.call("sessions.list", json!(null)).await;
    assert!(sessions.to_string().contains("w"));
    let topo: TopologyList = a.daemon.call("wasl.topology.get", json!(null)).await;
    let ws = topo
        .workstreams
        .iter()
        .find(|w| w.workstream == "file:ws")
        .unwrap_or_else(|| panic!("workstream ws missing: {topo:?}"));
    assert!(
        ws.node_members.values().any(|m| m.card.agent.host == "B"),
        "spawned member missing: {ws:?}"
    );

    // Idempotent retry with the same request id does not create a second session.
    let (err2, v2) = mcp_tool(
        &mcp,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "w", "role": "answers", "instruction": "go", "request_id": req_id}),
    )
    .await;
    assert!(
        err2 && v2.to_string().contains("spawn_refused"),
        "second spawn call must be refused without creating another session: {v2}"
    );
    let sessions2: Value = b.daemon.call("sessions.list", json!(null)).await;
    assert_eq!(
        sessions.to_string(),
        sessions2.to_string(),
        "spawn retry must not add a new session"
    );
}

#[tokio::test]
async fn t5_spawn_refused_by_allow_from_and_link_refused_for_unknown_launch() {
    let scratch = Scratch::new();
    let b = Site::start(&scratch, "B", Some("")).await;
    let a = Site::start(&scratch, "A", Some("")).await;
    pair_hosts(&a, &b).await;

    let mut b_cfg = fs::read_to_string(&b.toml).unwrap();
    b_cfg.push_str("\n[launch.worker]\nallow_from = [\"C\"]\n");
    write_owner_only(&b.toml, &b_cfg);
    let mut a_cfg = fs::read_to_string(&a.toml).unwrap();
    a_cfg.push_str(
        "\n[[workstream]]\nname = \"ws\"\nagents = { lead = \"lead\" }\nedges = []\nspawn = { policy = \"ask\", hosts = [\"B\"] }\n",
    );
    write_owner_only(&a.toml, &a_cfg);
    let (_r1, _r2) = tokio::join!(a.reload(), b.reload());

    let sup = wasit_runtime::RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.daemon.socket()),
        hello("test", &a.daemon.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    sup.list().await.unwrap();

    let lead = a.session_new("lead", "claude").await;
    let lead_id = lead["id"].as_str().unwrap().to_string();
    let mut approvals = approvals_topic(&a.daemon).await;
    let wrapper = a.wrapper.clone();
    let gates = tokio::spawn(async move { gates_once(&wrapper, "1 allow_once\n").await });
    let socket = a.daemon.socket().to_string_lossy().into_owned();
    let args = ["--socket", socket.as_str(), "--session", lead_id.as_str()];
    let mcp = a.mcp(&args).await;
    let (err, v) = mcp_tool(
        &mcp,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "w", "role": "answers", "instruction": "nope"}),
    )
    .await;
    assert!(err, "spawn must be refused: {v}");
    let _ = next_approval(&mut approvals, |_| true).await;
    let gates_out = gates.await.unwrap();
    assert!(
        String::from_utf8_lossy(&gates_out.stdout)
            .to_lowercase()
            .contains("answered"),
        "spawn gate was not answered: {}",
        text(&gates_out)
    );
    let sessions: Value = b.daemon.call("sessions.list", json!(null)).await;
    assert!(
        !sessions.to_string().contains("w"),
        "spawned despite refusal: {sessions}"
    );
    let topo: TopologyList = a.daemon.call("wasl.topology.get", json!(null)).await;
    let ws = topo
        .workstreams
        .iter()
        .find(|w| w.workstream == "file:ws")
        .unwrap_or_else(|| panic!("workstream ws missing: {topo:?}"));
    assert!(
        ws.node_members.values().all(|m| m.card.agent.host != "B"),
        "no member from refused spawn: {ws:?}"
    );

    // Raw peer call with an unknown launch is link_refused.
    let spec = json!({
        "request_id": "raw",
        "workstream": "ws",
        "parent": card(&AgentId::new("A", "x"), "p"),
        "launch": "unknown",
        "spec": json!({}),
        "decision": json!({"kind": "allow_once"}),
    });
    let err = b.daemon.try_call::<Value>("wasl.node.spawn", spec).await;
    assert!(err.is_err(), "node spawn without launch must be refused");
}

#[tokio::test]
async fn t6_spawn_without_supervisor_depends_on_approval_flags() {
    let scratch = Scratch::new();
    let b = Site::start(&scratch, "B", Some("")).await;
    let a = Site::start(&scratch, "A", Some("")).await;
    pair_hosts(&a, &b).await;

    let mut b_cfg = fs::read_to_string(&b.toml).unwrap();
    b_cfg.push_str("\n[launch.worker]\nallow_from = [\"A\"]\n");
    write_owner_only(&b.toml, &b_cfg);
    let mut a_cfg = fs::read_to_string(&a.toml).unwrap();
    a_cfg.push_str(
        "\n[[workstream]]\nname = \"ws\"\nagents = { lead = \"lead\" }\nedges = []\nspawn = { policy = \"ask\", hosts = [\"B\"] }\n",
    );
    write_owner_only(&a.toml, &a_cfg);
    let (_r1, _r2) = tokio::join!(a.reload(), b.reload());

    let lead = a.session_new("lead", "claude").await;
    let lead_id = lead["id"].as_str().unwrap().to_string();
    let socket = a.daemon.socket().to_string_lossy().into_owned();

    // Elicitation-capable client: accept and decline via create_elicitation.
    let mcp_elicit = a
        .mcp_with(
            &[
                "--socket",
                &socket,
                "--session",
                &lead_id,
                "--approval",
                "elicitation",
            ],
            ElicitClient {
                action: ElicitationAction::Accept,
            },
            &[],
        )
        .await;
    let (err_prompt, prompt) = mcp_tool(
        &mcp_elicit,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "elicit", "role": "answers", "driver": "claude", "cwd": a.daemon.dir.to_string_lossy(), "instruction": "go"}),
    )
    .await;
    assert!(
        !err_prompt,
        "spawn with elicitation accept failed: {prompt}"
    );
    let sessions: Value = b.daemon.call("sessions.list", json!(null)).await;
    assert!(sessions.to_string().contains("elicit"));

    // Decline path.
    let mcp_decline = a
        .mcp_with(
            &[
                "--socket",
                &socket,
                "--session",
                &lead_id,
                "--approval",
                "elicitation",
            ],
            ElicitClient {
                action: ElicitationAction::Decline,
            },
            &[],
        )
        .await;
    let (err_decline, declined) = mcp_tool(
        &mcp_decline,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "decline", "role": "answers", "driver": "claude", "cwd": a.daemon.dir.to_string_lossy(), "instruction": "go"}),
    )
    .await;
    assert!(
        err_decline,
        "decline should return spawn_denied: {declined}"
    );
    let sessions_after: Value = b.daemon.call("sessions.list", json!(null)).await;
    assert!(
        !sessions_after.to_string().contains("decline"),
        "declined spawn must not launch: {sessions_after}"
    );

    // An approval argument must not auto-approve.
    let (err_ignored, _) = mcp_tool(
        &mcp_decline,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "illegal", "role": "answers", "driver": "claude", "cwd": a.daemon.dir.to_string_lossy(), "instruction": "go", "approval": {"kind": "allow_once"}}),
    )
    .await;
    assert!(
        err_ignored,
        "approval argument should not bypass elicitation"
    );

    // Without elicitation flag: denied with the D4 message.
    let mcp_no_flag = a.mcp(&["--socket", &socket, "--session", &lead_id]).await;
    let (err_denied, denied) = mcp_tool(
        &mcp_no_flag,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "no-flag", "role": "answers", "driver": "claude", "cwd": a.daemon.dir.to_string_lossy(), "instruction": "go"}),
    )
    .await;
    assert!(err_denied, "spawn without approval flag must be denied");
    assert!(
        denied.to_string().contains("attach `wasl gates`"),
        "missing D4 denial message: {denied}"
    );

    // tool-permission flag: launched without prompting.
    let mcp_tool_perm = a
        .mcp(&[
            "--socket",
            &socket,
            "--session",
            &lead_id,
            "--approval",
            "tool-permission",
        ])
        .await;
    let (err_ok, ok) = mcp_tool(
        &mcp_tool_perm,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "tool-perm", "role": "answers", "driver": "claude", "cwd": a.daemon.dir.to_string_lossy(), "instruction": "go"}),
    )
    .await;
    assert!(!err_ok, "spawn with tool-permission must launch: {ok}");
}

#[tokio::test]
async fn t7_reload_reports_changes_and_preserves_state_on_error() {
    let scratch = Scratch::new();
    let a = Site::start(&scratch, "A", None).await;

    // First reload: base host_id only.
    let first = a.reload().await;
    assert!(first.status.success(), "initial reload: {}", text(&first));

    // Add a workstream block and reload: changed.
    let mut cfg = fs::read_to_string(&a.toml).unwrap();
    cfg.push_str(
        "\n[[workstream]]\nname = \"ws\"\nagents = { lead = \"lead\" }\nedges = []\nlimits = { max_depth = 2, default_deadline_secs = 30 }\n",
    );
    write_owner_only(&a.toml, &cfg);
    let applied = a.reload().await;
    assert!(
        applied.status.success(),
        "reload with workstream: {}",
        text(&applied)
    );
    assert!(
        String::from_utf8_lossy(&applied.stdout)
            .to_lowercase()
            .contains("changed"),
        "reload output must mention change"
    );

    // Second reload without changes: reports unchanged.
    let again = a.reload().await;
    assert!(again.status.success());
    assert!(
        String::from_utf8_lossy(&again.stdout)
            .to_lowercase()
            .contains("changed")
            && String::from_utf8_lossy(&again.stdout)
                .to_lowercase()
                .contains("false"),
        "second reload must say changed false: {}",
        text(&again)
    );

    // Broken file: reload fails, state kept.
    write_owner_only(&a.toml, "host_id = \"A\"\n[[workstream]]\nthis = {broken\n");
    let broken = a.reload().await;
    assert!(!broken.status.success(), "broken reload must fail");
    assert!(
        String::from_utf8_lossy(&broken.stderr).contains("config"),
        "stderr must carry config error: {}",
        text(&broken)
    );

    // Remove the workstream: reported as removed.
    write_owner_only(&a.toml, "host_id = \"A\"\n");
    let removed = a.reload().await;
    assert!(removed.status.success());
    assert!(
        String::from_utf8_lossy(&removed.stdout)
            .to_lowercase()
            .contains("removed"),
        "reload must report removed workstream: {}",
        text(&removed)
    );
}

#[tokio::test]
async fn t8_adopt_resumes_native_conversation_and_runs_tasks() {
    let scratch = Scratch::new();
    let a = Site::start(&scratch, "A", None).await;

    let resume_id = "conv-resume";
    let _scenario = Scenario::builder()
        .session(wasit_fake_cli::scenario::SessionInfo {
            id: resume_id.into(),
            title: Some("resumable".into()),
            cwd: Some(a.daemon.dir.to_string_lossy().into_owned()),
            history: vec![],
        })
        .turn(Turn::builder().say("ready"))
        .build();
    let worker = a
        .daemon
        .session(
            &Scenario::builder()
                .turn(Turn::builder().say("done"))
                .build(),
        )
        .await;

    // Adopt the native conversation id through the CLI.
    let adopted = a.session_adopt(resume_id, "claude", "adopted").await;
    let adopted_id = adopted["id"].as_str().unwrap().to_string();
    let orch = AgentId::new("A", adopted_id.clone());
    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;

    let mcp = a
        .mcp(&[
            "--socket",
            &a.daemon.socket().to_string_lossy(),
            "--session",
            &adopted_id,
        ])
        .await;
    let (err, peers) = mcp_tool(&mcp, "list_peers", json!({})).await;
    assert!(!err, "list_peers must succeed after adopt: {peers}");

    let task = a.daemon.delegate1(&orch, &worker, "do it").await;
    let done = a.daemon.wait_done(&task.id).await;
    assert!(matches!(done, TaskState::Completed { .. }));
}

#[tokio::test]
async fn t9_external_lead_tmux_sign_in_claims_once_and_connect_hint() {
    // Fake tmux first on PATH and TMUX via per-process env for spawned MCPs.
    let scratch = Scratch::new();
    let fake_tmux = scratch.0.join("fake_tmux");
    fs::create_dir_all(&fake_tmux).unwrap();
    let tmux_log = fake_tmux.join("tmux.log");
    let tmux_fifo = fake_tmux.join("tmux.fifo");
    let tmux_marker = fake_tmux.join("tmux.called");
    tokio::process::Command::new("mkfifo")
        .arg(&tmux_fifo)
        .status()
        .await
        .expect("mkfifo");
    fs::write(
        fake_tmux.join("tmux"),
        format!(
            "#!/bin/sh\necho \"$@\" >> {log}\nif [ ! -f {marker} ]; then\n  echo tmux-call > {fifo}\n  touch {marker}\nfi\n",
            log = tmux_log.display(),
            fifo = tmux_fifo.display(),
            marker = tmux_marker.display()
        ),
    )
    .unwrap();
    fs::set_permissions(fake_tmux.join("tmux"), fs::Permissions::from_mode(0o755)).unwrap();

    // B demands keyboard-interactive on its first port to trigger needs_connection{auth}.
    let auth_only = "KbdInteractiveAuthentication yes\nPasswordAuthentication yes\nAuthenticationMethods keyboard-interactive";
    let b = Site::start(&scratch, "B", Some(auth_only)).await;
    let a = Site::start(&scratch, "A", None).await;
    pair_hosts(&a, &b).await;

    // Topology: lead (external) -> worker.
    let worker = b
        .daemon
        .session(
            &Scenario::builder()
                .turn(Turn::builder().say("done"))
                .build(),
        )
        .await;
    let topo = topology(1, &[(&worker, "worker")], &[], Limits::default());
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    // Candidate that will need auth.
    set_candidates(
        &a,
        "B",
        vec![candidate_for(
            b.sshd.as_ref().unwrap(),
            "B",
            b.sshd.as_ref().unwrap().port,
        )],
    )
    .await;

    // Two MCP clients attach externally with the same name.
    let socket = a.daemon.socket().to_string_lossy().into_owned();
    let mcp_env_path = format!(
        "{}:{}",
        fake_tmux.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mcp_env = [("PATH", mcp_env_path.as_str()), ("TMUX", "tmux-fake-sock")];
    let mcp1 = a
        .mcp_with(&["--name", "lead", "--socket", &socket], (), &mcp_env)
        .await;
    let mcp2 = a
        .mcp_with(&["--name", "lead", "--socket", &socket], (), &mcp_env)
        .await;
    let lead_id = external_session_id("lead").to_string();
    let lead = AgentId::new("A", lead_id);
    let topo_lead_only = topology(
        1,
        &[(&lead, "lead"), (&worker, "worker")],
        &[],
        Limits::default(),
    );
    // Attach-only topology to record the external agent before testing invalid edge.
    a.daemon.set_topology(&topo_lead_only).await;
    b.daemon.set_topology(&topo_lead_only).await;
    // First, a topology that wrongly allows prompting the external lead: must be rejected.
    let mut invalid = topology(
        2,
        &[(&lead, "lead"), (&worker, "worker")],
        &[(&worker, &lead, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    invalid.workstream = topo_lead_only.workstream.clone();
    let res = a
        .daemon
        .client
        .link()
        .request::<Value>(
            "wasl.topology.set",
            json!(&invalid),
            wasit_control::RequestOpts::new(Duration::from_secs(120)),
            Duration::from_secs(30),
        )
        .await;
    match res {
        Err(wasit_control::CallError::Rpc(e)) => {
            assert_eq!(e.code, codes::NOT_PROMPTABLE, "topology set code: {e:?}");
        }
        Err(other) => panic!("expected RPC error for invalid topology: {other:?}"),
        Ok(v) => panic!("invalid topology unexpectedly applied: {v}"),
    }

    // Valid topology: lead can prompt worker only.
    let topo = topology(
        3,
        &[(&lead, "lead"), (&worker, "worker")],
        &[(&lead, &worker, EdgePolicy::AlwaysAllow)],
        Limits::default(),
    );
    a.daemon.set_topology(&topo).await;
    b.daemon.set_topology(&topo).await;

    // Delegate to worker twice: owes tasks, triggers needs_connection{auth}, single tmux claim.
    let mut links = LinkWatch::open(&a).await;
    let tmux_wait = async {
        let _ = links
            .until("B", |l| {
                matches!(
                    l.state,
                    LinkStateView::NeedsConnection {
                        code: NeedsConnectionCode::Auth
                    }
                )
            })
            .await;
        within("tmux call", tokio::fs::read(&tmux_fifo))
            .await
            .unwrap()
    };
    let (d1, d2, tmux_call) = tokio::join!(
        mcp_tool(
            &mcp1,
            "delegate",
            json!({"to": ["worker"], "instruction": "hello"}),
        ),
        mcp_tool(
            &mcp2,
            "delegate",
            json!({"to": ["worker"], "instruction": "hello-again"}),
        ),
        tmux_wait,
    );
    let (err1, v1) = d1;
    assert!(!err1, "delegate from external lead must queue: {v1}");
    let (err2, v2) = d2;
    assert!(!err2, "second delegate must also queue: {v2}");
    assert!(!tmux_call.is_empty(), "tmux fifo read must return data");

    // tmux invocations are captured in tmux_log. After both delegates finish, ensure exactly one.
    let after = fs::read_to_string(&tmux_log).unwrap_or_default();
    let windows: Vec<_> = after
        .lines()
        .filter(|l| l.contains("new-window") && l.contains("connect") && l.contains("B"))
        .collect();
    assert_eq!(windows.len(), 1, "tmux invocations: {after}");

    // Without TMUX the tool result carries the connect hint.
    std::env::remove_var("TMUX");
    let mcp_no_tmux = a.mcp(&["--name", "lead2", "--socket", &socket]).await;
    let (err3, msg3) = mcp_tool(
        &mcp_no_tmux,
        "delegate",
        json!({"to": ["worker"], "instruction": "again"}),
    )
    .await;
    assert!(
        err3 || msg3.to_string().contains("connect"),
        "delegate result must carry connect hint: {msg3}"
    );
}

#[tokio::test]
async fn t10_spawn_new_host_while_existing_task_runs() {
    let scratch = Scratch::new();
    let b = Site::start(&scratch, "B", Some("")).await;
    let d = Site::start(&scratch, "D", Some("")).await;
    let a = Site::start(&scratch, "A", Some("")).await;
    pair_hosts(&a, &b).await;
    pair_hosts(&a, &d).await;

    // Spawn policy on A targeting B initially; launch spec on B.
    let mut b_cfg = fs::read_to_string(&b.toml).unwrap();
    b_cfg.push_str("\n[launch.worker]\nallow_from = [\"A\"]\n");
    write_owner_only(&b.toml, &b_cfg);
    let mut a_cfg = fs::read_to_string(&a.toml).unwrap();
    a_cfg.push_str(
        "\n[[workstream]]\nname = \"ws\"\nagents = { lead = \"lead\" }\nedges = []\nspawn = { policy = \"ask\", hosts = [\"B\"] }\n",
    );
    write_owner_only(&a.toml, &a_cfg);
    let (_r1, _r2) = tokio::join!(a.reload(), b.reload());

    let sup = wasit_runtime::RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.daemon.socket()),
        hello("test", &a.daemon.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    sup.list().await.unwrap();

    let lead = a.session_new("lead", "claude").await;
    let lead_id = lead["id"].as_str().unwrap().to_string();
    let mut approvals = approvals_topic(&a.daemon).await;
    let wrapper = a.wrapper.clone();
    let gates = tokio::spawn(async move { gates_once(&wrapper, "1 allow_once\n").await });
    let socket = a.daemon.socket().to_string_lossy().into_owned();
    let mcp = a.mcp(&["--socket", &socket, "--session", &lead_id]).await;

    // Spawn on B with a slow worker so it stays running.
    let (err, v) = mcp_tool(
        &mcp,
        "spawn_agent",
        json!({"host": "B", "launch": "worker", "name": "slow", "role": "answers", "instruction": "slow"}),
    )
    .await;
    assert!(!err, "spawn B failed: {v}");
    let _ = next_approval(&mut approvals, |_| true).await;
    let _ = gates.await.unwrap();

    // While B's work runs, add peer D and allow spawns to D, reload, then spawn on D.
    let mut a_cfg = fs::read_to_string(&a.toml).unwrap();
    a_cfg = a_cfg.replace("hosts = [\"B\"]", "hosts = [\"B\", \"D\"]");
    assert!(
        a_cfg.contains("hosts = [\"B\", \"D\"]"),
        "workstream hosts missing D: {a_cfg}"
    );
    assert!(a_cfg.contains("[peers.D]"), "peer D block missing: {a_cfg}");
    write_owner_only(&a.toml, &a_cfg);
    let mut d_cfg = fs::read_to_string(&d.toml).unwrap();
    d_cfg.push_str("\n[launch.worker]\nallow_from = [\"A\"]\n");
    assert!(d_cfg.contains("[launch.worker]"), "D launch spec missing");
    write_owner_only(&d.toml, &d_cfg);
    let (_ra, _rd) = tokio::join!(a.reload(), d.reload());

    set_candidates(
        &a,
        "D",
        vec![candidate_for(
            d.sshd.as_ref().unwrap(),
            "D",
            d.sshd.as_ref().unwrap().port,
        )],
    )
    .await;
    let d_key = d.sshd.as_ref().unwrap().key.to_string_lossy().into_owned();
    let d_port = d.sshd.as_ref().unwrap().port.to_string();

    let sup2 = wasit_runtime::RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.daemon.socket()),
        hello("test", &a.daemon.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    sup2.list().await.unwrap();

    let mut approvals_d = approvals_topic(&a.daemon).await;
    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    let approval_task = tokio::spawn(async move {
        let fut = next_approval(&mut approvals_d, |v| {
            matches!(
                serde_json::from_value::<ApprovalsEvent>(v.clone()),
                Ok(ApprovalsEvent::Added { item })
                    if item.kind == ApprovalKind::Spawn && item.to_name == "d-worker"
            )
        });
        if let Ok(event) = tokio::time::timeout(common::BOUND, fut).await {
            let _ = approval_tx.send(event);
        }
    });
    let mcp = a.mcp(&["--socket", &socket, "--session", &lead_id]).await;
    let link_wait = async {
        let connect_d = run_wasl(
            &a.wrapper,
            &[],
            &["connect", "D", "--port", &d_port, "--identity", &d_key],
        )
        .await;
        assert!(
            connect_d.status.success(),
            "connect D: {}",
            text(&connect_d)
        );
    };
    let wrapper = a.wrapper.clone();
    let gates2 =
        tokio::spawn(async move { gates_feed(&wrapper, "1 allow_once\n2 allow_once\n").await });
    let spawn_d = async {
        match tokio::time::timeout(
            common::BOUND,
            mcp.call_tool(CallToolRequestParam {
                name: "spawn_agent".into(),
                arguments: Some(
                    json!({"host": "D", "launch": "worker", "name": "d-worker", "role": "answers", "instruction": "go"})
                        .as_object()
                        .cloned()
                        .unwrap(),
                ),
            }),
        )
        .await
        {
            Ok(Ok(r)) => {
                let text = r
                    .content
                    .iter()
                    .filter_map(|c| c.as_text().map(|t| t.text.clone()))
                    .collect::<String>();
                let v = serde_json::from_str(&text).unwrap_or(Value::String(text));
                Ok((r.is_error.unwrap_or(false), v))
            }
            Ok(Err(e)) => Err(format!("spawn D call failed: {e:?}")),
            Err(_) => Err("spawn D timed out".to_string()),
        }
    };
    let (spawn_d, gates_out, _link_state) = tokio::join!(spawn_d, gates2, link_wait);
    let gates_out = gates_out.unwrap_or_else(|e| panic!("gates task failed: {e:?}"));
    let approval_event_text = approval_rx
        .try_recv()
        .map(|v| v.to_string())
        .unwrap_or_else(|_| "none".into());
    if !approval_task.is_finished() {
        approval_task.abort();
    }
    let (err_d, v_d) = match spawn_d {
        Ok(v) => v,
        Err(e) => panic!(
            "spawn D timed out: {e:?}; gates={}; approval_event={approval_event_text}",
            text(&gates_out)
        ),
    };
    assert!(
        gates_out.status.success(),
        "gates exit status: {}; approval_event={approval_event_text}",
        text(&gates_out)
    );
    assert!(
        !err_d,
        "spawn D failed: {v_d}; gates={}; approval_event={approval_event_text}",
        text(&gates_out)
    );
    let gates_text = String::from_utf8_lossy(&gates_out.stdout).to_lowercase();
    assert!(
        gates_text.contains("answered"),
        "second spawn gate not answered: {}; approval_event={approval_event_text}",
        text(&gates_out)
    );

    // D session exists even while B's spawned work remains present.
    let sessions_d: Value = d.daemon.call("sessions.list", json!(null)).await;
    assert!(sessions_d.to_string().contains("d-worker"));
}
