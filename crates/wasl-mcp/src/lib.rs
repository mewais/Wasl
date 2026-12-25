//! wasl-mcp — the stdio MCP server an agent CLI launches to talk to other agents.
//!
//! It is a thin client of the local daemon's Wasl node: every tool is one `wasl.*` request over
//! the daemon's control socket (a supervised connection: a daemon restart mid-call reconnects
//! and read-only calls such as `task_wait` resume). The session it speaks for is fixed at
//! injection time ([`mcp_server_config`]).
//!
//! Tools: `list_peers`, `delegate`, `task_status`, `task_wait`, `task_cancel`, `consult`,
//! `message`, `spawn_agent`, `dismiss_agent`. Results are compact JSON.
//!
//! Handoff approval normally happens on the sending session as a gate the supervisor shows.
//! Without a supervisor the node holds the approval itself — a task `pending_approval` via
//! `elicitation`, a spawn answered `spawn_needs_approval` — and this server answers it as its
//! [`ApprovalMode`] says (see [`approval`]), then reports the answer (`wasl.task.decide`,
//! `wasl.spawn.decide`).
//!
//! Two ways to speak: for a session the daemon runs (`--session`, injected at launch), or as an
//! *external* agent (`--name`): a plain CLI session attached under a name
//! (`wasl.external.attach`); the same name is always the same agent.
//!
//! It also follows the daemon's links and helps the user sign in to hosts that need it (see
//! [`signin`]).

#![forbid(unsafe_code)]

mod approval;
mod signin;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolResult, Content, Implementation, ProtocolVersion, ServerCapabilities, ServerInfo,
};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{
    tool, tool_handler, tool_router, ErrorData as McpError, Peer, RoleServer, ServerHandler,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use wasit_control::{
    connector, local_endpoint, CallError, ClientId, ClientOptions, ControlClient, Hello,
    RequestOpts, Supervised, SupervisedOptions,
};
use wasit_core::{McpServerConfig, McpTransport};
use wasit_diag::Ident;
use wasl_proto::diag::{emit, foreign, task as task_ident, WaslEvent};
use wasl_proto::{
    codes, methods, ApprovalVia, CancelRequest, DecideAck, DecideReply, DecideRequest,
    DelegateReply, DelegateRequest, DismissReply, DismissRequest, ExternalAttach, ExternalAttached,
    HandoffDecision, MessageRequest, PeerList, PeersRequest, SpawnCancel, SpawnDecide,
    SpawnDecision, SpawnPlan, SpawnReply, SpawnRequest, SpawnSpec, Spawnable, TaskBrief, TaskId,
    TaskMode, TaskState, TaskStates, WaitRequest,
};

use approval::Verdict;
pub use approval::{ApprovalMode, NO_APPROVER};
use signin::SignIn;

/// Name of the MCP server as agents see it (tools appear as `mcp__wasl__…` in claude).
pub const SERVER_NAME: &str = "wasl";

const BUILD: &str = concat!("wasl-mcp/", env!("CARGO_PKG_VERSION"));
/// How long a call waits for the daemon to come (back) up.
const WAIT_CONNECTED: Duration = Duration::from_secs(30);
const DEADLINE: Duration = Duration::from_secs(30);
const DEFAULT_WAIT_SECS: u64 = 120;
const MAX_WAIT_SECS: u64 = 600;
/// How long `spawn_agent` waits for the human's decision.
const SPAWN_DEADLINE: Duration = Duration::from_secs(24 * 3600);

/// Whom the server speaks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Speaker {
    /// A session the daemon runs (`--session <id>`).
    Session(String),
    /// An external agent of this name (`--name <name>`), attached at start.
    External(String),
}

/// Where the server connects, whom it speaks for, and how it answers approvals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpArgs {
    /// The daemon's socket path (on Windows the path its named pipe is derived from). `None`:
    /// not given; [`run_with`]'s `ensure` finds (or starts) the daemon.
    pub socket: Option<PathBuf>,
    pub speaker: Speaker,
    /// `--approval`; `None` = elicitation when the client supports it, else deny.
    pub approval: Option<ApprovalMode>,
    /// This installation's client id, carried in the hello (not a flag: the binary that runs
    /// the front-end knows where it is kept).
    pub client: Option<ClientId>,
    /// `--root` / `--run-dir`: where the daemon lives when it is not at the default root.
    pub location: DaemonLocation,
}

/// Where the daemon lives (`--root`, `--run-dir`; `None` = the default).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DaemonLocation {
    pub root: Option<PathBuf>,
    pub run_dir: Option<PathBuf>,
}

impl McpArgs {
    /// The flags that make another command of this binary (`connect`) reach the same daemon:
    /// the location flags this server was given and the socket it uses when one was given (as
    /// a flag or `WASL_SOCKET`; a user running the printed command may lack that variable).
    pub fn daemon_flags(&self) -> Vec<String> {
        [
            ("--root", &self.location.root),
            ("--run-dir", &self.location.run_dir),
            ("--socket", &self.socket),
        ]
        .into_iter()
        .filter_map(|(flag, p)| p.as_ref().map(|p| (flag, p)))
        .flat_map(|(flag, p)| [flag.to_string(), p.to_string_lossy().into_owned()])
        .collect()
    }
}

impl McpArgs {
    /// `[--socket <path>] [--root <dir>] [--run-dir <dir>] (--session <id> | --name <agent>) [--approval elicitation|
    /// tool-permission]`; falls back to `WASL_SOCKET` / `WASL_SESSION`.
    pub fn parse(args: &[String]) -> Result<McpArgs, String> {
        let mut socket = std::env::var_os("WASL_SOCKET").map(PathBuf::from);
        let mut session = None;
        let mut name = None;
        let mut approval = None;
        let mut location = DaemonLocation::default();
        let mut it = args.iter();
        while let Some(a) = it.next() {
            let mut val = || it.next().cloned().ok_or(format!("{a} needs a value"));
            match a.as_str() {
                "--socket" => socket = Some(PathBuf::from(val()?)),
                "--root" => location.root = Some(PathBuf::from(val()?)),
                "--run-dir" => location.run_dir = Some(PathBuf::from(val()?)),
                "--session" => session = Some(val()?),
                "--name" => name = Some(val()?),
                "--approval" => approval = Some(ApprovalMode::parse(&val()?)?),
                other => return Err(format!("unknown option {other}")),
            }
        }
        let speaker = match (session, name) {
            (Some(_), Some(_)) => return Err("give --session or --name, not both".into()),
            (Some(s), None) => Speaker::Session(s),
            (None, Some(n)) if n.trim().is_empty() => {
                return Err("--name needs a non-empty agent name".into())
            }
            (None, Some(n)) => Speaker::External(n),
            (None, None) => match std::env::var("WASL_SESSION") {
                Ok(s) => Speaker::Session(s),
                Err(_) => {
                    return Err(
                        "--session <id> (or WASL_SESSION), or --name <agent>, is required".into(),
                    )
                }
            },
        };
        Ok(McpArgs {
            socket,
            speaker,
            approval,
            client: None,
            location,
        })
    }
}

/// Finds or starts the local daemon at the given location; resolves to its socket path (for
/// `--name` without `--socket`: an external agent needs no daemon running beforehand).
pub type EnsureDaemon = Box<
    dyn FnOnce(DaemonLocation) -> Pin<Box<dyn Future<Output = Result<PathBuf, String>> + Send>>
        + Send,
>;

/// The MCP server item that injects this server into a session's launch config
/// (`AgentConfig::mcp_servers`). `program` + `prefix` is how to start it (e.g. the daemon
/// binary and `["mcp"]`).
pub fn mcp_server_config(
    program: &Path,
    prefix: &[String],
    socket: &Path,
    session: &str,
) -> McpServerConfig {
    let mut args: Vec<String> = prefix.to_vec();
    args.extend([
        "--socket".to_string(),
        socket.to_string_lossy().into_owned(),
        "--session".to_string(),
        session.to_string(),
    ]);
    McpServerConfig {
        name: SERVER_NAME.into(),
        transport: McpTransport::Stdio {
            command: program.to_string_lossy().into_owned(),
            args,
            env: Default::default(),
        },
        // Wasl gates handoffs itself; the CLI's own prompt for these tools is redundant.
        trusted: true,
        waits_for_user: true,
    }
}

// ── tool arguments ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, JsonSchema, Default)]
pub struct NoArgs {}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct DelegateArgs {
    /// Peer names or ids from list_peers (one or many).
    pub to: Vec<String>,
    /// What the peer should do; self-contained (the peer does not see your conversation).
    pub instruction: String,
    /// "command" (do the work; default) or "consult" (answer only, change nothing).
    #[serde(default)]
    pub mode: Option<String>,
    /// Give up after this many seconds (default: the workstream's; never later than the
    /// deadline of the task you are working on, which a delegated task inherits).
    #[serde(default)]
    pub deadline_secs: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct IdsArgs {
    /// Task ids returned by delegate.
    pub ids: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct WaitArgs {
    /// Task ids returned by delegate.
    pub ids: Vec<String>,
    /// Max seconds to wait (default 120, max 600).
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// Return as soon as any one task finishes.
    #[serde(default)]
    pub any: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct CancelArgs {
    pub id: String,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ConsultArgs {
    /// Peer names or ids from list_peers.
    pub to: Vec<String>,
    /// The question; self-contained.
    pub question: String,
    /// Max seconds to wait for the answers (default 120, max 600).
    #[serde(default)]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct MessageArgs {
    /// Peer names or ids from list_peers.
    pub to: Vec<String>,
    pub text: String,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct SpawnArgs {
    /// Name for the new agent (unique in your workstream); you address it by this name.
    pub name: String,
    /// What this worker is for, in one sentence (shown to the human who approves).
    pub role: String,
    /// Agent CLI; one of the drivers list_peers shows under spawnable (default: yours).
    #[serde(default)]
    pub driver: Option<String>,
    /// Host name from spawnable (default: your host).
    #[serde(default)]
    pub host: Option<String>,
    /// Model (default: the CLI's).
    #[serde(default)]
    pub model: Option<String>,
    /// Working directory (default: yours; required on another host).
    #[serde(default)]
    pub cwd: Option<String>,
    /// The CLI's mode for the worker (as the CLI names it).
    #[serde(default)]
    pub mode: Option<String>,
    /// First task; delegated at once, its task id returned (then use task_wait).
    #[serde(default)]
    pub instruction: Option<String>,
    /// Seconds the first task may take (default: the workstream's).
    #[serde(default)]
    pub deadline_secs: Option<u64>,
    /// Launch spec name on another host (spawning there starts the worker from it).
    #[serde(default)]
    pub launch: Option<String>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct DismissArgs {
    /// Name or id of an agent you spawned.
    pub peer: String,
}

// ── compact results ─────────────────────────────────────────────────────────

/// A task as an agent sees it.
#[derive(Debug, Serialize)]
struct TaskOut {
    id: String,
    to: String,
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    progress: Option<Value>,
}

fn task_out(b: &TaskBrief) -> TaskOut {
    let to = if b.to_name.is_empty() {
        b.to.to_string()
    } else {
        b.to_name.clone()
    };
    let (result, error, progress) = match &b.state {
        TaskState::Completed { result } => (Some(result.summary.clone()), None, None),
        TaskState::Failed { error } => (None, Some(error.clone()), None),
        TaskState::Cancelled { reason } | TaskState::Denied { reason } => {
            (None, Some(reason.clone()), None)
        }
        TaskState::Expired => (None, Some("deadline passed".into()), None),
        TaskState::Running { progress }
            if progress.tool_calls > 0 || progress.last_text.is_some() =>
        {
            (None, None, serde_json::to_value(progress).ok())
        }
        _ => (None, None, None),
    };
    TaskOut {
        id: b.id.to_string(),
        to,
        state: b.state.name(),
        result,
        error,
        progress,
    }
}

fn json_result(v: Value) -> CallToolResult {
    CallToolResult::success(vec![Content::text(v.to_string())])
}

/// A failed tool call. A daemon refusal carries its wasl error code twice, so a caller can
/// match it without parsing prose: as the text's `<code>: ` prefix (the CLI's format) and in
/// the structured content `{"code", "message"}`.
fn tool_error(f: impl Into<Failure>) -> CallToolResult {
    let f = f.into();
    let mut r = CallToolResult::error(vec![Content::text(f.to_string())]);
    if let Some(code) = f.code {
        r.structured_content = Some(json!({ "code": code, "message": f.message }));
    }
    r
}

fn ids(v: &[String]) -> Vec<TaskId> {
    v.iter().map(|s| TaskId(s.clone())).collect()
}

fn wait_secs(t: Option<u64>) -> u64 {
    t.unwrap_or(DEFAULT_WAIT_SECS).clamp(1, MAX_WAIT_SECS)
}

// ── the server ──────────────────────────────────────────────────────────────

/// The MCP handler.
#[derive(Clone)]
pub struct WaslMcp {
    link: Supervised,
    session: String,
    approval: Option<ApprovalMode>,
    signin: SignIn,
    tool_router: ToolRouter<Self>,
}

/// The connection to the daemon at `socket` (made lazily and re-made after a daemon restart).
fn daemon_link(socket: &Path, client: Option<&ClientId>) -> Supervised {
    let endpoint = local_endpoint(socket);
    // The daemon admits only clients that speak its daemon protocol (`CLIENT_FEATURE`).
    let mut hello = Hello::new(BUILD, "wasl-mcp", "wasl-mcp")
        .with_features([wasl_proto::daemon::CLIENT_FEATURE]);
    if let Some(c) = client {
        hello = hello.with_client(c.clone());
    }
    Supervised::spawn(
        connector(move || {
            let endpoint = endpoint.clone();
            let opts = ClientOptions::new(hello.clone());
            async move { ControlClient::connect_endpoint(&endpoint, opts).await }
        }),
        SupervisedOptions::default(),
    )
}

/// A failed `wasl.*` request: the daemon's error code (when it answered) and its data.
#[derive(Debug)]
struct Failure {
    code: Option<String>,
    message: String,
    data: Option<Value>,
}

/// `<code>: <message>` (the CLI's format), or the message alone without a code.
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.code {
            Some(code) => write!(f, "{code}: {}", self.message),
            None => f.write_str(&self.message),
        }
    }
}

impl From<String> for Failure {
    fn from(message: String) -> Failure {
        Failure::plain(message)
    }
}

impl From<&str> for Failure {
    fn from(message: &str) -> Failure {
        Failure::plain(message)
    }
}

impl Failure {
    fn plain(message: impl Into<String>) -> Failure {
        Failure {
            code: None,
            message: message.into(),
            data: None,
        }
    }
}

impl WaslMcp {
    /// A handler for `args` talking to the daemon at `socket`: for an external agent, attached
    /// first. Must run within a Tokio runtime.
    pub async fn connect(args: &McpArgs, socket: &Path) -> Result<Self, String> {
        let link = daemon_link(socket, args.client.as_ref());
        let exe = std::env::current_exe()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| "wasl".into());
        let tmux = std::env::var_os("TMUX").is_some_and(|v| !v.is_empty());
        let mut me = WaslMcp {
            signin: SignIn::start(link.clone(), exe, args.daemon_flags(), tmux),
            link,
            session: String::new(),
            approval: args.approval,
            tool_router: Self::tool_router(),
        };
        me.session = match &args.speaker {
            Speaker::Session(s) => s.clone(),
            Speaker::External(name) => me.attach(name).await?,
        };
        Ok(me)
    }

    /// `wasl.external.attach`: the session id the agent `name` speaks as.
    async fn attach(&self, name: &str) -> Result<String, String> {
        let req = ExternalAttach {
            name: name.to_string(),
            driver: None,
            cwd: std::env::current_dir()
                .ok()
                .map(|d| d.to_string_lossy().into_owned()),
        };
        let r: ExternalAttached = self
            .call(methods::EXTERNAL_ATTACH, json!(req), DEADLINE, true)
            .await
            .map_err(|f| f.to_string())?;
        Ok(r.session)
    }

    /// One request. `retry`: the call is idempotent, so it is re-sent if the daemon restarts
    /// while it is in flight.
    async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        deadline: Duration,
        retry: bool,
    ) -> Result<T, Failure> {
        self.request(method, params, deadline, retry).await
    }

    /// [`WaslMcp::call`].
    async fn request<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        deadline: Duration,
        retry: bool,
    ) -> Result<T, Failure> {
        let mut attempts = 0;
        loop {
            attempts += 1;
            let r: Result<T, CallError> = self
                .link
                .request(method, &params, RequestOpts::new(deadline), WAIT_CONNECTED)
                .await;
            match r {
                Ok(v) => return Ok(v),
                Err(CallError::ConnectionLost(_) | CallError::NotConnected)
                    if retry && attempts < 5 =>
                {
                    continue
                }
                Err(CallError::Rpc(e)) => {
                    return Err(Failure {
                        code: Some(e.code),
                        message: e.message,
                        data: e.data,
                    })
                }
                Err(CallError::NotConnected) => {
                    return Err(Failure::plain("the local Wasl daemon is not reachable"))
                }
                Err(e) => return Err(Failure::plain(e.to_string())),
            }
        }
    }

    /// Standalone approval: answer the tasks that wait for an elicitation.
    async fn approve_pending(&self, peer: &Peer<RoleServer>, tasks: &mut [TaskBrief]) {
        for t in tasks.iter_mut() {
            if t.state
                != (TaskState::PendingApproval {
                    via: ApprovalVia::Elicitation,
                })
            {
                continue;
            }
            let to = if t.to_name.is_empty() {
                t.to.to_string()
            } else {
                t.to_name.clone()
            };
            let question = format!(
                "Allow this agent to hand a {} task to {to}? Accept to allow once.",
                t.mode.as_str()
            );
            let decision = match approval::ask(self.approval, peer, question).await {
                Verdict::AllowOnce => HandoffDecision::AllowOnce,
                Verdict::Deny(reason) => HandoffDecision::Deny {
                    reason: Some(reason),
                },
            };
            let req = DecideRequest {
                id: t.id.clone(),
                decision,
            };
            match self
                .call::<DecideReply>(methods::TASK_DECIDE, json!(req), DEADLINE, false)
                .await
            {
                // Decided elsewhere first: the task as it stands either way.
                Ok(r) => *t = r.brief,
                // `e` is the daemon's message (it can quote a task state or what a supervisor
                // wrote): only its size and fingerprint are recorded.
                Err(e) => emit(WaslEvent::McpDecisionReportFailed {
                    task: task_ident(&t.id),
                    error: foreign("call", &e.to_string()),
                }),
            }
        }
    }

    async fn do_delegate(
        &self,
        peer: &Peer<RoleServer>,
        req: DelegateRequest,
        method: &str,
    ) -> Result<(Vec<TaskBrief>, Vec<Value>), Failure> {
        let reply: DelegateReply = self.call(method, json!(req), DEADLINE, false).await?;
        let mut tasks = Vec::new();
        let mut errors = Vec::new();
        for r in reply.results {
            match (r.task, r.error) {
                (Some(t), _) => tasks.push(t),
                (None, Some(e)) => {
                    errors.push(json!({"to": r.to, "code": e.code, "error": e.message}))
                }
                (None, None) => {}
            }
        }
        self.approve_pending(peer, &mut tasks).await;
        Ok((tasks, errors))
    }

    /// Task states as an agent sees them, with the sign-in hint of their hosts.
    fn states(&self, s: &TaskStates) -> Value {
        let mut v = states_json(s);
        self.signin.involve(&mut v, task_hosts(&s.tasks));
        v
    }

    /// `wasl.spawn` until it has an outcome. When the node holds the approval itself
    /// (`spawn_needs_approval`), it is answered here (see [`approval`]) and the request is sent
    /// again under the same id, which then waits for the launch.
    async fn spawn_outcome(
        &self,
        peer: &Peer<RoleServer>,
        req: &SpawnRequest,
    ) -> Result<SpawnReply, Failure> {
        let mut answered = false;
        loop {
            let r = self
                .request::<SpawnReply>(methods::SPAWN, json!(req), SPAWN_DEADLINE, true)
                .await;
            let f = match r {
                Ok(reply) => return Ok(reply),
                Err(f) => f,
            };
            // Asked once: a request still held after the answer was answered by nobody
            // (it cannot be), so it is reported rather than asked about forever.
            if answered || f.code.as_deref() != Some(codes::SPAWN_NEEDS_APPROVAL) {
                return Err(f);
            }
            answered = true;
            let plan = f
                .data
                .and_then(|d| serde_json::from_value::<SpawnPlan>(d).ok());
            let question = spawn_question(&req.spec, plan.as_ref());
            let decision = match approval::ask(self.approval, peer, question).await {
                Verdict::AllowOnce => SpawnDecision::AllowOnce,
                Verdict::Deny(reason) => SpawnDecision::Deny {
                    reason: Some(reason),
                },
            };
            let decide = SpawnDecide {
                from: req.from.clone(),
                request_id: req.request_id.clone(),
                decision,
            };
            // Answered first elsewhere (`already_answered`): the re-sent request reports that
            // answer's outcome.
            self.call::<DecideAck>(methods::SPAWN_DECIDE, json!(decide), DEADLINE, true)
                .await?;
        }
    }

    async fn do_wait(&self, ids: Vec<TaskId>, secs: u64, any: bool) -> Result<TaskStates, Failure> {
        let req = WaitRequest {
            ids,
            timeout_ms: secs * 1000,
            any,
        };
        self.call(
            methods::TASK_WAIT,
            json!(req),
            Duration::from_secs(secs + 30),
            true,
        )
        .await
    }
}

/// `spawnable` as an agent sees it: hosts with their drivers and models, or why not.
fn spawnable_json(s: Option<&Spawnable>) -> Option<Value> {
    let s = s?;
    if !s.available {
        return Some(json!({"available": false, "note": s.note}));
    }
    let hosts: Vec<Value> = s
        .hosts
        .iter()
        .map(|h| {
            let drivers: Vec<Value> = h
                .drivers
                .iter()
                .map(|d| {
                    let mut v = json!({"driver": d.id, "name": d.name});
                    if !d.models.is_empty() {
                        v["models"] = json!(d.models);
                    }
                    v
                })
                .collect();
            json!({"host": h.name, "drivers": drivers})
        })
        .collect();
    let mut v = json!({"available": true, "hosts": hosts});
    if !s.note.is_empty() {
        v["note"] = json!(s.note);
    }
    if let Some(r) = s.remaining {
        v["remaining"] = json!(r);
    }
    Some(v)
}

/// What the human is asked about a spawn.
fn spawn_question(spec: &SpawnSpec, plan: Option<&SpawnPlan>) -> String {
    match plan {
        Some(p) => format!(
            "Allow this agent to start a new agent {:?} ({}) on {} with {} in {}? Accept to \
             allow once.",
            p.name, p.role, p.host, p.driver, p.cwd
        ),
        None => format!(
            "Allow this agent to start a new agent {:?} ({})? Accept to allow once.",
            spec.name, spec.role
        ),
    }
}

/// The other hosts a task result involves: where its tasks went.
fn task_hosts(tasks: &[TaskBrief]) -> impl Iterator<Item = &str> {
    tasks.iter().map(|t| t.to.host.as_str())
}

fn request_id() -> String {
    // Same alphabet and length as a task id; only uniqueness matters.
    TaskId::random().0
}

fn states_json(s: &TaskStates) -> Value {
    let tasks: Vec<TaskOut> = s.tasks.iter().map(task_out).collect();
    let mut v = json!({"tasks": tasks});
    if s.timed_out {
        v["timed_out"] = json!(true);
    }
    if !s.unknown.is_empty() {
        v["unknown"] = json!(s.unknown);
    }
    v
}

#[tool_router]
impl WaslMcp {
    #[tool(
        description = "List the agents you can delegate to: name, id, role, live status, approval policy. Empty when this session has no connections. spawnable: where you may start new workers (hosts, drivers, models)."
    )]
    async fn list_peers(
        &self,
        Parameters(_a): Parameters<NoArgs>,
    ) -> Result<CallToolResult, McpError> {
        let req = PeersRequest {
            from: self.session.clone(),
        };
        match self
            .call::<PeerList>(methods::PEERS_LIST, json!(req), DEADLINE, true)
            .await
        {
            Ok(l) if l.peers.is_empty() => {
                let mut v = json!({
                    "peers": [],
                    "note": "no connections are configured for this session; there is nobody to delegate to"
                });
                if let Some(s) = spawnable_json(l.spawnable.as_ref()) {
                    v["spawnable"] = s;
                }
                Ok(json_result(v))
            }
            Ok(l) => {
                let peers: Vec<Value> = l
                    .peers
                    .iter()
                    .map(|p| {
                        let mut v = json!({
                            "name": p.card.name,
                            "id": p.card.agent,
                            "status": p.card.status,
                            "policy": p.policy,
                        });
                        for (k, s) in [
                            ("role", &p.card.role),
                            ("description", &p.card.description),
                            ("driver", &p.card.driver),
                        ] {
                            if !s.is_empty() {
                                v[k] = json!(s);
                            }
                        }
                        v
                    })
                    .collect();
                let mut v = json!({ "peers": peers });
                if let Some(s) = spawnable_json(l.spawnable.as_ref()) {
                    v["spawnable"] = s;
                }
                Ok(json_result(v))
            }
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(
        description = "Hand a task to one or more peers. Returns task ids at once; peers work in parallel. Collect results with task_wait (delegate to many, then wait once). mode: command (default, do work) or consult (answer only). A human may have to approve the handoff first."
    )]
    async fn delegate(
        &self,
        Parameters(a): Parameters<DelegateArgs>,
        peer: Peer<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let mode = match a.mode.as_deref() {
            None | Some("command") => TaskMode::Command,
            Some("consult") => TaskMode::Consult,
            Some(other) => {
                return Ok(tool_error(format!(
                    "unknown mode {other:?}; use \"command\" or \"consult\""
                )))
            }
        };
        let req = DelegateRequest {
            from: self.session.clone(),
            to: a.to,
            mode,
            instruction: a.instruction,
            deadline_secs: a.deadline_secs,
            attachments: Vec::new(),
        };
        match self.do_delegate(&peer, req, methods::DELEGATE).await {
            Ok((tasks, errors)) => {
                let out: Vec<TaskOut> = tasks.iter().map(task_out).collect();
                let mut v = json!({ "tasks": out });
                if !errors.is_empty() {
                    v["errors"] = json!(errors);
                }
                self.signin.involve(&mut v, task_hosts(&tasks));
                if tasks.is_empty() {
                    return Ok(CallToolResult::error(vec![Content::text(v.to_string())]));
                }
                Ok(json_result(v))
            }
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(
        description = "Current state of tasks (pending_approval, queued, running+progress, completed+result, failed, cancelled, denied, expired). Does not wait."
    )]
    async fn task_status(
        &self,
        Parameters(a): Parameters<IdsArgs>,
    ) -> Result<CallToolResult, McpError> {
        let req = wasl_proto::TaskIds { ids: ids(&a.ids) };
        match self
            .call::<TaskStates>(methods::TASK_STATUS, json!(req), DEADLINE, true)
            .await
        {
            Ok(s) => Ok(json_result(self.states(&s))),
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(
        description = "Wait until the tasks finish (all, or any=true for the first) or timeout_secs passes (default 120, max 600); returns states and results. Call again if timed_out."
    )]
    async fn task_wait(
        &self,
        Parameters(a): Parameters<WaitArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .do_wait(
                ids(&a.ids),
                wait_secs(a.timeout_secs),
                a.any.unwrap_or(false),
            )
            .await
        {
            Ok(s) => Ok(json_result(self.states(&s))),
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(description = "Cancel a task you delegated (stops it if running).")]
    async fn task_cancel(
        &self,
        Parameters(a): Parameters<CancelArgs>,
    ) -> Result<CallToolResult, McpError> {
        let req = CancelRequest {
            id: TaskId(a.id),
            reason: a.reason,
        };
        match self
            .call::<TaskBrief>(methods::TASK_CANCEL, json!(req), DEADLINE, true)
            .await
        {
            Ok(b) => {
                let mut v = json!(task_out(&b));
                self.signin.involve(&mut v, [b.to.host.as_str()]);
                Ok(json_result(v))
            }
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(
        description = "Ask peers a question and wait for their answers (consult-mode delegate + task_wait). For long work use delegate + task_wait."
    )]
    async fn consult(
        &self,
        Parameters(a): Parameters<ConsultArgs>,
        peer: Peer<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let req = DelegateRequest {
            from: self.session.clone(),
            to: a.to,
            mode: TaskMode::Consult,
            instruction: a.question,
            deadline_secs: None,
            attachments: Vec::new(),
        };
        let (tasks, errors) = match self.do_delegate(&peer, req, methods::DELEGATE).await {
            Ok(r) => r,
            Err(e) => return Ok(tool_error(e)),
        };
        if tasks.is_empty() {
            return Ok(tool_error(json!({ "errors": errors }).to_string()));
        }
        let wait_ids: Vec<TaskId> = tasks.iter().map(|t| t.id.clone()).collect();
        match self
            .do_wait(wait_ids, wait_secs(a.timeout_secs), false)
            .await
        {
            Ok(s) => {
                let mut v = self.states(&s);
                if !errors.is_empty() {
                    v["errors"] = json!(errors);
                }
                Ok(json_result(v))
            }
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(
        description = "Start a new worker agent and connect it to you (a human approves unless always allowed). Choose driver/host/model from list_peers.spawnable. Returns its name and id; with instruction, also the first task's id (then task_wait)."
    )]
    async fn spawn_agent(
        &self,
        Parameters(a): Parameters<SpawnArgs>,
        peer: Peer<RoleServer>,
        cancelled: tokio_util::sync::CancellationToken,
    ) -> Result<CallToolResult, McpError> {
        let req = SpawnRequest {
            from: self.session.clone(),
            // Reused when the call is re-sent after a daemon restart: never two workers.
            request_id: request_id(),
            spec: SpawnSpec {
                name: a.name,
                role: a.role,
                driver: a.driver.filter(|s| !s.trim().is_empty()),
                host: a.host.filter(|s| !s.trim().is_empty()),
                model: a.model.filter(|s| !s.trim().is_empty()),
                cwd: a.cwd.filter(|s| !s.trim().is_empty()),
                mode: a.mode.filter(|s| !s.trim().is_empty()),
                instruction: a.instruction.filter(|s| !s.trim().is_empty()),
                deadline_secs: a.deadline_secs,
                launch: a.launch.filter(|s| !s.trim().is_empty()),
            },
        };
        // The target host's sign-in is offered while the spawn waits for its link.
        self.signin
            .involve(&mut Value::Null, req.spec.host.as_deref());
        let call = self.spawn_outcome(&peer, &req);
        let outcome = tokio::select! {
            r = call => r,
            _ = cancelled.cancelled() => {
                // WHY the transport check: when the MCP client disconnects, rmcp cancels this
                // token too. Sending `wasl.spawn.cancel` then races the node's caller-gone path
                // (the connection close), and the node may record `cancelled` instead of
                // `caller_gone`. A closed transport means the node will withdraw the request
                // itself via that connection close, so we send nothing. An explicit client
                // cancel leaves the transport open, so we withdraw the request ourselves: a
                // later answer to its gate must start nothing.
                if !peer.is_transport_closed() {
                    let cancel = SpawnCancel {
                        from: req.from.clone(),
                        request_id: req.request_id.clone(),
                    };
                    if let Err(e) = self
                        .call::<wasl_proto::Ack>(methods::SPAWN_CANCEL, json!(cancel), DEADLINE, true)
                        .await
                    {
                        emit(WaslEvent::McpSpawnCancelFailed {
                            request: Ident::new(&req.request_id),
                            error: foreign("call", &e.to_string()),
                        });
                    }
                }
                return Ok(tool_error("cancelled"));
            }
        };
        match outcome {
            Ok(r) => {
                let mut v = json!({"name": r.name, "id": r.agent});
                if let Some(mut t) = r.task {
                    let mut one = [t.clone()];
                    self.approve_pending(&peer, &mut one).await;
                    t = one[0].clone();
                    v["task"] = json!(task_out(&t));
                }
                if let Some(e) = r.task_error {
                    v["task_error"] = json!(e.message);
                    v["task_error_code"] = json!(e.code);
                }
                self.signin.involve(&mut v, [r.agent.host.as_str()]);
                Ok(json_result(v))
            }
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(
        description = "Stop a worker agent you spawned (it is kept, stopped, in the workstream)."
    )]
    async fn dismiss_agent(
        &self,
        Parameters(a): Parameters<DismissArgs>,
    ) -> Result<CallToolResult, McpError> {
        let req = DismissRequest {
            from: self.session.clone(),
            peer: a.peer,
        };
        match self
            .call::<DismissReply>(methods::DISMISS, json!(req), DEADLINE, true)
            .await
        {
            Ok(r) => Ok(json_result(json!({"dismissed": r.name, "id": r.agent}))),
            Err(e) => Ok(tool_error(e)),
        }
    }

    #[tool(description = "Send peers a note. Fire-and-forget: no reply is expected.")]
    async fn message(
        &self,
        Parameters(a): Parameters<MessageArgs>,
        peer: Peer<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let req = MessageRequest {
            from: self.session.clone(),
            to: a.to.clone(),
            text: a.text.clone(),
        };
        let reply: Result<DelegateReply, Failure> = self
            .call(methods::MESSAGE, json!(req), DEADLINE, false)
            .await;
        match reply {
            Ok(r) => {
                let mut tasks: Vec<TaskBrief> = Vec::new();
                let mut errors = Vec::new();
                for o in r.results {
                    match (o.task, o.error) {
                        (Some(t), _) => tasks.push(t),
                        (None, Some(e)) => {
                            errors.push(json!({"to": o.to, "code": e.code, "error": e.message}))
                        }
                        _ => {}
                    }
                }
                self.approve_pending(&peer, &mut tasks).await;
                let sent: Vec<TaskOut> = tasks.iter().map(task_out).collect();
                let mut v = json!({ "sent": sent });
                if !errors.is_empty() {
                    v["errors"] = json!(errors);
                }
                self.signin.involve(&mut v, task_hosts(&tasks));
                if tasks.is_empty() {
                    return Ok(CallToolResult::error(vec![Content::text(v.to_string())]));
                }
                Ok(json_result(v))
            }
            Err(e) => Ok(tool_error(e)),
        }
    }
}

#[tool_handler]
impl ServerHandler for WaslMcp {
    fn get_info(&self) -> ServerInfo {
        ServerInfo {
            // 2025-06-18 is the first revision with elicitation (the standalone approval path).
            protocol_version: ProtocolVersion::V_2025_06_18,
            capabilities: ServerCapabilities::builder().enable_tools().build(),
            server_info: Implementation {
                name: SERVER_NAME.into(),
                version: env!("CARGO_PKG_VERSION").into(),
                ..Implementation::from_build_env()
            },
            instructions: Some(
                "Delegate work to other agents. list_peers shows who you can reach; delegate returns task ids immediately (fan out to several peers, then task_wait once); consult asks and waits; spawn_agent starts a new worker connected to you."
                    .into(),
            ),
        }
    }
}

/// Serve MCP over this process's stdio until the client disconnects; `ensure` finds or starts
/// the daemon when `args` names no socket.
pub async fn serve(args: McpArgs, ensure: Option<EnsureDaemon>) -> Result<(), String> {
    use rmcp::ServiceExt;
    let socket = match (&args.socket, ensure) {
        (Some(s), _) => s.clone(),
        (None, Some(ensure)) => ensure(args.location.clone()).await?,
        (None, None) => return Err("--socket <path> (or WASL_SOCKET) is required".into()),
    };
    let handler = WaslMcp::connect(&args, &socket).await?;
    let running = handler
        .serve(rmcp::transport::io::stdio())
        .await
        .map_err(|e| format!("cannot start the MCP server: {e}"))?;
    running
        .waiting()
        .await
        .map(|_| ())
        .map_err(|e| format!("MCP server ended with an error: {e}"))
}

/// The `mcp` subcommand: parse `args` and serve (builds its own runtime); `client` is this
/// installation's client id for the hello.
pub fn run(args: &[String], client: Option<ClientId>) -> std::process::ExitCode {
    run_with(args, client, None)
}

/// [`run`], with `ensure` making sure a daemon serves (used when no socket is given).
pub fn run_with(
    args: &[String],
    client: Option<ClientId>,
    ensure: Option<EnsureDaemon>,
) -> std::process::ExitCode {
    let parsed = match McpArgs::parse(args) {
        Ok(a) => McpArgs { client, ..a },
        Err(e) => {
            eprintln!("wasl mcp: {e}");
            return std::process::ExitCode::from(2);
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("wasl mcp: cannot start the runtime: {e}");
            return std::process::ExitCode::from(1);
        }
    };
    match rt.block_on(serve(parsed, ensure)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("wasl mcp: {e}");
            std::process::ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Result<McpArgs, String> {
        McpArgs::parse(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>())
    }

    #[test]
    fn external_and_session_modes_parse() {
        let a = args(&[
            "--socket",
            "/s",
            "--name",
            "lead",
            "--approval",
            "tool-permission",
        ])
        .unwrap();
        assert_eq!(a.speaker, Speaker::External("lead".into()));
        assert_eq!(a.approval, Some(ApprovalMode::ToolPermission));
        assert_eq!(a.socket, Some(PathBuf::from("/s")));
        let a = args(&["--socket", "/s", "--session", "abc"]).unwrap();
        assert_eq!(a.speaker, Speaker::Session("abc".into()));
        assert_eq!(a.approval, None);
        assert!(args(&["--session", "abc", "--name", "lead"]).is_err());
        assert!(args(&["--name", " "]).is_err());
        assert!(args(&["--name", "lead", "--approval", "maybe"]).is_err());
    }

    #[test]
    fn daemon_flags_carry_the_given_location() {
        let a = args(&[
            "--root",
            "/r",
            "--run-dir",
            "/run",
            "--socket",
            "/s",
            "--name",
            "lead",
        ])
        .unwrap();
        assert_eq!(
            a.location,
            DaemonLocation {
                root: Some("/r".into()),
                run_dir: Some("/run".into()),
            }
        );
        assert_eq!(
            a.daemon_flags(),
            ["--root", "/r", "--run-dir", "/run", "--socket", "/s"]
        );
    }

    #[test]
    fn tool_errors_carry_the_wasl_code() {
        let r = tool_error(Failure {
            code: Some(codes::NOT_PROMPTABLE.into()),
            message: "the agent cannot be prompted".into(),
            data: None,
        });
        assert_eq!(r.is_error, Some(true));
        let text = serde_json::to_value(&r.content[0]).unwrap()["text"].clone();
        assert_eq!(text, json!("not_promptable: the agent cannot be prompted"));
        assert_eq!(
            r.structured_content,
            Some(json!({"code": "not_promptable", "message": "the agent cannot be prompted"}))
        );
        let plain = tool_error("bad mode");
        assert_eq!(plain.structured_content, None);
    }
}
