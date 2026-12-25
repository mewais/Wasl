//! The client side of the daemon's lifecycle: find the running daemon, start it, replace an
//! older one, stop it, and ask an executable which identity it would serve with. For every
//! starter (a `bridge`, a GUI client, a bootstrap).

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use serde_json::Value;
use wasit_control::{
    local_endpoint, lock_path_for, start_detached, stop_daemon, ClientOptions, ConnectError,
    ControlClient, Hello, InstanceLock, RequestOpts, StartFailed, StartSpec, Started, StopError,
    StopSpec, StopStep, Stopped, UPDATE_REQUIRED,
};
use wasl_proto::daemon::{
    identity_of, may_replace, DaemonIdentity, DaemonInfo, ReplacePolicy, ShutdownReason,
    ShutdownRequest, Verdict, INFO, SHUTDOWN,
};

use wasit_diag::{Code, HomePath};
use wasl_proto::diag::{emit, WaslEvent};

use crate::layout::{Layout, LOG_MAX_BYTES};

/// What [`ensure_daemon`] needs: where, how to start this build (`exe args…`, normally
/// `serve` and its flags, with `env` set on top of the starter's environment), this build's
/// identity, how eagerly it replaces, and the hello to
/// connect with (it must carry `wasl_proto::daemon::CLIENT_FEATURE`).
#[derive(Debug, Clone)]
pub struct EnsureSpec {
    pub layout: Layout,
    pub exe: PathBuf,
    pub args: Vec<OsString>,
    pub env: Vec<(OsString, OsString)>,
    pub own: DaemonIdentity,
    pub policy: ReplacePolicy,
    pub hello: Hello,
}

/// How [`ensure_daemon`] ended well.
#[derive(Debug, Clone, PartialEq)]
pub enum Ensured {
    /// A daemon was running and is kept.
    Running(DaemonInfo),
    /// None was running; this one was started.
    Started(DaemonInfo),
    /// An older one was running; it was stopped and this build started.
    Replaced {
        was: DaemonIdentity,
        now: DaemonInfo,
    },
}

impl Ensured {
    /// The daemon now serving.
    pub fn info(&self) -> &DaemonInfo {
        match self {
            Ensured::Running(i) | Ensured::Started(i) => i,
            Ensured::Replaced { now, .. } => now,
        }
    }
}

/// Why [`ensure_daemon`] failed.
#[derive(Debug)]
pub enum EnsureError {
    /// The running daemon refuses this client: the sentence names what to update.
    UpdateRequired(String),
    Start(StartFailed),
    Stop(StopError),
    Connect(ConnectError),
}

impl std::fmt::Display for EnsureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EnsureError::UpdateRequired(s) => f.write_str(s),
            EnsureError::Start(e) => write!(f, "cannot start the daemon: {e}"),
            EnsureError::Stop(e) => write!(f, "cannot stop the running daemon: {e}"),
            EnsureError::Connect(e) => write!(f, "cannot reach the daemon: {e}"),
        }
    }
}

impl std::error::Error for EnsureError {}

/// The daemon serving `layout`'s endpoint, or `None` when nothing listens there.
pub async fn probe(layout: &Layout, hello: Hello) -> Result<Option<DaemonInfo>, ConnectError> {
    probe_at(&layout.socket(), hello).await
}

/// [`probe`] at the endpoint `socket`. A daemon of a build before identities answers
/// `daemon.info` in its own shape; its identity is inferred (`identity_of`) and the fields
/// it does not have are left empty. A failed `daemon.info` call is reported as
/// [`ConnectError::Protocol`].
pub(crate) async fn probe_at(
    socket: &Path,
    hello: Hello,
) -> Result<Option<DaemonInfo>, ConnectError> {
    let client =
        match ControlClient::connect_endpoint(&local_endpoint(socket), ClientOptions::new(hello))
            .await
        {
            Ok(c) => c,
            Err(ConnectError::Io(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
    // No deadline: a daemon that answers its handshake answers this; dropping the future ends
    // the wait.
    let v: Value = client
        .request_with(INFO, Value::Null, RequestOpts::unbounded())
        .await
        .map_err(|e| ConnectError::Protocol(format!("{INFO}: {e}")))?;
    info_of(&v)
        .map(Some)
        .ok_or_else(|| ConnectError::Protocol(format!("{INFO}: no identity in the reply")))
}

/// A `daemon.info` reply in either shape (see [`probe_at`]).
fn info_of(v: &Value) -> Option<DaemonInfo> {
    if let Ok(info) = serde_json::from_value::<DaemonInfo>(v.clone()) {
        return Some(info);
    }
    let identity = identity_of(v)?;
    let text = |k: &str| v.get(k).and_then(Value::as_str).unwrap_or("").to_string();
    Some(DaemonInfo {
        identity,
        host_id: text("host_id"),
        machine: text("machine"),
        data_dir: text("data_dir"),
        pid: v
            .get("pid")
            .and_then(Value::as_u64)
            .and_then(|p| u32::try_from(p).ok())
            .unwrap_or(0),
        exe: text("exe"),
        socket: text("socket"),
        parts: Default::default(),
    })
}

/// The running daemon: at `layout`'s endpoint, else at the legacy one. A refusal maps to
/// [`EnsureError::UpdateRequired`].
pub(crate) async fn find_running(
    layout: &Layout,
    hello: &Hello,
) -> Result<Option<(PathBuf, DaemonInfo)>, EnsureError> {
    let mut sockets = vec![layout.socket()];
    if layout.socket_override.is_none() {
        sockets.extend(layout.legacy.as_ref().map(|l| l.socket.clone()));
    }
    for s in sockets {
        match probe_at(&s, hello.clone()).await {
            Ok(Some(info)) => return Ok(Some((s, info))),
            Ok(None) => {}
            Err(e) => return Err(refusal(e)),
        }
    }
    Ok(None)
}

fn refusal(e: ConnectError) -> EnsureError {
    match e {
        ConnectError::Refused(r) | ConnectError::Rejected(r) if r.code == UPDATE_REQUIRED => {
            EnsureError::UpdateRequired(r.message)
        }
        e => EnsureError::Connect(e),
    }
}

/// Makes sure a daemon serves `spec.layout`: keeps a running one unless `may_replace` says this
/// build replaces it (then stops it and starts this build), and starts this build when none
/// runs. A start that loses to a concurrent one looks again; that ends, since two equal
/// identities keep each other. A start that lost to a process holding the lock without
/// serving waits until that process lets go ([`wait_for_holder`]). No deadline anywhere:
/// dropping the future gives up.
pub async fn ensure_daemon(spec: EnsureSpec) -> Result<Ensured, EnsureError> {
    let mut told = false;
    loop {
        let running = find_running(&spec.layout, &spec.hello).await?;
        let Some((socket, info)) = running else {
            match start(&spec, &[]).await? {
                Some(now) => return Ok(Ensured::Started(now)),
                None => {
                    wait_for_holder(&spec, &mut told).await?;
                    continue;
                }
            }
        };
        match may_replace(&spec.own, &info.identity, spec.policy) {
            Verdict::Keep(_) => return Ok(Ensured::Running(info)),
            Verdict::Replace(_) => {
                stop_at(
                    &socket,
                    spec.hello.clone(),
                    ShutdownReason::Replace {
                        by: spec.own.clone(),
                    },
                )
                .await
                .map_err(EnsureError::Stop)?;
                // The replacement keeps this node's host id even when its data directory
                // has no `node.json` yet (see `node_file`).
                // (An id this build would refuse — an old daemon's — is not passed on.)
                let adopt: Vec<OsString> = if crate::node_file::check_host_id(&info.host_id).is_ok()
                {
                    vec!["--adopt-host-id".into(), (&info.host_id).into()]
                } else {
                    Vec::new()
                };
                if let Some(now) = start(&spec, &adopt).await? {
                    return Ok(Ensured::Replaced {
                        was: info.identity,
                        now,
                    });
                }
            }
        }
    }
}

/// After a start lost the lock (`Started::AnotherStarted`): the starting lock is free by then,
/// so the winner is either serving — found by the next look — or a process that holds the
/// instance lock (or the legacy one) without serving. Starting again at once would lose again
/// at once, a new daemon per turn for as long as it holds on; this waits for the release
/// instead, an event, then the caller looks and starts once more. Recorded once per
/// [`ensure_daemon`] (`told`), not per turn.
async fn wait_for_holder(spec: &EnsureSpec, told: &mut bool) -> Result<(), EnsureError> {
    if find_running(&spec.layout, &spec.hello).await?.is_some() {
        return Ok(());
    }
    let mut locks = vec![lock_path_for(&spec.layout.socket())];
    if spec.layout.socket_override.is_none() {
        locks.extend(
            spec.layout
                .legacy
                .as_ref()
                .map(|l| lock_path_for(&l.socket)),
        );
    }
    for lock in locks {
        if !*told {
            *told = true;
            emit(WaslEvent::DaemonWaitingForHolder {
                lock: HomePath::new(&lock),
            });
            crate::diag::dev_line(format_args!(
                "waiting for the process that holds {} (pid not known) to serve or let go",
                lock.display()
            ));
        }
        InstanceLock::wait_free(&lock).await.map_err(|e| {
            EnsureError::Connect(ConnectError::Io(format!("{}: {e}", lock.display())))
        })?;
    }
    Ok(())
}

/// Starts this build (`extra` after its arguments) and reads its `daemon.info`; `None` when another start won (look again).
async fn start(spec: &EnsureSpec, extra: &[OsString]) -> Result<Option<DaemonInfo>, EnsureError> {
    let started = start_detached(StartSpec {
        exe: spec.exe.clone(),
        args: spec.args.iter().chain(extra).cloned().collect(),
        env: spec.env.clone(),
        log: spec.layout.log(),
        log_max_bytes: LOG_MAX_BYTES,
        socket: spec.layout.socket(),
    })
    .await
    .map_err(EnsureError::Start)?;
    match started {
        Started::AnotherStarted => Ok(None),
        Started::Ready(_) => match probe(&spec.layout, spec.hello.clone()).await {
            Ok(Some(info)) => Ok(Some(info)),
            // Ready yet not reachable: it exited again at once (its log says why).
            Ok(None) => Err(EnsureError::Connect(ConnectError::Io(
                "the daemon reported ready but does not accept connections".into(),
            ))),
            Err(e) => Err(refusal(e)),
        },
    }
}

/// Asks the daemon serving `layout` to exit for `reason` and waits until its lock is free.
pub async fn stop(
    layout: &Layout,
    hello: Hello,
    reason: ShutdownReason,
) -> Result<Stopped, StopError> {
    stop_at(&layout.socket(), hello, reason).await
}

pub(crate) async fn stop_at(
    socket: &Path,
    hello: Hello,
    reason: ShutdownReason,
) -> Result<Stopped, StopError> {
    let params = serde_json::to_value(ShutdownRequest { reason }).unwrap_or(Value::Null);
    // Each step is recorded so that a stuck stop says what it is waiting for (an answer, the
    // connection's close, or the lock).
    let began = std::time::Instant::now();
    stop_daemon(
        StopSpec {
            endpoint: local_endpoint(socket),
            lock: lock_path_for(socket),
            hello,
            method: SHUTDOWN,
            params,
        },
        |step| {
            let step = match step {
                StopStep::Acked => "acked",
                StopStep::Closed => "closed",
                StopStep::LockFree => "lock_free",
            };
            emit(WaslEvent::StopStep {
                step: Code::st(step),
                ms: crate::diag::ms(began),
            });
        },
    )
    .await
}

/// The identity `exe` would serve with given `args` (its flags): runs `exe identity args…`,
/// which prints the `daemon.info` that build would answer without starting a daemon.
pub async fn identity_of_exe(exe: &Path, args: &[OsString]) -> std::io::Result<DaemonIdentity> {
    let out = wasit_process::command(exe)
        .arg("identity")
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .await?;
    if !out.status.success() {
        return Err(std::io::Error::other(format!(
            "{} identity exited with {}",
            exe.display(),
            out.status
        )));
    }
    let v: Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    identity_of(&v).ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "no identity in the output")
    })
}
