//! What a build adds to the core daemon: parts.
//!
//! A build ([`crate::DaemonBuild`]) lists [`PartSpec`]s. Each declares its command-line flags;
//! `serve` parses them with the core's (an unknown flag is an error) and calls the part's
//! `build` with its own values. A part that builds (`Some`) joins the daemon's identity and,
//! in registration order, mounts its methods on the core mux, wraps the result, admits or
//! refuses clients, and is shut down in reverse order.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use wasit_control::{Hello, RpcError, Service, ServiceMux, Uplink};
use wasit_core::DriverRegistry;
use wasit_runtime::environment::HostEnv;
use wasit_runtime::{Discovery, SessionManager};
use wasl_node::{Node, SpawnAuthority};
use wasl_proto::daemon::DaemonIdentity;

use crate::layout::Layout;

/// One command-line flag a part accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlagSpec {
    /// The flag as written, `--name`.
    pub name: &'static str,
    /// Whether the next argument is its value.
    pub takes_value: bool,
}

/// What a part's `build` returns (see [`PartSpec::build`]).
pub type PartBuild = Result<Option<Box<dyn DaemonPart>>, String>;

/// A part a build offers.
pub struct PartSpec {
    pub name: &'static str,
    /// The part's version (semver), in the daemon's identity.
    pub version: &'static str,
    /// Names of parts this one stands in for (see `wasl_proto::daemon::may_replace`).
    pub satisfies: &'static [&'static str],
    pub flags: &'static [FlagSpec],
    /// Builds the part from its flags: `Ok(None)` when these flags do not enable it, `Err`
    /// with a sentence for the user when they are invalid.
    pub build: fn(&PartArgs) -> PartBuild,
}

/// The values of one part's flags, as given.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartArgs {
    values: BTreeMap<&'static str, Vec<Option<String>>>,
}

impl PartArgs {
    pub(crate) fn push(&mut self, flag: &'static str, value: Option<String>) {
        self.values.entry(flag).or_default().push(value);
    }

    /// Whether `flag` was given.
    pub fn has(&self, flag: &str) -> bool {
        self.values.contains_key(flag)
    }

    /// The last value given for `flag`.
    pub fn value(&self, flag: &str) -> Option<&str> {
        self.values
            .get(flag)
            .and_then(|v| v.last())
            .and_then(|v| v.as_deref())
    }

    /// Every value given for `flag`, in order.
    pub fn values(&self, flag: &str) -> Vec<&str> {
        self.values
            .get(flag)
            .map(|v| v.iter().filter_map(|x| x.as_deref()).collect())
            .unwrap_or_default()
    }
}

/// A part failed to start: `reason` is what is recorded (content-free), `full` what is printed
/// to a developer (`WASL_LOG`).
#[derive(Debug, Clone)]
pub struct PartError {
    pub reason: wasit_diag::ErrorInfo,
    pub full: String,
}

/// A part of the daemon (see the module docs). Every method but [`DaemonPart::mount`] has a
/// default that adds nothing.
#[async_trait]
pub trait DaemonPart: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    /// Features the daemon's hello advertises for this part.
    fn features(&self) -> Vec<String> {
        vec![]
    }

    /// The part's entry in `daemon.info`'s `parts`.
    async fn info(&self) -> Value {
        Value::Null
    }

    /// Admits a client by its hello; parts are asked in order before the core.
    fn admit(&self, client: &Hello) -> Result<(), RpcError> {
        let _ = client;
        Ok(())
    }

    /// Registers the part's methods on `mux` (which holds the core's and earlier parts').
    async fn mount(&self, ctx: &PartCtx, mux: ServiceMux) -> Result<ServiceMux, PartError>;

    /// Wraps the daemon's whole service (after every part mounted), e.g. to route.
    async fn wrap(
        &self,
        ctx: &PartCtx,
        root: Arc<dyn Service>,
    ) -> Result<Arc<dyn Service>, PartError> {
        let _ = ctx;
        Ok(root)
    }

    /// Ends what the part runs; called in reverse registration order after the server closed.
    async fn shutdown(&self) {}
}

/// What a part works with.
#[derive(Clone)]
pub struct PartCtx {
    pub layout: Layout,
    /// [`Layout::part_dir`] of this part (not created).
    pub part_dir: PathBuf,
    pub host_id: String,
    pub identity: DaemonIdentity,
    pub sessions: SessionManager,
    pub discovery: Discovery,
    pub drivers: DriverRegistry,
    pub env: HostEnv,
    pub node: Node,
    pub supervision: Supervision,
    /// This daemon's executable.
    pub exe: PathBuf,
    /// The endpoint the daemon serves.
    pub socket: PathBuf,
    pub diag_dir: PathBuf,
    /// Cancelled when the daemon begins to shut down; a part may cancel it to stop the daemon.
    pub shutdown: CancellationToken,
}

/// A part that supervises the node itself (a hub): the node relays over `uplink` and asks
/// `spawn_authority`, instead of serving whoever connects with a supervisor role.
pub struct SupervisionClaim {
    pub uplink: Uplink,
    pub spawn_authority: Arc<dyn SpawnAuthority>,
}

/// Another part already supervises the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlreadyClaimed;

impl std::fmt::Display for AlreadyClaimed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another part already supervises the node")
    }
}

impl std::error::Error for AlreadyClaimed {}

/// Who supervises the node: claimed by at most one part during mount, applied by the core
/// once the server exists.
#[derive(Clone, Default)]
pub struct Supervision {
    claim: Arc<Mutex<Option<SupervisionClaim>>>,
}

impl Supervision {
    pub fn claim(&self, c: SupervisionClaim) -> Result<(), AlreadyClaimed> {
        let mut slot = self.claim.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_some() {
            return Err(AlreadyClaimed);
        }
        *slot = Some(c);
        Ok(())
    }

    /// The claim, if a part made one (the core applies it once).
    pub(crate) fn take(&self) -> Option<SupervisionClaim> {
        self.claim.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}
