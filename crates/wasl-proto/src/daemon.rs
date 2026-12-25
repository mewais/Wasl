//! Daemon identity and replacement: what a running daemon says it is (`daemon.info`), how a
//! client asks it to stop (`daemon.shutdown`), what it announces before it goes
//! (`daemon.events`), and the one decision that governs whether a newer binary may replace a
//! running daemon ([`may_replace`]).
//!
//! A daemon's identity is a *core* version (the Wasl daemon itself), a *build* id (one
//! specific compilation, used to tell two builds of the same version apart), a *target*
//! triple, and a set of named *parts* (Marsad's host, hub, ...). Each part carries its own
//! version and may declare, in `satisfies`, the older part names it replaces; a daemon built
//! before identities existed is represented by the synthetic part [`PRE_IDENTITY`].

#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::BTreeMap;

use semver::{BuildMetadata, Version};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Method: a client asks the daemon what it is ([`DaemonInfo`]).
pub const INFO: &str = "daemon.info";
/// Method: a client asks the daemon to stop ([`ShutdownRequest`]). Old daemons ignore the
/// params and always shut down as if [`ShutdownReason::Requested`] was sent.
pub const SHUTDOWN: &str = "daemon.shutdown";
/// Topic: [`DaemonEvent`]s, live only (no replay). Frames are sent before the goodbye so a
/// subscriber learns why the connection is closing.
pub const EVENTS: &str = "daemon.events";

/// Re-read `wasl.toml` and apply it (→ [`crate::ConfigApplied`]; a file that does not parse or
/// validate is refused with `config` and nothing is applied).
pub const CONFIG_RELOAD: &str = "wasl.config.reload";
/// Client feature a client must advertise in its hello. A daemon refuses clients without it
/// with an "update the client" error, because such a client predates the replacement rules.
pub const CLIENT_FEATURE: &str = "wasl.daemon/1";

/// The core version of a daemon whose `daemon.info` names none (Marsad's builds before
/// identities): the lowest version.
pub const PRE_IDENTITY_CORE: &str = "0.0.0";

/// Name of the synthetic part that describes a daemon built before identities existed.
pub const PRE_IDENTITY: &str = "pre-identity";

/// One part of a daemon: its version, and the older part names it replaces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PartIdentity {
    pub version: String,
    /// Names of older parts this one takes over from (e.g. a new host part satisfying
    /// [`PRE_IDENTITY`]). Lets a replacement be recognised as a successor, not a stranger.
    #[serde(default)]
    pub satisfies: Vec<String>,
}

/// What a daemon is: core version, build, target, and its named parts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct DaemonIdentity {
    pub core: String,
    pub build: String,
    pub target: String,
    pub parts: BTreeMap<String, PartIdentity>,
}

/// The reply to [`INFO`]: the identity plus where the daemon runs and how to reach it.
/// `parts` carries each part's own status payload, keyed by part name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct DaemonInfo {
    pub identity: DaemonIdentity,
    pub host_id: String,
    pub machine: String,
    pub data_dir: String,
    pub pid: u32,
    pub exe: String,
    pub socket: String,
    pub parts: BTreeMap<String, Value>,
}

/// Reads a daemon's identity from its `daemon.info` reply, accepting both shapes.
///
/// A new daemon returns an `identity` object. A pre-identity daemon returns a `version`
/// object (`build`, `target`, and possibly `version`) and no identity; its identity is inferred
/// as core = that `version` (else [`PRE_IDENTITY_CORE`]), build and target as reported, and a single [`PRE_IDENTITY`] part whose version is
/// the build id. Returns `None` when neither shape is present.
pub fn identity_of(info: &Value) -> Option<DaemonIdentity> {
    if let Some(identity) = info.get("identity") {
        return serde_json::from_value(identity.clone()).ok();
    }
    let version = info.get("version")?;
    let build = version.get("build")?.as_str()?.to_string();
    let parts = BTreeMap::from([(
        PRE_IDENTITY.to_string(),
        PartIdentity {
            version: build.clone(),
            satisfies: Vec::new(),
        },
    )]);
    // Marsad's daemons before identities say `version: {build, target}` and have no Wasl core:
    // their core is the lowest version, so any core of this protocol is newer.
    let core = match version.get("version") {
        Some(v) => v.as_str()?.to_string(),
        None => PRE_IDENTITY_CORE.to_string(),
    };
    Some(DaemonIdentity {
        core,
        build,
        target: version.get("target")?.as_str()?.to_string(),
        parts,
    })
}

/// Why a daemon is being asked to stop. Defaults to a plain request: a client that does not
/// say why (or an old client) gets an ordinary shutdown.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum ShutdownReason {
    #[default]
    Requested,
    /// The daemon is being replaced by `by`; subscribers may start that one themselves.
    Replace { by: DaemonIdentity },
}

/// Params of [`SHUTDOWN`]. An absent `reason` means [`ShutdownReason::Requested`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct ShutdownRequest {
    #[serde(default)]
    pub reason: ShutdownReason,
}

/// Published on [`EVENTS`] just before a daemon shuts down.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum DaemonEvent {
    /// This daemon is going away because `by` replaces it.
    Restarting { by: DaemonIdentity },
}

/// How eagerly a newer identity may take over from a running daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacePolicy {
    /// Ordinary startup (a client that needs a daemon, or `wasl serve`). Only a strictly newer
    /// identity replaces; anything ambiguous keeps the running daemon, so two different
    /// binaries never restart each other in a loop.
    Automatic,
    /// Provisioning a host (an explicit install or update step). The operator asked for this
    /// binary, so a different build of the same or an unordered version may replace too.
    Provisioning,
}

/// Why [`may_replace`] allows a replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplaceWhy {
    /// The core version is strictly newer.
    NewerCore,
    /// The named part is strictly newer.
    NewerPart(String),
    /// The new identity brings a part the running daemon does not have.
    AddsPart(String),
    /// Versions are equal or unordered, but the build differs and the policy is
    /// [`ReplacePolicy::Provisioning`].
    DifferentBuild,
}

/// Why [`may_replace`] keeps the running daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeepWhy {
    /// Same identity: nothing to do.
    Same,
    /// The new core is older than the running one.
    OlderCore,
    /// The running daemon has a part the new identity does not cover. Dropping it would
    /// silently remove a capability (e.g. a Marsad host served by a plain Wasl binary).
    MissingPart(String),
    /// The named part is older in the new identity.
    OlderPart(String),
    /// Some version pair cannot be ordered and the policy is [`ReplacePolicy::Automatic`].
    Unordered,
}

/// The outcome of [`may_replace`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Replace(ReplaceWhy),
    Keep(KeepWhy),
}

/// Decides whether `new` may replace the `running` daemon under `policy`.
///
/// The rules are applied in order and the first match wins. The order is the safety argument:
/// a daemon that would lose a capability is kept before anything newer is considered, and
/// a downgrade is refused before a same-looking upgrade is accepted.
///
/// 1. A running part with no counterpart in `new` (matched by name, or by a `satisfies`
///    entry) → keep: replacing would drop it.
/// 2. Any counterpart part, or the core, is older in `new` → keep: no downgrades.
/// 3. Any version pair is unordered (neither both semver nor identical) → keep under
///    `Automatic`; replace under `Provisioning`, where the operator asked for this build.
/// 4. A counterpart part, then the core, is strictly newer → replace. Parts are checked before
///    the core so that, when both moved, the reason names the part (the operator-visible
///    change) rather than the core that carries it.
/// 5. `new` has a part the running daemon lacks → replace: this is an upgrade that adds
///    capability.
/// 6. Everything equal → keep under `Automatic`. Under `Provisioning`, a different build id
///    replaces; the same build keeps.
pub fn may_replace(
    new: &DaemonIdentity,
    running: &DaemonIdentity,
    policy: ReplacePolicy,
) -> Verdict {
    let mut pairs = Vec::with_capacity(running.parts.len());
    for (name, running_part) in &running.parts {
        let Some((new_name, new_part)) = counterpart(new, name) else {
            return Verdict::Keep(KeepWhy::MissingPart(name.clone()));
        };
        pairs.push((
            new_name,
            version_order(&new_part.version, &running_part.version),
        ));
    }
    let core = version_order(&new.core, &running.core);

    // Rule 2: no downgrades, parts before the core so the named part is the reason.
    if let Some((name, _)) = pairs
        .iter()
        .find(|(_, order)| *order == Some(Ordering::Less))
    {
        return Verdict::Keep(KeepWhy::OlderPart(name.to_string()));
    }
    if core == Some(Ordering::Less) {
        return Verdict::Keep(KeepWhy::OlderCore);
    }

    // Rule 3: an unordered pair cannot be judged as newer or older.
    if core.is_none() || pairs.iter().any(|(_, order)| order.is_none()) {
        return match policy {
            ReplacePolicy::Automatic => Verdict::Keep(KeepWhy::Unordered),
            ReplacePolicy::Provisioning => Verdict::Replace(ReplaceWhy::DifferentBuild),
        };
    }

    // Rule 4: strictly newer.
    if let Some((name, _)) = pairs
        .iter()
        .find(|(_, order)| *order == Some(Ordering::Greater))
    {
        return Verdict::Replace(ReplaceWhy::NewerPart(name.to_string()));
    }
    if core == Some(Ordering::Greater) {
        return Verdict::Replace(ReplaceWhy::NewerCore);
    }

    // Rule 5: a capability the running daemon does not have yet.
    if let Some((name, _)) = new
        .parts
        .iter()
        .find(|(name, part)| !is_covered_by(running, name, part))
    {
        return Verdict::Replace(ReplaceWhy::AddsPart(name.clone()));
    }

    // Rule 6: all equal.
    match policy {
        ReplacePolicy::Provisioning if new.build != running.build => {
            Verdict::Replace(ReplaceWhy::DifferentBuild)
        }
        _ => Verdict::Keep(KeepWhy::Same),
    }
}

/// The part of `new` that succeeds the running part `name`: the same name if present,
/// otherwise a part that declares `name` in its `satisfies`.
fn counterpart<'a>(new: &'a DaemonIdentity, name: &str) -> Option<(&'a str, &'a PartIdentity)> {
    if let Some((new_name, part)) = new.parts.get_key_value(name) {
        return Some((new_name.as_str(), part));
    }
    new.parts
        .iter()
        .find(|(_, part)| part.satisfies.iter().any(|s| s == name))
        .map(|(new_name, part)| (new_name.as_str(), part))
}

/// Whether the new part `name` (with `part`) takes over from some part the running daemon
/// has, so that it does not count as an addition.
fn is_covered_by(running: &DaemonIdentity, name: &str, part: &PartIdentity) -> bool {
    running.parts.contains_key(name) || part.satisfies.iter().any(|s| running.parts.contains_key(s))
}

/// Orders two version strings. Both semver → semver precedence, with build metadata ignored
/// (`1.2.3+a` and `1.2.3+b` are the same release). Otherwise only identical strings are
/// equal; any other pair is unordered (`None`), because guessing an order between arbitrary
/// labels could hand a downgrade through as an upgrade.
fn version_order(new: &str, running: &str) -> Option<Ordering> {
    match (Version::parse(new), Version::parse(running)) {
        (Ok(mut new), Ok(mut running)) => {
            new.build = BuildMetadata::EMPTY;
            running.build = BuildMetadata::EMPTY;
            Some(new.cmp(&running))
        }
        _ => (new == running).then_some(Ordering::Equal),
    }
}
