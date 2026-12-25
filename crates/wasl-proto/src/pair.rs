//! Pairing two hosts for a direct link (block 4): host `A` makes a key for its link to `B`,
//! `B` authorizes it, and `A` pins `B`'s host keys.
//!
//! The key `A` makes runs nothing on `B` but the peer bridge: `B` writes it into its
//! `authorized_keys` with a forced command (`<B's wasl> bridge --peer --forced … --from A`) and
//! every forwarding and the pty refused. `A` keeps the key and the pinned host keys next to its
//! link file (`<links dir>/<B>/{id_ed25519, id_ed25519.pub, known_hosts}`), where a candidate
//! route uses them by default.
//!
//! The flow: [`methods::PAIR_CREATE`] on `A` → its public key is carried (by a person or a
//! supervisor) to [`methods::PAIR_ACCEPT`] on `B` → `B`'s host keys are carried back to
//! [`methods::PAIR_PIN`] on `A`, which then test-dials `B` (only `A` holds the private key, so
//! only `A` can check the pairing works).
//!
//! Served on the daemon's own endpoint only, never to a peer.
//!
//! | method | params | result |
//! |---|---|---|
//! | [`methods::PAIR_CREATE`] | [`PairCreateParams`] | [`PairCreateResult`] |
//! | [`methods::PAIR_ACCEPT`] | [`PairAcceptParams`] | [`PairAcceptResult`] |
//! | [`methods::PAIR_PIN`] | [`PairPinParams`] | [`PairPinResult`] |
//! | [`methods::PAIR_REMOVE`] | [`PairRemoveParams`] | [`PairRemoveResult`] |
//! | [`methods::PAIR_STATUS`] | [`PairStatusParams`] | [`PairStatusResult`] |
//!
//! Errors: the codes of [`codes`], and `invalid_params` for a host id that cannot name a link.

use serde::{Deserialize, Serialize};

use crate::links::{LinkTestOutcome, LinkView};

/// Method names.
pub mod methods {
    /// Make (or return the existing) pair key of this node's link to a host.
    pub const PAIR_CREATE: &str = "wasl.pair.create";
    /// Authorize another host's pair key on this node's login.
    pub const PAIR_ACCEPT: &str = "wasl.pair.accept";
    /// Pin a host's ssh host keys for this node's link to it, then test-dial it.
    pub const PAIR_PIN: &str = "wasl.pair.pin";
    /// Forget a pairing on this node: its key and pinned host keys for the host, and the host's
    /// key in this node's `authorized_keys`.
    pub const PAIR_REMOVE: &str = "wasl.pair.remove";
    /// What this node holds of its pairings.
    pub const PAIR_STATUS: &str = "wasl.pair.status";
}

/// The routes the pairing service is registered under in a `ServiceMux` (more specific than
/// [`crate::ROUTES`]).
pub const PAIR_ROUTES: &[&str] = &["wasl.pair."];

/// The comment of a pair key's public line (and of its `authorized_keys` line) for a key made
/// by host `from`: what marks the lines a pairing owns.
pub fn pair_comment(from: &str) -> String {
    format!("wasl-pair:{from}")
}

/// Error codes of the pairing methods.
pub mod codes {
    /// A key, a host key or an option given is not something this node can use.
    pub const PAIR_INVALID: &str = "pair_invalid";
    /// The `authorized_keys` this login needs is writable by an administrator only.
    pub const NEEDS_ELEVATION: &str = "needs_elevation";
    /// The `authorized_keys` file could not be read or written.
    pub const AUTHORIZED_KEYS_IO: &str = "authorized_keys_io";
    /// None of this machine's ssh host keys could be read.
    pub const HOST_KEYS_MISSING: &str = "host_keys_missing";
    /// `ssh-keygen` failed or could not be run.
    pub const KEYGEN: &str = "keygen";
}

/// [`methods::PAIR_CREATE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairCreateParams {
    /// The host the key is for.
    pub host: String,
    /// Make a new key even when one exists (the old one stops working once `host` accepts the
    /// new one, which replaces it there).
    #[serde(default)]
    pub rotate: bool,
}

/// Result of [`methods::PAIR_CREATE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairCreateResult {
    /// The public key line: `ssh-ed25519 <base64> wasl-pair:<this host>`.
    pub public_key: String,
}

/// [`methods::PAIR_ACCEPT`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairAcceptParams {
    /// The host that made the key (it dials this node with it).
    pub from: String,
    /// The public key line [`methods::PAIR_CREATE`] returned there.
    pub public_key: String,
}

/// Result of [`methods::PAIR_ACCEPT`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairAcceptResult {
    /// This node's host id (the host `from` pins the keys for).
    pub host_id: String,
    /// This machine's ssh host keys, each `<type> <base64>`.
    pub host_keys: Vec<String>,
    /// The `authorized_keys` file the key was written to.
    pub authorized_keys: String,
    /// A key of `from` was there before and is replaced.
    pub replaced: bool,
    /// Something that may keep the key from working (an old OpenSSH, …); the pin's test dial
    /// is what tells.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub warning: Option<String>,
}

/// [`methods::PAIR_PIN`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairPinParams {
    pub host: String,
    /// The host keys [`methods::PAIR_ACCEPT`] returned there, each `<type> <base64>`.
    pub host_keys: Vec<String>,
    /// Test-dial the host afterwards (`None`: yes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub test: Option<bool>,
}

/// Result of [`methods::PAIR_PIN`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairPinResult {
    /// The link after the pin (it is dialed again if it was down).
    pub link: LinkView,
    /// The test dial, when one was asked. A failed one is reported, not undone: the keys stay
    /// pinned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub test: Option<LinkTestOutcome>,
}

/// [`methods::PAIR_REMOVE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairRemoveParams {
    pub host: String,
}

/// Result of [`methods::PAIR_REMOVE`]. Removing what is not there is not an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairRemoveResult {
    /// The private key path of the link to `host` (removed, with its `.pub`).
    pub key: String,
    /// The pinned host keys' path of the link to `host` (removed).
    pub known_hosts: String,
    /// How many `authorized_keys` lines of `host`'s key were removed.
    pub authorized_lines: u32,
}

/// [`methods::PAIR_STATUS`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairStatusParams {
    /// One host; `None`: every host this node has a key, pinned keys or an authorized key of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub host: Option<String>,
}

/// One host's pairing as this node holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairStatus {
    pub host: String,
    /// The private key path of the link to `host` (it may not exist).
    pub key: String,
    /// Host keys of `host` are pinned.
    pub pinned: bool,
    /// `host`'s key is in this node's `authorized_keys`.
    pub authorized: bool,
}

/// Result of [`methods::PAIR_STATUS`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct PairStatusResult {
    pub pairs: Vec<PairStatus>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn params_take_their_defaults() {
        let c: PairCreateParams = serde_json::from_value(serde_json::json!({"host":"b"})).unwrap();
        assert!(!c.rotate);
        let p: PairPinParams =
            serde_json::from_value(serde_json::json!({"host":"b","host_keys":[]})).unwrap();
        assert_eq!(p.test, None);
        assert_eq!(pair_comment("a"), "wasl-pair:a");
    }
}
