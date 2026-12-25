//! Direct node-to-node links (block 3): how a node reaches another host's node over ssh, what
//! it stores about each route, and how a link's state is shown.
//!
//! A link to host `B` is dialed by running `ssh … <program> bridge --peer --from <A> --to <B>`
//! (a [`LinkCandidate`]) or a custom command the user gave ([`LinkFile::custom`]); the far
//! bridge opens `B`'s peer endpoint with a [`PeerOpenLine`] preamble. A node that is dialed by
//! `B` uses that inbound connection instead of dialing (one live connection per pair).
//!
//! These methods and the [`topics::LINKS`] topic are served on the daemon's own endpoint only,
//! never to a peer.
//!
//! | method | params | result |
//! |---|---|---|
//! | [`methods::LINKS_SET_CANDIDATES`] | [`SetCandidatesRequest`] | [`LinkView`] |
//! | [`methods::LINK_SET_CONNECTION`] | [`SetConnectionRequest`] | [`LinkView`] |
//! | [`methods::LINK_RETRY`] | [`LinkHostRequest`] | [`LinkView`] |
//! | [`methods::LINK_TEST`] | [`LinkTestRequest`] | [`LinkTestOutcome`] |
//! | [`methods::LINK_STATUS`] | [`LinkStatusRequest`] | [`LinksStatus`] |
//! | [`methods::LINK_CLAIM_SIGN_IN`] | [`crate::ClaimSignIn`] | [`crate::SignInClaim`] |
//!
//! [`topics::LINKS`] (not resumable: a subscription starts with [`LinksEvent::Snapshot`]).

use serde::{Deserialize, Serialize};

/// Method names.
pub mod methods {
    /// Replace the candidate routes to a host (clears `last_good` when it is not among them)
    /// and dial again if the link is down.
    pub const LINKS_SET_CANDIDATES: &str = "wasl.links.set_candidates";
    /// Set (or clear, with `custom: null`) the custom connection command of a host, and dial
    /// again if the link is down.
    pub const LINK_SET_CONNECTION: &str = "wasl.link.set_connection";
    /// Dial a link that is down now (a parked or backing-off link tries at once).
    pub const LINK_RETRY: &str = "wasl.link.retry";
    /// One dial of a route that is closed again at once; nothing is stored.
    pub const LINK_TEST: &str = "wasl.link.test";
    /// The view of one link or of all.
    pub const LINK_STATUS: &str = "wasl.link.status";
    /// Claim the one interactive sign-in of a link's `needs_connection` episode
    /// ([`crate::ClaimSignIn`] → [`crate::SignInClaim`]).
    pub const LINK_CLAIM_SIGN_IN: &str = "wasl.link.claim_sign_in";
}

/// Topic names.
pub mod topics {
    /// [`super::LinksEvent`]s.
    pub const LINKS: &str = "wasl.links";
}

/// The routes the links service is registered under in a `ServiceMux` (more specific than
/// [`crate::ROUTES`], so they win over the node's `wasl.` prefix).
pub const LINK_ROUTES: &[&str] = &["wasl.links.", "wasl.link.", topics::LINKS];

/// Where and as whom an ssh route connects (mirrors `wasit_control::ssh::SshTarget`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkTarget {
    /// Host name, address or ssh config alias.
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub port: Option<u16>,
    /// `-J` hops.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jump: Vec<String>,
    /// Default: `<links dir>/<host>/id_ed25519`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub identity_file: Option<String>,
    /// Default: `<links dir>/<host>/known_hosts` (entries under the alias `wasl-<host>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub known_hosts_file: Option<String>,
    /// Extra `-o` options.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
}

fn default_program() -> String {
    "wasl".into()
}

/// One way to reach a host: an ssh target and the program run there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkCandidate {
    pub target: LinkTarget,
    /// The Wasl executable on the far host (default `wasl`).
    #[serde(default = "default_program")]
    pub program: String,
}

/// What a node stores about its link to one host (`<links dir>/<host>/link.json`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkFile {
    #[serde(default)]
    pub candidates: Vec<LinkCandidate>,
    /// A command that replaces every candidate: its argv, to which
    /// `wasl bridge --peer --from <A> --to <B>` is appended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub custom: Option<Vec<String>>,
    /// The candidate that connected last; tried first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub last_good: Option<LinkCandidate>,
}

/// Which side opened a connected link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum LinkDirection {
    /// This node dialed it.
    Dialed,
    /// The other host dialed this node.
    Inbound,
}

/// Why a link waits for someone to give it a (working) connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum NeedsConnectionCode {
    /// Every route kept failing until the backoff ran out.
    Unreachable,
    /// No candidate and no custom connection.
    NoCandidates,
    /// The route reached a different host than the one dialed.
    WrongHost,
    /// The far host refused the credentials.
    Auth,
    /// The far host's key is unknown or changed.
    HostKey,
    /// The route reached a cluster node of the host's shared home, which could not go on to
    /// the host's own node without a prompt.
    Hop,
}

/// Why a link gave up for a reason a new route does not fix by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum LinkFailedCode {
    /// The local connection command could not be started.
    Spawn,
    /// The far node speaks an incompatible protocol.
    Incompatible,
    /// The far bridge could not reach or start its daemon.
    BridgeUnavailable,
    /// The route is misconfigured (the far program is missing, unexpected output, …).
    Config,
}

/// A link's state as shown to a user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LinkStateView {
    /// Not wanted (no edge and nothing owed) and not connected.
    Idle,
    Connecting,
    Connected {
        direction: LinkDirection,
    },
    Reconnecting {
        /// When the next attempt starts (ms since the Unix epoch).
        next_at_ms: u64,
    },
    NeedsConnection {
        code: NeedsConnectionCode,
    },
    Failed {
        code: LinkFailedCode,
    },
}

/// One link.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkView {
    pub host: String,
    #[serde(flatten)]
    pub state: LinkStateView,
    /// Node-to-node messages waiting for this host (deliveries, withdrawals, reports).
    pub owed: u32,
    /// Where a shared ssh connection to this host is looked for: while an ssh master listens
    /// at this path the link rides it first (and a master appearing there dials a link that
    /// waits). Rides the full login of whoever started the master, not the pair key.
    pub master_path: String,
    /// Counts the link's entries into `needs_connection` (0 before the first): one interactive
    /// sign-in is offered per episode (`wasl.link.claim_sign_in`).
    #[serde(default)]
    pub episode: u64,
}

/// An event of [`topics::LINKS`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum LinksEvent {
    /// Every known link; always the first event of a subscription.
    Snapshot {
        links: Vec<LinkView>,
    },
    Changed {
        link: LinkView,
    },
    /// The link is no longer known (not wanted, not connected).
    Removed {
        host: String,
    },
}

/// A route to test with [`methods::LINK_TEST`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum LinkRoute {
    Candidate(LinkCandidate),
    Custom(Vec<String>),
}

/// [`methods::LINKS_SET_CANDIDATES`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SetCandidatesRequest {
    pub host: String,
    pub candidates: Vec<LinkCandidate>,
}

/// [`methods::LINK_SET_CONNECTION`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct SetConnectionRequest {
    pub host: String,
    /// `None` removes the custom connection (the candidates apply again).
    #[serde(default)]
    pub custom: Option<Vec<String>>,
}

/// [`methods::LINK_RETRY`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkHostRequest {
    pub host: String,
}

/// [`methods::LINK_TEST`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkTestRequest {
    pub host: String,
    /// The route to try; `None`: the routes the link itself would try, in its order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub route: Option<LinkRoute>,
}

/// Result of [`methods::LINK_TEST`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkTestOutcome {
    pub ok: bool,
    /// What failed, as a code (`unreachable`, `auth`, `host_key`, `wrong_host`, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub code: Option<String>,
    /// The failure in the words of ssh or the far side.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub detail: Option<String>,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub ms: u64,
}

/// [`methods::LINK_STATUS`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinkStatusRequest {
    /// One host; `None`: every known link.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub host: Option<String>,
}

/// Result of [`methods::LINK_STATUS`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS))]
pub struct LinksStatus {
    pub links: Vec<LinkView>,
}

/// What a peer bridge writes first on a node's peer endpoint: who dials and whom it means.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerOpen {
    pub from: String,
    /// The host the dialer meant to reach; `None`: whoever serves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

/// The preamble line (`{"peer_open":{…}}\n`) of a peer connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerOpenLine {
    pub peer_open: PeerOpen,
}

/// Longest preamble line a node reads (newline included).
pub const PEER_OPEN_MAX: usize = 4096;

impl PeerOpenLine {
    /// The line as written: JSON and a newline.
    pub fn encode(&self) -> Vec<u8> {
        let mut v = serde_json::to_vec(self).unwrap_or_default();
        v.push(b'\n');
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn views_and_events_have_their_wire_shape() {
        let v = LinkView {
            host: "b".into(),
            state: LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::NoCandidates,
            },
            owed: 2,
            master_path: "/run/ssh/l-0".into(),
            episode: 3,
        };
        assert_eq!(
            serde_json::to_value(&v).unwrap(),
            serde_json::json!({"host":"b","state":"needs_connection","code":"no_candidates","owed":2,"master_path":"/run/ssh/l-0","episode":3})
        );
        let e = LinksEvent::Changed {
            link: LinkView {
                host: "b".into(),
                state: LinkStateView::Connected {
                    direction: LinkDirection::Inbound,
                },
                owed: 0,
                master_path: String::new(),
                episode: 0,
            },
        };
        let j = serde_json::to_value(&e).unwrap();
        assert_eq!(j["event"], "changed");
        assert_eq!(j["link"]["direction"], "inbound");
        assert_eq!(serde_json::from_value::<LinksEvent>(j).unwrap(), e);
        let c: LinkCandidate =
            serde_json::from_value(serde_json::json!({"target":{"address":"h"}})).unwrap();
        assert_eq!(c.program, "wasl");
    }

    #[test]
    fn the_preamble_is_one_json_line() {
        let l = PeerOpenLine {
            peer_open: PeerOpen {
                from: "a".into(),
                to: Some("b".into()),
            },
        };
        let bytes = l.encode();
        assert_eq!(bytes.last(), Some(&b'\n'));
        assert_eq!(
            serde_json::from_slice::<PeerOpenLine>(&bytes[..bytes.len() - 1]).unwrap(),
            l
        );
    }
}
