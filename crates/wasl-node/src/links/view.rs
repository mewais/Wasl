//! How a dialed link's supervisor state reads to a user ([`LinkStateView`]), given how its last
//! attempt failed ([`AttemptCode`]).

use std::time::UNIX_EPOCH;

use wasit_control::{codes, CommandFailureKind, ConnectError, LinkState};
use wasl_proto::{LinkDirection, LinkFailedCode, LinkStateView, NeedsConnectionCode};

/// How one attempt to reach a host failed, in the terms of the link's view. Each class matches
/// what the supervisor does with the error, so a parked state can be told apart by the code of
/// the attempt that parked it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptCode {
    /// No route to try (the supervisor parks).
    NoCandidates,
    /// The route reached another host (parks).
    WrongHost,
    /// The route reached a cluster node that could not hop on to the host without a prompt
    /// (parks).
    HopFailed,
    /// Worth retrying (the supervisor backs off; failing past the backoff means unreachable).
    Retryable,
    /// The far bridge could not reach its daemon (backs off, parks after a few in a row).
    BridgeUnavailable,
    /// Credentials refused (parks as needing a person).
    Auth,
    /// Host key unknown or changed (parks as needing a person).
    HostKey,
    /// The local command cannot be started (parks).
    Spawn,
    /// The route is misconfigured or the far program missing (parks).
    Config,
    /// Different protocol (parks).
    Incompatible,
}

impl AttemptCode {
    pub fn of(e: &ConnectError) -> AttemptCode {
        match e {
            ConnectError::Refused(r) if r.code == codes::WRONG_HOST => AttemptCode::WrongHost,
            ConnectError::Refused(r) if r.code == codes::HOP_FAILED => AttemptCode::HopFailed,
            ConnectError::Refused(r) if r.code == wasl_proto::codes::CONFIG => AttemptCode::Config,
            ConnectError::Refused(r) if r.code == codes::BRIDGE_UNAVAILABLE => {
                AttemptCode::BridgeUnavailable
            }
            ConnectError::Incompatible { .. } => AttemptCode::Incompatible,
            ConnectError::Spawn(_) => AttemptCode::Spawn,
            ConnectError::Command { kind, .. } => match kind {
                CommandFailureKind::HostKeyUnknown | CommandFailureKind::HostKeyChanged => {
                    AttemptCode::HostKey
                }
                k if k.needs_human() => AttemptCode::Auth,
                CommandFailureKind::CommandNotFound => AttemptCode::Config,
                k if k.is_configuration() => AttemptCode::Config,
                _ => AttemptCode::Retryable,
            },
            _ => AttemptCode::Retryable,
        }
    }

    /// A failure the supervisor retries on its backoff (rather than parking at once).
    pub fn backs_off(self) -> bool {
        matches!(
            self,
            AttemptCode::Retryable | AttemptCode::BridgeUnavailable
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            AttemptCode::NoCandidates => "no_candidates",
            AttemptCode::WrongHost => "wrong_host",
            AttemptCode::HopFailed => "hop",
            AttemptCode::Retryable => "unreachable",
            AttemptCode::BridgeUnavailable => "bridge_unavailable",
            AttemptCode::Auth => "auth",
            AttemptCode::HostKey => "host_key",
            AttemptCode::Spawn => "spawn",
            AttemptCode::Config => "config",
            AttemptCode::Incompatible => "incompatible",
        }
    }

    /// What a link parked (`Failed`) after this failure shows. A retryable failure only parks
    /// a link when the backoff ran out: the host is unreachable by every route.
    fn parked(self) -> LinkStateView {
        use LinkStateView::{Failed, NeedsConnection};
        match self {
            AttemptCode::NoCandidates => NeedsConnection {
                code: NeedsConnectionCode::NoCandidates,
            },
            AttemptCode::WrongHost => NeedsConnection {
                code: NeedsConnectionCode::WrongHost,
            },
            AttemptCode::HopFailed => NeedsConnection {
                code: NeedsConnectionCode::Hop,
            },
            AttemptCode::Retryable => NeedsConnection {
                code: NeedsConnectionCode::Unreachable,
            },
            AttemptCode::Auth => NeedsConnection {
                code: NeedsConnectionCode::Auth,
            },
            AttemptCode::HostKey => NeedsConnection {
                code: NeedsConnectionCode::HostKey,
            },
            AttemptCode::BridgeUnavailable => Failed {
                code: LinkFailedCode::BridgeUnavailable,
            },
            AttemptCode::Spawn => Failed {
                code: LinkFailedCode::Spawn,
            },
            AttemptCode::Config => Failed {
                code: LinkFailedCode::Config,
            },
            AttemptCode::Incompatible => Failed {
                code: LinkFailedCode::Incompatible,
            },
        }
    }
}

/// The view of a link this node dials, in supervisor state `state`, whose last attempt failed
/// with `last` (`None`: it did not fail, or none was made).
pub(crate) fn dialed_view(state: &LinkState, last: Option<AttemptCode>) -> LinkStateView {
    match state {
        LinkState::Connecting { .. } | LinkState::Provisioning { .. } => LinkStateView::Connecting,
        LinkState::Connected { .. } => LinkStateView::Connected {
            direction: LinkDirection::Dialed,
        },
        LinkState::Reconnecting { next_at, .. } => LinkStateView::Reconnecting {
            next_at_ms: next_at
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
        },
        LinkState::AuthNeeded { problem, .. } => LinkStateView::NeedsConnection {
            code: match problem {
                CommandFailureKind::HostKeyUnknown | CommandFailureKind::HostKeyChanged => {
                    NeedsConnectionCode::HostKey
                }
                _ => NeedsConnectionCode::Auth,
            },
        },
        LinkState::Incompatible { .. } => LinkStateView::Failed {
            code: LinkFailedCode::Incompatible,
        },
        LinkState::Failed { .. } => last.unwrap_or(AttemptCode::Config).parked(),
        LinkState::Stopped => LinkStateView::Idle,
    }
}

/// The view's state and code as record fields.
pub(crate) fn view_codes(v: &LinkStateView) -> (&'static str, Option<String>) {
    match v {
        LinkStateView::Idle => ("idle", None),
        LinkStateView::Connecting => ("connecting", None),
        LinkStateView::Connected { direction } => ("connected", Some(word(direction))),
        LinkStateView::Reconnecting { .. } => ("reconnecting", None),
        LinkStateView::NeedsConnection { code } => ("needs_connection", Some(word(code))),
        LinkStateView::Failed { code } => ("failed", Some(word(code))),
    }
}

/// The snake_case word a unit wire enum serializes to.
fn word<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_value(v)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};
    use wasit_control::RpcError;

    fn failed() -> LinkState {
        LinkState::Failed {
            reason: "x".into(),
            problem: None,
        }
    }

    #[test]
    fn a_parked_link_says_why_by_its_last_attempt() {
        assert_eq!(
            dialed_view(&failed(), Some(AttemptCode::Retryable)),
            LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::Unreachable
            }
        );
        assert_eq!(
            dialed_view(&failed(), Some(AttemptCode::WrongHost)),
            LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::WrongHost
            }
        );
        assert_eq!(
            dialed_view(&failed(), Some(AttemptCode::HopFailed)),
            LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::Hop
            }
        );
        assert_eq!(
            dialed_view(&failed(), Some(AttemptCode::Spawn)),
            LinkStateView::Failed {
                code: LinkFailedCode::Spawn
            }
        );
        let host_key = LinkState::AuthNeeded {
            problem: CommandFailureKind::HostKeyChanged,
            detail: String::new(),
            cause: None,
            held: false,
        };
        assert_eq!(
            dialed_view(&host_key, None),
            LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::HostKey
            }
        );
        let at = SystemTime::UNIX_EPOCH + Duration::from_millis(1234);
        assert_eq!(
            dialed_view(
                &LinkState::Reconnecting {
                    attempt: 1,
                    next_at: at,
                    last_error: String::new()
                },
                None
            ),
            LinkStateView::Reconnecting { next_at_ms: 1234 }
        );
        assert_eq!(dialed_view(&LinkState::Stopped, None), LinkStateView::Idle);
    }

    #[test]
    fn errors_are_classed_as_the_supervisor_treats_them() {
        let refused = |code: &str| ConnectError::Refused(RpcError::new(code, "m"));
        assert_eq!(
            AttemptCode::of(&refused(codes::WRONG_HOST)),
            AttemptCode::WrongHost
        );
        assert_eq!(
            AttemptCode::of(&refused(codes::HOP_FAILED)),
            AttemptCode::HopFailed
        );
        assert!(!AttemptCode::HopFailed.backs_off());
        assert!(AttemptCode::of(&refused(codes::BRIDGE_UNAVAILABLE)).backs_off());
        assert!(AttemptCode::of(&ConnectError::Timeout).backs_off());
        let cmd = |kind| ConnectError::Command {
            kind,
            exit_code: Some(255),
            stderr: String::new(),
        };
        assert!(AttemptCode::of(&cmd(CommandFailureKind::Unreachable)).backs_off());
        assert_eq!(
            AttemptCode::of(&cmd(CommandFailureKind::HostKeyUnknown)),
            AttemptCode::HostKey
        );
        assert_eq!(
            AttemptCode::of(&cmd(CommandFailureKind::AuthNeeded)),
            AttemptCode::Auth
        );
        assert_eq!(
            AttemptCode::of(&cmd(CommandFailureKind::CommandNotFound)),
            AttemptCode::Config
        );
    }

    #[test]
    fn view_codes_are_the_wire_words() {
        assert_eq!(
            view_codes(&LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::NoCandidates
            }),
            ("needs_connection", Some("no_candidates".to_string()))
        );
    }
}
