//! Approvals the node holds itself (no supervisor attached): this front-end asks its client
//! (MCP elicitation), or — `--approval tool-permission` — counts the client's own permission
//! prompt for the tool call as the human's answer, or denies saying how to get an approver.

use rmcp::model::{CreateElicitationRequestParam, ElicitationAction, ElicitationSchema};
use rmcp::{Peer, RoleServer};

/// How this front-end answers approvals the node holds (`--approval`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalMode {
    /// Ask the user through MCP elicitation (also what happens without `--approval` when the
    /// client supports it).
    Elicitation,
    /// The client already asked the user before running the tool (e.g. Kilo with permission
    /// `ask` for `wasl_*`): approve once.
    ToolPermission,
}

impl ApprovalMode {
    pub fn parse(s: &str) -> Result<ApprovalMode, String> {
        match s {
            "elicitation" => Ok(ApprovalMode::Elicitation),
            "tool-permission" => Ok(ApprovalMode::ToolPermission),
            other => Err(format!(
                "unknown approval mode {other:?}; use elicitation or tool-permission"
            )),
        }
    }
}

/// Why an approval was denied when nobody can answer it (D4).
pub const NO_APPROVER: &str = "no supervisor answers this approval and this client cannot ask \
     the user: attach `wasl gates`, or configure Kilo permission ask + `--approval \
     tool-permission`";

/// The human's answer to one approval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    AllowOnce,
    Deny(String),
}

/// Answer `question` (accepting means "allow once") as `mode` says.
pub(crate) async fn ask(
    mode: Option<ApprovalMode>,
    peer: &Peer<RoleServer>,
    question: String,
) -> Verdict {
    if mode == Some(ApprovalMode::ToolPermission) {
        return Verdict::AllowOnce;
    }
    let can_ask = peer
        .peer_info()
        .is_some_and(|c| c.capabilities.elicitation.is_some());
    if !can_ask {
        return Verdict::Deny(NO_APPROVER.into());
    }
    let param = CreateElicitationRequestParam {
        message: question,
        requested_schema: ElicitationSchema::builder()
            .build()
            .unwrap_or_else(|_| ElicitationSchema::builder().build_unchecked()),
    };
    match peer.create_elicitation(param).await {
        Ok(r) if r.action == ElicitationAction::Accept => Verdict::AllowOnce,
        Ok(_) => Verdict::Deny("declined by the user".into()),
        Err(e) => Verdict::Deny(format!("could not ask the user: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approval_modes_parse() {
        assert_eq!(
            ApprovalMode::parse("elicitation"),
            Ok(ApprovalMode::Elicitation)
        );
        assert_eq!(
            ApprovalMode::parse("tool-permission"),
            Ok(ApprovalMode::ToolPermission)
        );
        assert!(ApprovalMode::parse("yes").is_err());
        assert!(NO_APPROVER.contains("attach `wasl gates`"));
    }
}
