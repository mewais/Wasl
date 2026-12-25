//! External agents: CLI sessions this host's Wasit does not run (a person's own `claude` or
//! `kilo` with `wasl mcp --name <agent>`), attached under a name.
//!
//! An external agent can do what any agent does through its MCP front-end — list peers,
//! delegate, message, spawn — but nothing can prompt it: there is no session to deliver a task
//! to or to raise a gate on. So a delegation to it is refused (`not_promptable`), a topology
//! may not make it an edge's target, and its approvals are always held by the node
//! (`wasl.approvals`), never raised as gates.
//!
//! The same name always maps to the same session id (a hash of the name), so a restarted CLI
//! keeps its address and its place in a workstream (`wasl.toml` names it). The name is
//! journaled with the id so the node knows the id is external across restarts.

use serde::{Deserialize, Serialize};
use wasit_control::RpcError;
use wasit_diag::Ident;
use wasit_runtime::wire::SessionId;
use wasl_proto::diag::{emit, WaslEvent};
use wasl_proto::{codes, ExternalAttach, ExternalAttached};

use crate::journal::{durable, Rec};
use crate::node::{err, journal_err, now_ms, Node};

/// An attached external agent (journaled).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct External {
    pub name: String,
    pub session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub attached_ms: u64,
}

/// The session id of the external agent `name`: FNV-1a (64-bit) of the name, its low 60 bits
/// in the session id alphabet. A fixed function, not `std`'s hasher, whose output may change
/// between Rust releases: the id must stay the same across upgrades.
pub fn external_session_id(name: &str) -> SessionId {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in "wasl-external:".bytes().chain(name.bytes()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let s: String = (0..12)
        .map(|i| ALPHABET[((h >> (i * 5)) & 31) as usize] as char)
        .collect();
    SessionId::parse(&s).expect("12 characters of the session id alphabet")
}

impl Node {
    /// `wasl.external.attach`.
    pub async fn attach_external(&self, req: ExternalAttach) -> Result<ExternalAttached, RpcError> {
        let name = req.name.trim();
        if name.is_empty() {
            return Err(RpcError::invalid_params("an external agent needs a name"));
        }
        let sid = external_session_id(name);
        if self.inner.sessions.snapshot(&sid).is_ok() {
            return Err(err(
                codes::EXTERNAL_TAKEN,
                format!(
                    "session {sid} on host {} is run by Wasit and holds the id of the external \
                     name {name:?}: choose another name",
                    self.host_id()
                ),
            ));
        }
        let rec = External {
            name: name.to_string(),
            session: sid.to_string(),
            driver: req.driver.filter(|d| !d.trim().is_empty()),
            cwd: req.cwd.filter(|c| !c.trim().is_empty()),
            attached_ms: now_ms(),
        };
        let ack = {
            let mut st = self.lock();
            let same = st
                .externals
                .get(&rec.session)
                .is_some_and(|x| x.name == rec.name && x.driver == rec.driver && x.cwd == rec.cwd);
            if same {
                None
            } else {
                st.externals.insert(rec.session.clone(), rec.clone());
                let rev = st.next_rev();
                Some(self.inner.journal.submit(
                    rev,
                    rec.attached_ms,
                    Rec::External(Box::new(rec.clone())),
                ))
            }
        };
        if let Some(a) = ack {
            durable(a).await.map_err(journal_err)?;
        }
        emit(WaslEvent::ExternalAttached {
            session: Ident::new(&rec.session),
        });
        Ok(ExternalAttached {
            agent: self.me(&rec.session),
            session: rec.session,
        })
    }

    /// Whether `session` is an external agent of this host.
    pub fn is_external(&self, session: &str) -> bool {
        self.lock().externals.contains_key(session)
    }

    /// The refusal of a task or edge whose target is the external agent `to` (on this host).
    pub(crate) fn not_promptable(&self, to: &str) -> RpcError {
        err(
            codes::NOT_PROMPTABLE,
            format!(
                "{}/{to} is an external agent (a CLI session Wasl does not run): it can send \
                 work, but nothing can prompt it",
                self.host_id()
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_always_maps_to_the_same_valid_id() {
        let a = external_session_id("lead");
        assert_eq!(a, external_session_id("lead"));
        assert_ne!(a, external_session_id("lead2"));
        assert_eq!(a.as_str().len(), 12);
        // Pinned: changing the function would move every external agent's address.
        assert_eq!(a.as_str(), "wlynax3lhhjv");
    }
}
