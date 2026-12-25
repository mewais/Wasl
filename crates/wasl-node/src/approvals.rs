//! Approvals the node holds itself (D3 of the standalone design): handoffs pending with
//! [`ApprovalVia::Elicitation`] and spawns asking the same way. They exist when no supervisor
//! can answer a gate (none attached) or there is no session to raise one on (an external
//! caller). The asking agent's MCP front-end asks its own client and answers
//! (`wasl.task.decide`, `wasl.spawn.decide`), and so may anyone watching the
//! [`topics::APPROVALS`](wasl_proto::topics::APPROVALS) topic (`wasl gates`); the first answer
//! wins, a later one is told `already_answered`.
//!
//! The topic is derived from the journal rather than kept as a list of its own: every change
//! of a task or spawn request is journaled, so the records published after a subscription's
//! snapshot are exactly the changes it has to report, and nothing can be held without showing.

use std::collections::BTreeSet;
use std::time::Duration;

use futures::StreamExt;
use serde_json::Value;
use tokio::sync::broadcast;
use wasit_control::{CloseReason, Cursor, EventStream, RpcError};
use wasit_diag::{Code, Ident};
use wasl_proto::diag::{emit, WaslEvent};
use wasl_proto::{
    codes, handoff_choices, spawn_choices, Approval, ApprovalKind, ApprovalVia, ApprovalsEvent,
    DecideAck, End, EndCode, SpawnDecide, SpawnDecision, TaskState, APPROVAL_SUMMARY_MAX,
};

use crate::journal::{Entry, Rec};
use crate::node::{err, now_ms, Node};
use crate::state::{OutPersist, SpawnPersist, SpawnPhase, State};

/// At most [`APPROVAL_SUMMARY_MAX`] characters of `s` (an ellipsis marks a cut).
fn summary(s: &str) -> String {
    if s.chars().count() <= APPROVAL_SUMMARY_MAX {
        return s.to_string();
    }
    let mut out: String = s.chars().take(APPROVAL_SUMMARY_MAX - 1).collect();
    out.push('…');
    out
}

fn held_handoff(st: &State, o: &OutPersist) -> Option<Approval> {
    let TaskState::PendingApproval {
        via: ApprovalVia::Elicitation,
    } = o.state
    else {
        return None;
    };
    let t = &o.task;
    Some(Approval {
        id: t.id.to_string(),
        kind: ApprovalKind::Handoff,
        from: t.from.clone(),
        from_name: st.name_of(&t.from),
        to_name: o.to_name.clone(),
        summary: summary(&t.instruction),
        choices: handoff_choices(),
    })
}

fn held_spawn(s: &SpawnPersist) -> Option<Approval> {
    if !s.phase.is_held() {
        return None;
    }
    let plan = s.plan.as_ref()?;
    Some(Approval {
        id: s.request_id.clone(),
        kind: ApprovalKind::Spawn,
        from: s.from.clone(),
        from_name: plan.from.clone(),
        to_name: plan.name.clone(),
        summary: summary(&plan.role),
        choices: spawn_choices(),
    })
}

/// How a no-longer-held task's approval ended, for [`ApprovalsEvent::Resolved`].
fn handoff_resolution(state: &TaskState) -> &'static str {
    match state {
        TaskState::Denied { .. } => "denied",
        TaskState::Cancelled { .. } => "cancelled",
        TaskState::Expired => "expired",
        TaskState::Failed { .. } => "failed",
        _ => "allowed",
    }
}

/// How a no-longer-held spawn's approval ended, for [`ApprovalsEvent::Resolved`].
fn spawn_resolution(phase: &SpawnPhase) -> &'static str {
    match phase {
        SpawnPhase::Failed { end, .. } => match end.code {
            EndCode::Denied => "denied",
            EndCode::DeadlinePassed => "expired",
            EndCode::Cancelled => "cancelled",
            _ => "withdrawn",
        },
        _ => "allowed",
    }
}

/// What one journal record means for the held approvals: `(id, Some(approval))` while held,
/// `(id, None)` once not. `None` for a record that is not a task or spawn request.
fn change(st: &State, rec: &Rec) -> Option<(String, Result<Approval, &'static str>)> {
    match rec {
        Rec::Out(o) => Some((
            o.task.id.to_string(),
            held_handoff(st, o).ok_or_else(|| handoff_resolution(&o.state)),
        )),
        Rec::Spawn(s) => Some((
            s.request_id.clone(),
            held_spawn(s).ok_or_else(|| spawn_resolution(&s.phase)),
        )),
        _ => None,
    }
}

/// Per subscriber: what it has been shown, and the revision its snapshot was taken at.
struct Shown {
    ids: BTreeSet<String>,
    rev: u64,
}

impl Shown {
    /// The event `e` makes for this subscriber, if any. A record no newer than the snapshot
    /// is already in it (the journal publishes after the state changed).
    fn event(&mut self, node: &Node, e: &Entry) -> Option<ApprovalsEvent> {
        if e.rev <= self.rev {
            return None;
        }
        let st = node.lock();
        let (id, now) = change(&st, &e.rec)?;
        match now {
            Ok(item) if self.ids.insert(id.clone()) => Some(ApprovalsEvent::Added { item }),
            Ok(_) => None,
            Err(by) if self.ids.remove(&id) => Some(ApprovalsEvent::Resolved {
                id,
                by: by.to_string(),
            }),
            Err(_) => None,
        }
    }
}

impl Node {
    /// Every approval held now.
    pub fn approvals(&self) -> Vec<Approval> {
        approvals_of(&self.lock())
    }

    /// `wasl.approvals`: a snapshot, then each approval added or resolved. Not resumable.
    pub(crate) fn subscribe_approvals(&self) -> EventStream {
        // Snapshot and live feed taken under the state lock: every change after the snapshot
        // has a newer revision and is published after it.
        let (items, rev, live) = {
            let st = self.lock();
            let (_, live) = self.inner.journal.subscribe(Some(u64::MAX));
            (approvals_of(&st), st.rev, live)
        };
        let shown = Shown {
            ids: items.iter().map(|a| a.id.clone()).collect(),
            rev,
        };
        let head = futures::stream::iter([ApprovalsEvent::Snapshot { items }]).map(Ok);
        let node = self.clone();
        let tail = futures::stream::unfold(Some((live, shown, node)), |state| async move {
            let (mut rx, mut shown, node) = state?;
            loop {
                match rx.recv().await {
                    Ok(e) => {
                        if let Some(ev) = shown.event(&node, &e) {
                            return Some((Ok(ev), Some((rx, shown, node))));
                        }
                    }
                    // A subscriber that fell behind gets `Lagged` and its stream ends.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        return Some((Err(CloseReason::Lagged), None))
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        });
        head.chain(tail)
            .enumerate()
            .filter_map(|(i, item)| {
                let item = item.map(|ev| serde_json::to_value(ev).unwrap_or(Value::Null));
                futures::future::ready(Some(item.map(|v| (Cursor::from_u64(i as u64), v))))
            })
            .boxed()
    }

    /// For a request the node holds for approval: the error that tells its caller to ask the
    /// human and answer with `wasl.spawn.decide` (data: the plan to show).
    pub(crate) fn needs_approval(&self, id: &str) -> Option<RpcError> {
        let st = self.lock();
        let r = st.spawns.get(id)?;
        if !r.p.phase.is_held() {
            return None;
        }
        let plan = serde_json::to_value(r.p.plan.as_ref()?).ok()?;
        Some(
            err(
                codes::SPAWN_NEEDS_APPROVAL,
                format!(
                    "spawning {} needs the human's approval: ask them, answer with \
                     wasl.spawn.decide, then send this request again",
                    r.p.spec.name
                ),
            )
            .with_data(plan),
        )
    }

    /// Keep a held request until it is answered, withdrawn or its deadline passes (the one
    /// timer here is that deadline).
    pub(crate) fn hold_spawn(&self, id: String) {
        let deadline = {
            let st = self.lock();
            st.spawns
                .get(&id)
                .and_then(|r| r.p.deadline_for_phase(&r.p.phase))
        };
        let Some(d) = deadline else { return };
        let node = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(d.saturating_sub(now_ms()))).await;
            node.withdraw_spawn(
                &id,
                End::new(EndCode::DeadlinePassed),
                "the spawn request was withdrawn: its deadline passed before anyone answered"
                    .into(),
            )
            .await;
        });
    }

    /// `wasl.spawn.decide`: answer a held spawn request. The first answer wins.
    pub async fn decide_spawn(&self, req: SpawnDecide) -> Result<DecideAck, RpcError> {
        if req.decision == SpawnDecision::Policy {
            return Err(RpcError::invalid_params(
                "`policy` is not an answer: allow or deny",
            ));
        }
        self.local_session(&req.from)?;
        let me = self.me(&req.from);
        {
            let st = self.lock();
            let r = st.spawns.get(&req.request_id).ok_or_else(|| {
                RpcError::invalid_params(format!("no spawn request {}", req.request_id))
            })?;
            if r.p.from != me {
                return Err(RpcError::invalid_params(format!(
                    "spawn request {} belongs to another session",
                    req.request_id
                )));
            }
            if matches!(r.p.phase, SpawnPhase::Asking { .. }) && !r.p.phase.is_held() {
                return Err(err(
                    codes::INVALID_STATE,
                    "this spawn is asked on its session's gate: answer the gate",
                ));
            }
        }
        let choice = req.decision.to_gate().choice;
        let answered = self.answer_spawn(&req.request_id, req.decision).await;
        if answered {
            emit(WaslEvent::SpawnDecided {
                request: Ident::new(&req.request_id),
                choice: Code::new(&choice),
            });
        }
        Ok(DecideAck {
            already_answered: !answered,
        })
    }
}

fn approvals_of(st: &State) -> Vec<Approval> {
    let mut v: Vec<Approval> = st
        .out
        .values()
        .filter_map(|r| held_handoff(st, &r.p))
        .chain(st.spawns.values().filter_map(|r| held_spawn(&r.p)))
        .collect();
    v.sort_by(|a, b| a.id.cmp(&b.id));
    v
}
