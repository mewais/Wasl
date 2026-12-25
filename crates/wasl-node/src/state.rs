//! The node's in-memory state (owned behind one `std::sync::Mutex`, never held across an
//! await) and the persisted shapes of its records.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use wasit_core::Usage;
use wasl_proto::{
    AgentId, ApprovalVia, CancelRemoteRequest, Edge, EdgePolicy, End, EndCode, NodeMember,
    PeerCard, SpawnDecision, SpawnEnded, SpawnLaunched, SpawnPlan, SpawnReply, SpawnSpec, Task,
    TaskBrief, TaskId, TaskState, TaskView, Topology,
};

/// A handoff gate raised on the sending session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateInfo {
    pub request_id: String,
    /// The raise was journaled by the session (else it must be raised again on recovery).
    pub raised: bool,
    /// The session's event cursor right before the raise (the watcher replays from it).
    pub cursor: u64,
}

/// A task this node's session delegated.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutPersist {
    pub task: Task,
    pub state: TaskState,
    pub updated_ms: u64,
    #[serde(default)]
    pub to_name: String,
    /// The receiving host has taken custody.
    #[serde(default)]
    pub delivered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<GateInfo>,
    /// A withdrawal still to be forwarded to the receiving host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelRemoteRequest>,
    /// How long the task has once it is approved (ms). None = legacy records whose deadline ran
    /// from creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_span_ms: Option<u64>,
    /// When the deadline clock started (approval/queueing). None while it still waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_started_ms: Option<u64>,
    /// Optional cap (the delegating task's own deadline).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_cap_ms: Option<u64>,
}

/// Where the receiver's turn for a task starts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnMark {
    /// The session's event cursor right before the prompt was sent.
    pub cursor: u64,
    pub usage_before: Usage,
}

/// A task this node's session works on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InPersist {
    pub task: Task,
    pub state: TaskState,
    pub updated_ms: u64,
    /// The sending host acknowledged the current state.
    #[serde(default)]
    pub reported: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnMark>,
    /// The sender withdrew the task while it was running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelRemoteRequest>,
}

pub struct OutRec {
    pub p: OutPersist,
    pub rev: u64,
    pub watch: watch::Sender<TaskState>,
}

impl OutRec {
    pub fn brief(&self) -> TaskBrief {
        TaskBrief {
            id: self.p.task.id.clone(),
            to: self.p.task.to.clone(),
            to_name: self.p.to_name.clone(),
            mode: self.p.task.mode,
            state: self.p.state.clone(),
        }
    }

    pub fn view(&self) -> TaskView {
        TaskView {
            task: self.p.task.clone(),
            state: self.p.state.clone(),
            updated_ms: self.p.updated_ms,
        }
    }
}

impl OutPersist {
    fn planned_deadline(&self, start_ms: u64) -> Option<u64> {
        let span = self.deadline_span_ms?;
        let raw = start_ms.saturating_add(span);
        Some(self.deadline_cap_ms.map_or(raw, |cap| raw.min(cap)))
    }

    /// Start the deadline clock (idempotent). Legacy records without a span keep their original
    /// absolute deadline.
    pub fn start_deadline(&mut self, start_ms: u64) {
        if self.deadline_span_ms.is_none() {
            return;
        }
        if self.deadline_started_ms.is_none() {
            self.deadline_started_ms = Some(start_ms);
        }
        if let Some(d) = self.planned_deadline(self.deadline_started_ms.unwrap_or(start_ms)) {
            self.task.deadline_ms = d;
        }
    }

    /// Move the record to `state`. Any exit from a pending approval starts the deadline clock at
    /// `now_ms`, so the approval wait never counts against the task's span; entering `Queued`
    /// starts it too. Legacy records without a span get one derived from their absolute deadline.
    pub fn set_state(&mut self, state: TaskState, now_ms: u64) {
        let leaving_approval = matches!(self.state, TaskState::PendingApproval { .. })
            && !matches!(state, TaskState::PendingApproval { .. });
        if leaving_approval || matches!(state, TaskState::Queued) {
            if self.deadline_span_ms.is_none() {
                let span = self.task.deadline_ms.saturating_sub(self.task.created_ms);
                if span > 0 {
                    self.deadline_span_ms = Some(span);
                }
            }
            self.start_deadline(now_ms);
        }
        self.state = state;
    }

    /// The absolute deadline to enforce for this record in `state`. Pending approvals have no
    /// running clock until it is started.
    pub fn deadline_for_state(&self, state: &TaskState) -> Option<u64> {
        if matches!(state, TaskState::PendingApproval { .. }) {
            return None;
        }
        match self.deadline_span_ms {
            Some(_) => {
                let start = self.deadline_started_ms.unwrap_or(self.task.created_ms);
                self.planned_deadline(start)
            }
            None => Some(self.task.deadline_ms),
        }
    }
}

pub struct InRec {
    pub p: InPersist,
    pub rev: u64,
    /// Signals the worker that `p.cancel` was set.
    pub cancel: watch::Sender<Option<CancelRemoteRequest>>,
}

impl InRec {
    pub fn view(&self) -> TaskView {
        TaskView {
            task: self.p.task.clone(),
            state: self.p.state.clone(),
            updated_ms: self.p.updated_ms,
        }
    }
}

/// Where a spawn request stands.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum SpawnPhase {
    /// Waiting for the human: through a spawn gate (being) raised on the calling session
    /// (`via: gate`), or held by the node until someone answers with `wasl.spawn.decide`
    /// (`via: elicitation`: no supervisor, or an external caller; `gate` is then never raised).
    Asking {
        gate: GateInfo,
        /// Records written before held approvals existed are gates.
        #[serde(default = "via_gate")]
        via: ApprovalVia,
    },
    /// Approved; the supervisor is asked to launch it.
    Launching {
        decision: SpawnDecision,
    },
    /// Launched; the first task (if any) is still to be delegated.
    Launched {
        decision: SpawnDecision,
        launched: SpawnLaunched,
    },
    Done {
        reply: SpawnReply,
    },
    /// Ended without a launch. `code` and `message` are what the asking agent's call fails
    /// with; `end` says why, from Wasl's fixed vocabulary (and `message` is its detail). A
    /// record written before endings were recorded has no `end`: it reads as unrecorded.
    Failed {
        code: String,
        message: String,
        #[serde(default = "End::unrecorded")]
        end: End,
    },
}

fn via_gate() -> ApprovalVia {
    ApprovalVia::Gate
}

impl SpawnPhase {
    /// Whether the node holds this request for an answer through `wasl.spawn.decide`.
    pub fn is_held(&self) -> bool {
        matches!(
            self,
            SpawnPhase::Asking {
                via: ApprovalVia::Elicitation,
                ..
            }
        )
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, SpawnPhase::Done { .. } | SpawnPhase::Failed { .. })
    }

    /// A failure for `end`: the agent's error code follows from it, `message` is its detail.
    pub fn failed(end: End, message: impl Into<String>) -> SpawnPhase {
        SpawnPhase::Failed {
            code: end.rpc_code(),
            message: message.into(),
            end,
        }
    }
}

/// A spawn request of one of this node's sessions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpawnPersist {
    pub request_id: String,
    pub from: AgentId,
    pub spec: SpawnSpec,
    /// What the supervisor resolved the request into; none when it refused to plan one.
    #[serde(default)]
    pub plan: Option<SpawnPlan>,
    pub phase: SpawnPhase,
    pub updated_ms: u64,
    /// The inbound task the caller was working on when it asked: the spawn is for it, so it
    /// is refused once that task is no longer running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub for_task: Option<TaskId>,
    /// The spawn's deadline (ms since the epoch), fixed at request time: the first task's
    /// deadline, capped by `for_task`'s. Approval after it is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    /// How long the spawn has once approved (ms). None = legacy behaviour (deadline from
    /// request time).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_span_ms: Option<u64>,
    /// When the spawn's deadline clock started (approval). None while it still asks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_started_ms: Option<u64>,
    /// Optional cap (the caller's task deadline).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_cap_ms: Option<u64>,
}

impl SpawnPersist {
    /// The request's ending, once it has reached a final state.
    pub fn ended(&self) -> Option<SpawnEnded> {
        let (end, detail) = match &self.phase {
            SpawnPhase::Done { .. } => (End::new(EndCode::Launched), None),
            SpawnPhase::Failed { message, end, .. } => (end.clone(), wasl_proto::bounded(message)),
            _ => return None,
        };
        Some(SpawnEnded {
            request_id: self.request_id.clone(),
            from: self.from.clone(),
            name: self.spec.name.clone(),
            ended_ms: self.updated_ms,
            end,
            detail,
        })
    }

    fn planned_deadline(&self, start_ms: u64) -> Option<u64> {
        match (self.deadline_span_ms, self.deadline_cap_ms) {
            (Some(span), cap) => {
                let raw = start_ms.saturating_add(span);
                Some(cap.map_or(raw, |c| raw.min(c)))
            }
            (None, Some(cap)) => Some(cap),
            (None, None) => self.deadline_ms,
        }
    }

    pub fn start_deadline(&mut self, start_ms: u64) {
        if self.deadline_started_ms.is_none() {
            self.deadline_started_ms = Some(start_ms);
        }
        if let Some(d) = self.planned_deadline(self.deadline_started_ms.unwrap_or(start_ms)) {
            self.deadline_ms = Some(d);
        }
    }

    pub fn deadline_for_phase(&self, phase: &SpawnPhase) -> Option<u64> {
        match (self.deadline_span_ms, phase) {
            (Some(_), SpawnPhase::Asking { .. }) if self.deadline_started_ms.is_none() => None,
            // No recorded start: `deadline_ms` is already the absolute (preview) deadline, so it
            // stands as is rather than being re-planned from it.
            _ => match self.deadline_started_ms {
                Some(start) => self.planned_deadline(start),
                None => self.deadline_ms,
            },
        }
    }
}

pub struct SpawnRec {
    pub p: SpawnPersist,
    pub watch: watch::Sender<SpawnPhase>,
    /// `wasl.spawn` calls waiting for this request right now (not journaled: after a restart
    /// the caller re-sends the call). When the last one goes away while the request still
    /// asks the human, the request is withdrawn unless one comes back within
    /// `NodeConfig::spawn_reattach_grace`.
    pub waiters: watch::Sender<usize>,
    /// Set by `wasl.spawn.cancel` once the request was decided: a launch still waiting for
    /// its launcher's route gives up (a launch call already in flight is not taken back).
    /// Not journaled: the cancel is the caller's, gone with it on a restart.
    pub cancel: watch::Sender<bool>,
}

/// Per receiving session: FIFO of queued tasks and the one being worked on.
#[derive(Default)]
pub struct SessionQueue {
    pub fifo: VecDeque<TaskId>,
    pub running: Option<TaskId>,
    pub worker: bool,
}

/// One unit of outbound network work.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Work {
    Deliver(TaskId),
    Cancel(TaskId),
    Update(TaskId),
}

#[derive(Default)]
pub struct State {
    pub rev: u64,
    pub topo: BTreeMap<String, Topology>,
    pub out: HashMap<TaskId, OutRec>,
    pub inbound: HashMap<TaskId, InRec>,
    pub queues: HashMap<String, SessionQueue>,
    /// Reported cost of finished outbound tasks per workstream.
    pub spent: HashMap<String, f64>,
    pub inflight: HashSet<Work>,
    /// Earliest next attempt and attempt count of work that failed retryably.
    pub retry: HashMap<Work, (tokio::time::Instant, u32)>,
    /// Spawn requests by request id.
    pub spawns: HashMap<String, SpawnRec>,
    /// Agents this node launched, per workstream, by agent id (see [`wasl_proto::launch`]).
    /// Kept apart from `topo`, which holds the topology as pushed.
    pub members: BTreeMap<String, BTreeMap<String, NodeMember>>,
    /// The named launch specs other hosts may spawn workers from.
    pub launch_specs: wasl_proto::LaunchSpecs,
    /// External agents by session id (see [`crate::external`]).
    pub externals: BTreeMap<String, crate::external::External>,
}

impl State {
    pub fn next_rev(&mut self) -> u64 {
        self.rev += 1;
        self.rev
    }

    /// The node members of workstream `ws`.
    pub fn members_of(&self, ws: &str) -> impl Iterator<Item = &NodeMember> {
        self.members.get(ws).into_iter().flat_map(|m| m.values())
    }

    /// The effective graph of workstream `ws`: the pushed topology plus each node member's card
    /// and its `spawned_by → agent` edge, with the members themselves.
    pub fn effective(&self, ws: &str) -> Option<Topology> {
        let mut t = self.topo.get(ws)?.clone();
        for m in self.members_of(ws) {
            if !t.peers.iter().any(|p| p.agent == m.card.agent) {
                t.peers.push(m.card.clone());
            }
            if !t
                .edges
                .iter()
                .any(|e| e.from == m.spawned_by && e.to == m.card.agent)
            {
                t.edges.push(Edge {
                    from: m.spawned_by.clone(),
                    to: m.card.agent.clone(),
                    policy: m.edge_policy,
                });
            }
            t.node_members.insert(m.card.agent.to_string(), m.clone());
        }
        Some(t)
    }

    /// Every workstream's effective graph.
    pub fn effective_all(&self) -> Vec<Topology> {
        self.topo
            .keys()
            .filter_map(|ws| self.effective(ws))
            .collect()
    }

    /// The card of `agent` in any workstream (declared peers first, then node members).
    pub fn card(&self, agent: &AgentId) -> Option<&PeerCard> {
        self.topo
            .values()
            .flat_map(|t| t.peers.iter())
            .chain(
                self.members
                    .values()
                    .flat_map(|m| m.values().map(|m| &m.card)),
            )
            .find(|p| p.agent == *agent)
    }

    /// The workstream `agent` belongs to (as a declared peer or a node member).
    pub fn workstream_of(&self, agent: &AgentId) -> Option<String> {
        self.topo
            .values()
            .find(|t| t.peers.iter().any(|p| p.agent == *agent))
            .map(|t| t.workstream.clone())
            .or_else(|| {
                self.members
                    .iter()
                    .find(|(_, m)| m.values().any(|m| m.card.agent == *agent))
                    .map(|(ws, _)| ws.clone())
            })
    }

    /// The node member `agent` of `ws`.
    pub fn member(&self, ws: &str, agent: &AgentId) -> Option<&NodeMember> {
        self.members.get(ws)?.get(&agent.to_string())
    }

    pub fn name_of(&self, agent: &AgentId) -> String {
        self.card(agent).map(|c| c.name.clone()).unwrap_or_default()
    }

    /// Outgoing edges of `from`: (workstream, to, policy).
    pub fn edges_from(&self, from: &AgentId) -> Vec<(String, AgentId, EdgePolicy)> {
        let mut v = Vec::new();
        for t in self.topo.keys().filter_map(|ws| self.effective(ws)) {
            for e in t.edges.iter().filter(|e| e.from == *from) {
                if !v.iter().any(|(_, to, _)| *to == e.to) {
                    v.push((t.workstream.clone(), e.to.clone(), e.policy));
                }
            }
        }
        v
    }

    /// What this node (host `local`) needs from each other host: whether an edge joins one of
    /// its agents to one of that host's (either way), and how many node-to-node messages it
    /// owes that host (the pump's work: undelivered approved tasks, withdrawals to forward,
    /// unreported states of inbound tasks).
    pub fn peer_needs(&self, local: &str) -> BTreeMap<String, crate::node::PeerNeed> {
        let mut needs: BTreeMap<String, crate::node::PeerNeed> = BTreeMap::new();
        for t in self.topo.keys().filter_map(|ws| self.effective(ws)) {
            for e in &t.edges {
                let other = match (e.from.host == local, e.to.host == local) {
                    (true, false) => &e.to.host,
                    (false, true) => &e.from.host,
                    _ => continue,
                };
                needs.entry(other.clone()).or_default().edge = true;
            }
        }
        let mut owe = |host: &str| {
            if host != local {
                let n = needs.entry(host.to_string()).or_default();
                n.owed = n.owed.saturating_add(1);
            }
        };
        for r in self.out.values() {
            if r.p.state == TaskState::Queued && !r.p.delivered {
                owe(&r.p.task.to.host);
            }
            if r.p.cancel.is_some() {
                owe(&r.p.task.to.host);
            }
        }
        for r in self.inbound.values().filter(|r| !r.p.reported) {
            owe(&r.p.task.from.host);
        }
        // An approved spawn on another host waits for a route there.
        for r in self.spawns.values() {
            if let (SpawnPhase::Launching { .. }, Some(h)) = (&r.p.phase, &r.p.spec.host) {
                if !h.trim().is_empty() {
                    owe(h.trim());
                }
            }
        }
        needs
    }

    /// Whether an edge (either direction) joins `agent` and an agent of `host`.
    pub fn on_edge_with_host(&self, agent: &AgentId, host: &str) -> bool {
        self.topo
            .keys()
            .filter_map(|ws| self.effective(ws))
            .any(|t| {
                t.edges.iter().any(|e| {
                    (e.from == *agent && e.to.host == host)
                        || (e.to == *agent && e.from.host == host)
                })
            })
    }

    /// The inbound task `session` is working on right now, if any.
    pub fn running_inbound(&self, session: &str) -> Option<&InRec> {
        let id = self.queues.get(session)?.running.as_ref()?;
        self.inbound.get(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasl_proto::{codes, EndCode};

    fn persist(phase: SpawnPhase) -> SpawnPersist {
        SpawnPersist {
            request_id: "r1".into(),
            from: AgentId::new("h", "s"),
            spec: SpawnSpec {
                name: "w".into(),
                role: "r".into(),
                ..Default::default()
            },
            plan: None,
            phase,
            updated_ms: 7,
            for_task: None,
            deadline_ms: None,
            deadline_span_ms: None,
            deadline_started_ms: None,
            deadline_cap_ms: None,
        }
    }

    #[test]
    fn only_a_final_state_is_an_ending_and_an_old_failure_reads_as_unrecorded() {
        let asking = SpawnPhase::Asking {
            gate: GateInfo {
                request_id: "g".into(),
                raised: false,
                cursor: 0,
            },
            via: ApprovalVia::Gate,
        };
        assert_eq!(persist(asking).ended(), None);
        let denied = SpawnPhase::failed(End::new(EndCode::Denied), "the human denied spawning w");
        let SpawnPhase::Failed { code, .. } = &denied else {
            panic!("a failure")
        };
        assert_eq!(code, codes::SPAWN_DENIED);
        let e = persist(denied).ended().unwrap();
        assert_eq!(e.end, End::new(EndCode::Denied));
        assert_eq!(e.detail.as_deref(), Some("the human denied spawning w"));
        assert_eq!((e.ended_ms, e.name.as_str()), (7, "w"));

        // A record journaled before endings were recorded has a code and a message only.
        let old: SpawnPhase = serde_json::from_value(serde_json::json!({
            "phase": "failed", "code": "spawn_withdrawn", "message": "gone"
        }))
        .unwrap();
        let e = persist(old).ended().unwrap();
        assert_eq!(e.end, End::new(EndCode::Unrecorded));
        assert_eq!(e.detail.as_deref(), Some("gone"));
        // Nor does one have a plan field.
        let mut v = serde_json::to_value(persist(SpawnPhase::failed(
            End::new(EndCode::Cancelled),
            "x",
        )))
        .unwrap();
        v.as_object_mut().unwrap().remove("plan");
        assert!(serde_json::from_value::<SpawnPersist>(v)
            .unwrap()
            .plan
            .is_none());
    }

    fn outbound(
        state: TaskState,
        created_ms: u64,
        deadline_ms: u64,
        span: Option<u64>,
    ) -> OutPersist {
        OutPersist {
            task: wasl_proto::Task {
                id: wasl_proto::TaskId("t1".into()),
                workstream: "ws".into(),
                from: AgentId::new("h", "a"),
                to: AgentId::new("h", "b"),
                mode: wasl_proto::TaskMode::Command,
                instruction: "do it".into(),
                attachments: vec![],
                deadline_ms,
                created_ms,
                chain: vec![],
                hop: 0,
                parent: None,
            },
            state,
            updated_ms: created_ms,
            to_name: String::new(),
            delivered: false,
            gate: None,
            cancel: None,
            deadline_span_ms: span,
            deadline_started_ms: None,
            deadline_cap_ms: None,
        }
    }

    #[test]
    fn spawn_without_recorded_start_uses_preview_deadline() {
        // Preview (absolute) deadline 2_000 with a 1_000 ms span and no recorded start, outside
        // Asking: the deadline is the preview itself, not preview + span (3_000).
        let mut p = persist(SpawnPhase::failed(End::new(EndCode::Denied), "x"));
        p.deadline_ms = Some(2_000);
        p.deadline_span_ms = Some(1_000);
        assert_eq!(p.deadline_started_ms, None);
        assert_eq!(p.deadline_for_phase(&p.phase.clone()), Some(2_000));

        // Once a start is recorded the span runs from that start.
        p.deadline_started_ms = Some(5_000);
        assert_eq!(p.deadline_for_phase(&p.phase.clone()), Some(6_000));
    }

    #[test]
    fn approval_to_running_starts_clock_at_approval() {
        // Created at 1_000 with a 1_000 ms span: the preview deadline is 2_000. Approval comes
        // at 5_000 and the receiver reports Running directly, skipping Queued.
        let mut o = outbound(
            TaskState::PendingApproval {
                via: wasl_proto::ApprovalVia::Elicitation,
            },
            1_000,
            2_000,
            Some(1_000),
        );
        assert_eq!(o.deadline_for_state(&o.state.clone()), None);

        o.set_state(
            TaskState::Running {
                progress: Default::default(),
            },
            5_000,
        );
        assert_eq!(o.deadline_started_ms, Some(5_000));
        assert_eq!(o.task.deadline_ms, 6_000);
        assert_eq!(o.deadline_for_state(&o.state.clone()), Some(6_000));
    }
}
