//! `gates [--once]`: answers Wasl's approvals on this terminal.
//!
//! It attaches as a supervisor (role `supervisor`), so while it runs a delegation or spawn by
//! a session this host runs raises a gate on that session, as under Marsad; approvals the node
//! holds itself (external agents', and those raised before it attached) come from the
//! `wasl.approvals` topic. Both are listed, numbered in the order they appear:
//!
//! ```text
//! gate <n> <handoff|spawn> <from> -> <to>: <summary> [<choice id>, …]
//! ```
//!
//! and answered by a line `<n> <choice id> [text]` (text: a denial's reason). A line may come
//! before its gate does; it waits for it. Each answer prints `gate <n> answered` or
//! `gate <n> already answered` (someone answered first). `--once` exits after the first answer;
//! without it the command ends at the end of its input. Only Wasl's gates (handoff, spawn) are
//! shown: a CLI's own tool permissions are its user's.

use std::collections::{BTreeMap, HashMap};
use std::process::ExitCode;

use tokio::io::{AsyncBufReadExt, BufReader};
use wasit_core::{Command, GateDecision, GateRequest};
use wasit_runtime::wire::{
    methods as rt, topics as rt_topics, CommandOutcome, CommandReply, CommandRequest, HostEvent,
    SessionId, SessionSnapshot,
};
use wasl_proto::{
    methods, topics, Approval, ApprovalKind, ApprovalsEvent, DecideAck, DecideReply, DecideRequest,
    HandoffDecision, SpawnDecide, SpawnDecision, TaskId, APPROVAL_SUMMARY_MAX,
};

use super::{Cx, Daemon, Failure, Outcome, Parsed};

/// Where an answer goes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    /// A gate on a session (`session.command` / `answer_gate`).
    Runtime {
        session: SessionId,
        request_id: String,
    },
    /// A handoff the node holds (`wasl.task.decide`).
    Handoff { task: TaskId },
    /// A spawn the node holds (`wasl.spawn.decide`).
    Spawn { from: String, request_id: String },
}

/// A gate as listed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Gate {
    kind: &'static str,
    from: String,
    to: String,
    summary: String,
    choices: Vec<String>,
    answer: Answer,
}

impl Gate {
    fn line(&self, n: usize) -> String {
        format!(
            "gate {n} {} {} -> {}: {} [{}]",
            self.kind,
            self.from,
            self.to,
            self.summary,
            self.choices.join(", ")
        )
    }

    /// Identifies the gate across repeated listings.
    fn key(&self) -> String {
        match &self.answer {
            Answer::Runtime {
                session,
                request_id,
            } => format!("session:{session}:{request_id}"),
            Answer::Handoff { task } => format!("approval:{task}"),
            Answer::Spawn { request_id, .. } => format!("approval:{request_id}"),
        }
    }
}

/// One line for the terminal.
fn one_line(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(APPROVAL_SUMMARY_MAX)
        .collect()
}

/// The Wasl gates pending on a session.
fn session_gates(s: &SessionSnapshot) -> Vec<Gate> {
    s.pending_gates
        .iter()
        .filter_map(|p| match &p.gate {
            GateRequest::Handoff {
                request_id,
                from,
                to,
                instruction,
                choices,
                ..
            } => Some(Gate {
                kind: "handoff",
                from: from.clone(),
                to: to.clone(),
                summary: one_line(instruction),
                choices: choices.iter().map(|c| c.id.clone()).collect(),
                answer: Answer::Runtime {
                    session: s.id.clone(),
                    request_id: request_id.clone(),
                },
            }),
            GateRequest::Spawn {
                request_id,
                spawn,
                choices,
                ..
            } => Some(Gate {
                kind: "spawn",
                from: spawn.from.clone(),
                to: format!("{} on {}", spawn.name, spawn.host),
                summary: one_line(&spawn.role),
                choices: choices.iter().map(|c| c.id.clone()).collect(),
                answer: Answer::Runtime {
                    session: s.id.clone(),
                    request_id: request_id.clone(),
                },
            }),
            _ => None,
        })
        .collect()
}

/// An approval the node holds.
fn approval_gate(a: &Approval) -> Gate {
    Gate {
        kind: match a.kind {
            ApprovalKind::Handoff => "handoff",
            ApprovalKind::Spawn => "spawn",
        },
        from: a.from_name.clone(),
        to: a.to_name.clone(),
        summary: one_line(&a.summary),
        choices: a.choices.iter().map(|c| c.id.clone()).collect(),
        answer: match a.kind {
            ApprovalKind::Handoff => Answer::Handoff {
                task: TaskId(a.id.clone()),
            },
            ApprovalKind::Spawn => Answer::Spawn {
                from: a.from.session.clone(),
                request_id: a.id.clone(),
            },
        },
    }
}

/// The gates listed so far, by number. A gate stays listed after it is answered elsewhere: an
/// answer to it then reports `already answered`.
#[derive(Default)]
struct Board {
    gates: BTreeMap<usize, Gate>,
    numbers: HashMap<String, usize>,
}

impl Board {
    /// Lists `g` (printing it) unless it is listed already.
    fn add(&mut self, g: Gate) {
        if self.numbers.contains_key(&g.key()) {
            return;
        }
        let n = self.gates.len() + 1;
        println!("{}", g.line(n));
        self.numbers.insert(g.key(), n);
        self.gates.insert(n, g);
    }
}

/// A line of input: `<n> <choice id> [text]`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reply {
    n: usize,
    choice: String,
    text: Option<String>,
}

fn parse_reply(line: &str) -> Result<Option<Reply>, String> {
    let line = line.trim();
    if line.is_empty() {
        return Ok(None);
    }
    let mut it = line.splitn(3, char::is_whitespace);
    let n = it
        .next()
        .and_then(|n| n.parse().ok())
        .ok_or("expected <n> <choice id> [text]")?;
    let choice = it
        .next()
        .filter(|c| !c.is_empty())
        .ok_or("expected <n> <choice id> [text]")?
        .to_string();
    let text = it
        .next()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned);
    Ok(Some(Reply { n, choice, text }))
}

pub(super) async fn run(cx: &Cx<'_>, args: &[String]) -> Outcome {
    let p = Parsed::new(args, &[], &["--once"])?;
    if !p.positional.is_empty() {
        return Err(Failure::Usage(format!("unexpected {:?}", p.positional)));
    }
    let once = p.has("--once");
    let d = Daemon::connect(cx, &p.opts, "supervisor").await?;
    let subscribe = |topic: &'static str| async {
        d.client
            .subscribe(topic, None)
            .await
            .map_err(|e| Failure::Rpc(e.into_rpc()))
    };
    let mut approvals = subscribe(topics::APPROVALS).await?;
    let mut sessions = subscribe(rt_topics::HOST_SESSIONS).await?;
    let mut input = BufReader::new(tokio::io::stdin()).lines();
    let mut input_open = true;
    let mut board = Board::default();
    let mut held: Vec<Reply> = Vec::new();
    loop {
        tokio::select! {
            ev = approvals.next() => {
                let Some((_, v)) = ev else { break };
                match serde_json::from_value::<ApprovalsEvent>(v) {
                    Ok(ApprovalsEvent::Snapshot { items }) => {
                        items.iter().for_each(|a| board.add(approval_gate(a)))
                    }
                    Ok(ApprovalsEvent::Added { item }) => board.add(approval_gate(&item)),
                    Ok(ApprovalsEvent::Resolved { .. }) | Err(_) => {}
                }
            }
            ev = sessions.next() => {
                let Some((_, v)) = ev else { break };
                match serde_json::from_value::<HostEvent>(v) {
                    Ok(HostEvent::Reset { sessions }) => sessions
                        .iter()
                        .flat_map(session_gates)
                        .for_each(|g| board.add(g)),
                    Ok(HostEvent::Upsert { session }) => {
                        session_gates(&session).into_iter().for_each(|g| board.add(g))
                    }
                    Ok(HostEvent::Removed { .. }) | Err(_) => {}
                }
            }
            line = input.next_line(), if input_open => match line {
                Ok(Some(l)) => match parse_reply(&l) {
                    Ok(Some(r)) => held.push(r),
                    Ok(None) => {}
                    Err(e) => eprintln!("{e}"),
                },
                Ok(None) | Err(_) => input_open = false,
            },
        }
        // Answer every waiting line whose gate is listed now.
        let mut i = 0;
        while i < held.len() {
            let Some(gate) = board.gates.get(&held[i].n).cloned() else {
                i += 1;
                continue;
            };
            let r = held.remove(i);
            answer(&d, r.n, &gate, &r).await;
            if once {
                return Ok(ExitCode::SUCCESS);
            }
        }
        if !input_open && held.is_empty() {
            return Ok(ExitCode::SUCCESS);
        }
    }
    Err(Failure::Other("the daemon went away".into()))
}

/// Answers gate `n` and says how it went.
async fn answer(d: &Daemon, n: usize, gate: &Gate, r: &Reply) {
    if !gate.choices.contains(&r.choice) {
        println!(
            "gate {n}: no choice {:?} (choices: {})",
            r.choice,
            gate.choices.join(", ")
        );
        return;
    }
    let decision = GateDecision {
        choice: r.choice.clone(),
        text: r.text.clone(),
    };
    let already: Result<bool, String> = match &gate.answer {
        Answer::Runtime {
            session,
            request_id,
        } => {
            let req = CommandRequest {
                id: session.clone(),
                command: Command::AnswerGate {
                    request_id: request_id.clone(),
                    decision,
                },
                command_id: None,
            };
            match d.call::<CommandReply>(rt::SESSION_COMMAND, &req).await {
                Ok(reply) => Ok(reply.outcome == CommandOutcome::AlreadyAnswered),
                // Withdrawn: the request that raised it is gone, decided some other way.
                Err(e) if e.code == wasit_runtime::wire::codes::GATE_WITHDRAWN => Ok(true),
                Err(e) => Err(format!("{}: {}", e.code, e.message)),
            }
        }
        Answer::Handoff { task } => match HandoffDecision::from_gate(&decision) {
            None => Err(format!("{} does not answer a handoff", r.choice)),
            Some(decision) => d
                .call::<DecideReply>(
                    methods::TASK_DECIDE,
                    DecideRequest {
                        id: task.clone(),
                        decision,
                    },
                )
                .await
                .map(|reply| reply.already_answered)
                .map_err(|e| format!("{}: {}", e.code, e.message)),
        },
        Answer::Spawn { from, request_id } => match SpawnDecision::from_gate(&decision) {
            None => Err(format!("{} does not answer a spawn", r.choice)),
            Some(decision) => d
                .call::<DecideAck>(
                    methods::SPAWN_DECIDE,
                    SpawnDecide {
                        from: from.clone(),
                        request_id: request_id.clone(),
                        decision,
                    },
                )
                .await
                .map(|ack| ack.already_answered)
                .map_err(|e| format!("{}: {}", e.code, e.message)),
        },
    };
    match already {
        Ok(false) => println!("gate {n} answered"),
        Ok(true) => println!("gate {n} already answered"),
        Err(e) => println!("gate {n} not answered: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replies_are_a_number_a_choice_and_an_optional_text() {
        assert_eq!(
            parse_reply("1 allow_once").unwrap(),
            Some(Reply {
                n: 1,
                choice: "allow_once".into(),
                text: None
            })
        );
        assert_eq!(
            parse_reply(" 2 deny  not now, thanks ").unwrap(),
            Some(Reply {
                n: 2,
                choice: "deny".into(),
                text: Some("not now, thanks".into())
            })
        );
        assert_eq!(parse_reply("   ").unwrap(), None);
        assert!(parse_reply("x allow_once").is_err());
        assert!(parse_reply("3").is_err());
    }

    #[test]
    fn a_gate_is_listed_once_and_shown_on_one_line() {
        let a = Approval {
            id: "t1".into(),
            kind: ApprovalKind::Handoff,
            from: wasl_proto::AgentId::new("A", "s"),
            from_name: "lead".into(),
            to_name: "rev".into(),
            summary: "review\nthis".into(),
            choices: wasl_proto::handoff_choices(),
        };
        let g = approval_gate(&a);
        assert_eq!(
            g.line(1),
            "gate 1 handoff lead -> rev: review this [allow_once, always_allow, deny]"
        );
        let mut b = Board::default();
        b.add(g.clone());
        b.add(g);
        assert_eq!(b.gates.len(), 1);
    }
}
