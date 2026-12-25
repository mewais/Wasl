//! `wasl.task.decide`: idempotent handoff decisions and audit trail handling.

mod common;

use std::path::Path;

use common::*;
use serde_json::json;
use tokio::time::Duration;
use wasit_fake_cli::scenario::Scenario;
use wasl_proto::codes;
use wasl_proto::{
    methods, DecideReply, DecideRequest, EdgePolicy, HandoffDecision, Limits, TaskId, TaskState,
};

fn audit_lines(dir: &Path) -> usize {
    let path = dir.join("wasl").join("audit.ndjson");
    std::fs::read_to_string(path)
        .map(|t| t.lines().count())
        .unwrap_or(0)
}

#[tokio::test]
async fn decide_is_idempotent_and_reports_already_answered() {
    let s = Scratch::new();
    let a = Daemon::start(&s, "decide-host").await;
    let orch = a.session(&Scenario::builder().build()).await;
    let worker = a.session(&slow_worker("ok", 1)).await;

    let topo = topology(
        1,
        &[(&orch, "orch"), (&worker, "worker")],
        &[(&orch, &worker, EdgePolicy::Ask)],
        Limits::default(),
    );
    a.set_topology(&topo).await;

    let task = a.delegate1(&orch, &worker, "decide this").await;
    assert!(matches!(task.state, TaskState::PendingApproval { .. }));

    let before = audit_lines(&a.dir);

    let first_client = a.client.clone();
    let second_client = a.client.clone();
    let id = task.id.clone();
    let id2 = task.id.clone();

    let allow = tokio::spawn(async move {
        first_client
            .link()
            .request::<DecideReply>(
                methods::TASK_DECIDE,
                &json!(DecideRequest {
                    id: id.clone(),
                    decision: HandoffDecision::AllowOnce
                }),
                wasit_control::RequestOpts::new(Duration::from_secs(30)),
                Duration::from_secs(30),
            )
            .await
    });

    let deny = tokio::spawn(async move {
        second_client
            .link()
            .request::<DecideReply>(
                methods::TASK_DECIDE,
                &json!(DecideRequest {
                    id: id2,
                    decision: HandoffDecision::Deny {
                        reason: Some("second".into()),
                    }
                }),
                wasit_control::RequestOpts::new(Duration::from_secs(30)),
                Duration::from_secs(30),
            )
            .await
    });

    let (r1, r2) = tokio::join!(allow, deny);
    let r1 = r1.expect("first decide").expect("first ok");
    let r2 = r2.expect("second decide").expect("second ok");

    let (primary, secondary) = if r1.already_answered {
        (r2, r1)
    } else {
        (r1, r2)
    };

    assert!(!primary.already_answered, "one caller must win");
    assert!(
        secondary.already_answered,
        "the loser reports already_answered"
    );
    assert_eq!(primary.brief.id, task.id);
    assert_eq!(secondary.brief.id, task.id);

    // The winning reply reflects the immediate post-decision state (e.g. queued for allow). The
    // losing reply sees the current state by the time it returns (often completed). Only one
    // decision audit entry should exist; completion/denial adds the long-standing finished entry.
    let final_state = a.wait_done(&task.id).await;
    assert!(final_state.is_terminal());

    let after = audit_lines(&a.dir);
    assert_eq!(
        after - before,
        2,
        "one decision + one finished entry expected"
    );
}

#[tokio::test]
async fn deciding_unknown_task_is_unknown_task_error() {
    let s = Scratch::new();
    let a = Daemon::start(&s, "decide-unknown").await;
    let bad = a
        .try_call::<DecideReply>(
            methods::TASK_DECIDE,
            json!(DecideRequest {
                id: TaskId("tdeadbeefdeadbeef".into()),
                decision: HandoffDecision::AllowOnce,
            }),
        )
        .await;
    match bad {
        Err(wasit_control::CallError::Rpc(e)) => {
            assert_eq!(e.code, codes::UNKNOWN_TASK, "code {}", e.code);
        }
        other => panic!("expected rpc error, got {other:?}"),
    }
}
