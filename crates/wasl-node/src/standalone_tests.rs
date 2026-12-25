//! Unit tests of the standalone pieces of the node: launch specs, external agents, and the
//! approvals it holds itself (no supervisor attached).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use wasit_control::RpcError;
use wasit_runtime::{RuntimeConfig, SessionManager, ShimLauncher};
use wasl_proto::{
    codes, AgentId, ApprovalKind, ApprovalsEvent, DelegateRequest, DismissAsk, DismissReply, Edge,
    EdgePolicy, ExternalAttach, HandoffDecision, LaunchSettings, LaunchSpecs, PeerCard, PeerStatus,
    SpawnApproval, SpawnAsk, SpawnDecide, SpawnDecision, SpawnLaunch, SpawnLaunched, SpawnPlan,
    SpawnRequest, SpawnSpec, Spawnable, SpawnableAsk, TaskMode, TaskState, Topology,
};

use crate::spawn::SpawnAuthority;
use crate::{external_session_id, Node, NodeConfig};

/// A directory of this test's own, removed afterwards.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static N: AtomicU32 = AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "wasl-node-standalone-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const HOST: &str = "a";

/// A node over an empty session host (no session ever runs: the agents are external).
async fn open(dir: &Dir) -> Node {
    // A session host of its own per open: the node's journal is what is reopened.
    static OPENS: AtomicU32 = AtomicU32::new(0);
    let data = dir
        .0
        .join(format!("data{}", OPENS.fetch_add(1, Ordering::Relaxed)));
    let mut cfg = RuntimeConfig::new(data, ShimLauncher::binary("/nonexistent"));
    cfg.home = Some(dir.0.clone());
    let sessions = SessionManager::new(cfg).await.unwrap();
    Node::open(NodeConfig::new(HOST, dir.0.join("wasl")), sessions)
        .await
        .unwrap()
}

async fn attach(n: &Node, name: &str) -> String {
    n.attach_external(ExternalAttach {
        name: name.into(),
        driver: None,
        cwd: None,
    })
    .await
    .unwrap()
    .session
}

fn card(agent: AgentId, name: &str) -> PeerCard {
    PeerCard {
        agent,
        name: name.into(),
        driver: String::new(),
        role: String::new(),
        description: String::new(),
        status: PeerStatus::Unknown,
    }
}

fn topology(from: &AgentId, to: &AgentId, version: u64) -> Topology {
    Topology {
        workstream: "w".into(),
        version,
        peers: vec![card(from.clone(), "lead"), card(to.clone(), "worker")],
        edges: vec![Edge {
            from: from.clone(),
            to: to.clone(),
            policy: EdgePolicy::Ask,
        }],
        limits: Default::default(),
        paused: false,
        launch: None,
        node_members: Default::default(),
    }
}

#[tokio::test]
async fn launch_specs_are_replaced_whole_and_survive_a_reopen() {
    let dir = Dir::new();
    let n = open(&dir).await;
    assert!(n.launch_specs().specs.is_empty());
    let mut specs = LaunchSpecs::default();
    specs.specs.insert(
        "worker".into(),
        LaunchSettings {
            allow_from: vec!["b".into()],
            ..LaunchSettings::default()
        },
    );
    n.set_launch_specs(specs.clone()).await.unwrap();
    let bad = LaunchSpecs {
        specs: [("two words".to_string(), LaunchSettings::default())].into(),
    };
    assert!(n.set_launch_specs(bad).await.is_err());
    assert_eq!(n.launch_specs(), specs);
    drop(n);
    let n = open(&dir).await;
    assert_eq!(n.launch_specs(), specs);
    n.set_launch_specs(LaunchSpecs::default()).await.unwrap();
    drop(n);
    assert!(open(&dir).await.launch_specs().specs.is_empty());
}

#[tokio::test]
async fn an_external_agent_keeps_its_id_and_cannot_be_prompted() {
    let dir = Dir::new();
    let n = open(&dir).await;
    let lead = attach(&n, "lead").await;
    assert_eq!(lead, external_session_id("lead").to_string());
    assert_eq!(attach(&n, "lead").await, lead);
    assert!(n
        .attach_external(ExternalAttach {
            name: " ".into(),
            driver: None,
            cwd: None
        })
        .await
        .is_err());
    // Its id calls the node like a session's.
    n.peers(&lead).await.unwrap();

    // An edge to an external agent is refused by topology validation…
    let worker = attach(&n, "worker").await;
    let (l, w) = (AgentId::new(HOST, &lead), AgentId::new(HOST, &worker));
    let e = n.set_topology(topology(&l, &w, 1)).await.unwrap_err();
    assert_eq!(e.code, codes::NOT_PROMPTABLE);

    // …and one in force before the target attached is refused at delegation.
    let later = AgentId::new(HOST, external_session_id("later").to_string());
    n.set_topology(topology(&l, &later, 1)).await.unwrap();
    attach(&n, "later").await;
    let r = n
        .delegate(DelegateRequest {
            from: lead.clone(),
            to: vec!["worker".into()],
            mode: TaskMode::Command,
            instruction: "do it".into(),
            deadline_secs: None,
            attachments: vec![],
        })
        .await
        .unwrap();
    let err = r.results[0].error.as_ref().expect("refused");
    assert_eq!(err.code, codes::NOT_PROMPTABLE);

    // Known as external after a reopen.
    drop(n);
    let n = open(&dir).await;
    assert!(n.is_external(&lead) && n.is_external(&worker));
    assert!(!n.is_external("abcdefghijkl"));
}

/// A spawn authority that always asks the human and counts its launches.
struct AskingAuthority {
    launches: AtomicUsize,
}

#[async_trait]
impl SpawnAuthority for AskingAuthority {
    async fn plan(&self, ask: SpawnAsk) -> Result<SpawnPlan, RpcError> {
        Ok(SpawnPlan {
            approval: SpawnApproval::Ask,
            from: "lead".into(),
            name: ask.spec.name,
            role: ask.spec.role,
            host: HOST.into(),
            driver: "fake".into(),
            model: None,
            cwd: "/tmp".into(),
            mode: None,
            workstream: "w".into(),
            new_workstream: false,
            details: serde_json::Value::Null,
        })
    }

    async fn launch(&self, l: SpawnLaunch) -> Result<SpawnLaunched, RpcError> {
        self.launches.fetch_add(1, Ordering::SeqCst);
        let agent = AgentId::new("b", "mnopqrstuvwx");
        Ok(SpawnLaunched {
            agent: agent.clone(),
            name: l.spec.name.clone(),
            workstream: "w".into(),
            topology: topology(&l.parent, &agent, 2),
        })
    }

    async fn dismiss(&self, _: DismissAsk) -> Result<DismissReply, RpcError> {
        Err(RpcError::new(codes::SPAWN_UNAVAILABLE, "not here"))
    }

    async fn spawnable(&self, _: SpawnableAsk) -> Result<Spawnable, RpcError> {
        Ok(Spawnable::default())
    }
}

fn spawn_req(from: &str, id: &str) -> SpawnRequest {
    SpawnRequest {
        from: from.into(),
        request_id: id.into(),
        spec: SpawnSpec {
            name: "helper".into(),
            role: "helps".into(),
            ..SpawnSpec::default()
        },
    }
}

async fn next(s: &mut wasit_control::EventStream) -> ApprovalsEvent {
    let (_, v) = tokio::time::timeout(Duration::from_secs(10), s.next())
        .await
        .expect("an event")
        .expect("open")
        .expect("not lagged");
    serde_json::from_value(v).unwrap()
}

#[tokio::test]
async fn without_a_supervisor_a_spawn_is_held_answered_once_and_listed() {
    let dir = Dir::new();
    let n = open(&dir).await;
    let auth = Arc::new(AskingAuthority {
        launches: AtomicUsize::new(0),
    });
    n.set_spawn_authority(auth.clone());
    let lead = attach(&n, "lead").await;
    let mut topic = n.subscribe_approvals();
    assert_eq!(
        next(&mut topic).await,
        ApprovalsEvent::Snapshot { items: vec![] }
    );

    let e = n.spawn(spawn_req(&lead, "r1")).await.unwrap_err();
    assert_eq!(e.code, codes::SPAWN_NEEDS_APPROVAL);
    let plan: SpawnPlan = serde_json::from_value(e.data.expect("the plan")).unwrap();
    assert_eq!(plan.name, "helper");
    // Asking again before an answer says the same, and holds one request.
    let again = n.spawn(spawn_req(&lead, "r1")).await.unwrap_err();
    assert_eq!(again.code, codes::SPAWN_NEEDS_APPROVAL);
    let held = n.approvals();
    assert_eq!(held.len(), 1);
    assert_eq!(
        (held[0].id.as_str(), held[0].kind),
        ("r1", ApprovalKind::Spawn)
    );
    match next(&mut topic).await {
        ApprovalsEvent::Added { item } => assert_eq!(item.id, "r1"),
        other => panic!("{other:?}"),
    }

    let decide = |d: SpawnDecision| SpawnDecide {
        from: lead.clone(),
        request_id: "r1".into(),
        decision: d,
    };
    assert!(n.decide_spawn(decide(SpawnDecision::Policy)).await.is_err());
    let first = n
        .decide_spawn(decide(SpawnDecision::AllowOnce))
        .await
        .unwrap();
    assert!(!first.already_answered);
    let late = n
        .decide_spawn(decide(SpawnDecision::Deny { reason: None }))
        .await
        .unwrap();
    assert!(late.already_answered);
    assert_eq!(
        next(&mut topic).await,
        ApprovalsEvent::Resolved {
            id: "r1".into(),
            by: "allowed".into()
        }
    );
    let reply = n.spawn(spawn_req(&lead, "r1")).await.unwrap();
    assert_eq!(reply.name, "helper");
    assert!(n.spawn(spawn_req(&lead, "r1")).await.is_ok());
    assert_eq!(auth.launches.load(Ordering::SeqCst), 1);
    assert!(n.approvals().is_empty());

    // Denied: the re-sent request fails with the denial.
    n.spawn(spawn_req(&lead, "r2")).await.unwrap_err();
    n.decide_spawn(SpawnDecide {
        from: lead.clone(),
        request_id: "r2".into(),
        decision: SpawnDecision::Deny {
            reason: Some("no".into()),
        },
    })
    .await
    .unwrap();
    let e = n.spawn(spawn_req(&lead, "r2")).await.unwrap_err();
    assert_eq!(e.code, codes::SPAWN_DENIED);
    assert_eq!(auth.launches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_held_spawn_survives_a_reopen_and_another_session_cannot_answer_it() {
    let dir = Dir::new();
    let n = open(&dir).await;
    n.set_spawn_authority(Arc::new(AskingAuthority {
        launches: AtomicUsize::new(0),
    }));
    let lead = attach(&n, "lead").await;
    let other = attach(&n, "other").await;
    n.spawn(spawn_req(&lead, "r1")).await.unwrap_err();
    let foreign = n
        .decide_spawn(SpawnDecide {
            from: other,
            request_id: "r1".into(),
            decision: SpawnDecision::AllowOnce,
        })
        .await;
    assert!(foreign.is_err());
    drop(n);
    let n = open(&dir).await;
    assert_eq!(n.approvals().len(), 1);
    let e = n.spawn(spawn_req(&lead, "r1")).await.unwrap_err();
    assert_eq!(e.code, codes::SPAWN_NEEDS_APPROVAL);
}

#[tokio::test]
async fn a_held_handoff_is_listed_until_decided_once() {
    let dir = Dir::new();
    let n = open(&dir).await;
    let lead = attach(&n, "lead").await;
    let (l, w) = (AgentId::new(HOST, &lead), AgentId::new("b", "mnopqrstuvwx"));
    n.set_topology(topology(&l, &w, 1)).await.unwrap();
    let mut topic = n.subscribe_approvals();
    assert_eq!(
        next(&mut topic).await,
        ApprovalsEvent::Snapshot { items: vec![] }
    );
    let r = n
        .delegate(DelegateRequest {
            from: lead.clone(),
            to: vec!["worker".into()],
            mode: TaskMode::Command,
            instruction: "x".repeat(400),
            deadline_secs: None,
            attachments: vec![],
        })
        .await
        .unwrap();
    let task = r.results[0].task.as_ref().expect("a task");
    assert!(matches!(
        task.state,
        TaskState::PendingApproval {
            via: wasl_proto::ApprovalVia::Elicitation
        }
    ));
    let item = match next(&mut topic).await {
        ApprovalsEvent::Added { item } => item,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        (item.kind, item.id.clone()),
        (ApprovalKind::Handoff, task.id.to_string())
    );
    assert_eq!(item.to_name, "worker");
    assert_eq!(
        item.summary.chars().count(),
        wasl_proto::APPROVAL_SUMMARY_MAX
    );
    let d = n
        .decide(&task.id, HandoffDecision::Deny { reason: None }, "test")
        .await
        .unwrap();
    assert!(!d.already_answered);
    let d = n
        .decide(&task.id, HandoffDecision::AllowOnce, "test")
        .await
        .unwrap();
    assert!(d.already_answered);
    assert_eq!(
        next(&mut topic).await,
        ApprovalsEvent::Resolved {
            id: task.id.to_string(),
            by: "denied".into()
        }
    );
    assert!(n.approvals().is_empty());
}
