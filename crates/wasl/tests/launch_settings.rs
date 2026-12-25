//! Spawn authority driven by topology launch settings and node members.

mod common;

use std::collections::BTreeMap;

use common::*;
use serde_json::json;
use tokio::time::Duration;
use wasit_core::{Command, GateDecision};
use wasit_fake_cli::scenario::Scenario;
use wasit_runtime::RuntimeClient;
use wasl_proto::codes;
use wasl_proto::{
    methods, AgentId, EdgePolicy, LaunchSettings, Limits, MemberDefaults, NodeMember, SpawnPolicy,
    SpawnReply, SpawnRequest, SpawnSpec, Topology, TopologyApplied, TopologyList,
};

fn launch_settings(root: &str) -> LaunchSettings {
    LaunchSettings {
        spawn_policy: SpawnPolicy::Ask,
        handoffs_always_allow: false,
        max_agents: 2,
        max_depth: 2,
        allowed_drivers: vec!["claude".into()],
        allowed_models: vec![],
        allowed_cwd_roots: vec![root.into()],
        defaults: MemberDefaults::default(),
        allow_from: vec![],
        hosts: vec![],
    }
}

fn member_for<'a>(t: &'a Topology, agent: &AgentId) -> Option<&'a NodeMember> {
    t.node_members.values().find(|m| m.card.agent == *agent)
}

fn spawn_spec(name: &str, host: Option<&str>, instruction: Option<&str>) -> SpawnSpec {
    SpawnSpec {
        name: name.into(),
        role: "answers".into(),
        host: host.map(Into::into),
        instruction: instruction.map(Into::into),
        ..SpawnSpec::default()
    }
}

fn spawn_call(d: &Daemon, from: &AgentId, rid: &str, spec: SpawnSpec) -> serde_json::Value {
    let _ = d;
    json!(SpawnRequest {
        from: from.session.clone(),
        request_id: rid.into(),
        spec,
    })
}

#[tokio::test]
async fn launch_settings_spawn_member_survives_restart_and_drops_when_promoted() {
    let s = Scratch::new();
    let mut a = Daemon::start(&s, "launch-host").await;
    let parent = a.session(&Scenario::builder().build()).await;

    let mut topo = topology(1, &[(&parent, "parent")], &[], Limits::default());
    topo.launch = Some(launch_settings(&a.dir.to_string_lossy()));
    topo.node_members = BTreeMap::new();

    {
        // Push with a separate client, then drop it.
        let client = RuntimeClient::connect_endpoint(
            wasit_control::local_endpoint(&a.socket()),
            hello("test", &a.host, "topology"),
        )
        .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
        client
            .link()
            .request::<TopologyApplied>(
                methods::TOPOLOGY_SET,
                &topo,
                wasit_control::RequestOpts::new(Duration::from_secs(30)),
                Duration::from_secs(30),
            )
            .await
            .expect("topology set");
    }

    let supervisor = RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.socket()),
        hello("test", &a.host, "supervisor"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    supervisor.list().await.expect("supervisor attached");

    let call = spawn_call(
        &a,
        &parent,
        "launch-1",
        spawn_spec("member", None, Some("first task")),
    );

    let client = a.client.clone();
    let pending = tokio::spawn(async move {
        client
            .link()
            .request::<SpawnReply>(
                methods::SPAWN,
                &call,
                wasit_control::RequestOpts::new(Duration::from_secs(120)),
                Duration::from_secs(30),
            )
            .await
    });

    let gate = wait_spawn_gate(&a, &parent, "launch-1").await;

    let approver = RuntimeClient::connect_endpoint(
        wasit_control::local_endpoint(&a.socket()),
        hello("test", &a.host, "approver"),
    )
    .with_deadlines(Duration::from_secs(30), Duration::from_secs(30));
    approver
        .command(
            &sid(&parent),
            Command::AnswerGate {
                request_id: gate.request_id().to_string(),
                decision: GateDecision::by_kind(&gate, &[wasit_core::GateChoiceKind::AllowOnce])
                    .expect("allow once"),
            },
        )
        .await
        .expect("answer gate");

    let reply = within("spawn reply", pending)
        .await
        .expect("spawn result")
        .unwrap();

    let topo_after: TopologyList = a.call(methods::TOPOLOGY_GET, json!(null)).await;
    let ws = topo_after
        .workstreams
        .iter()
        .find(|t| t.workstream == topo.workstream)
        .expect("workstream");
    assert!(
        member_for(ws, &reply.agent).is_some(),
        "node members must contain spawned agent"
    );
    assert!(ws
        .edges
        .iter()
        .any(|e| e.from == parent && e.to == reply.agent));

    // Idempotent by request id.
    let count_before = a.client.list().await.unwrap().len();
    let again: SpawnReply = a
        .call(
            methods::SPAWN,
            spawn_call(&a, &parent, "launch-1", spawn_spec("member", None, None)),
        )
        .await;
    assert_eq!(again.agent, reply.agent);
    assert_eq!(a.client.list().await.unwrap().len(), count_before);

    a.restart().await;
    a.client
        .link()
        .wait_connected(BOUND)
        .await
        .expect("reconnected");

    let topo_restarted: TopologyList = a.call(methods::TOPOLOGY_GET, json!(null)).await;
    let ws = topo_restarted
        .workstreams
        .iter()
        .find(|t| t.workstream == topo.workstream)
        .expect("workstream after restart");
    assert!(
        member_for(ws, &reply.agent).is_some(),
        "member must persist restart"
    );
    assert!(ws.launch.is_some(), "launch settings survive restart");

    // Pushing peers that already include the member promotes it and drops it from node_members.
    let mut promoted = topology(
        ws.version + 1,
        &[(&parent, "parent"), (&reply.agent, "member")],
        &[(&parent, &reply.agent, EdgePolicy::Ask)],
        Limits::default(),
    );
    promoted.node_members = BTreeMap::new();
    promoted.launch = ws.launch.clone();
    a.set_topology(&promoted).await;

    let final_topo: TopologyList = a.call(methods::TOPOLOGY_GET, json!(null)).await;
    let ws = final_topo
        .workstreams
        .iter()
        .find(|t| t.workstream == topo.workstream)
        .expect("final workstream");
    assert!(
        member_for(ws, &reply.agent).is_none(),
        "member dropped once promoted"
    );
}

#[tokio::test]
async fn launch_settings_refuse_disallowed_requests() {
    let s = Scratch::new();
    let a = Daemon::start(&s, "launch-refuse").await;
    let parent = a.session(&Scenario::builder().build()).await;

    let mut topo = topology(1, &[(&parent, "parent")], &[], Limits::default());
    topo.launch = Some(launch_settings(&a.dir.to_string_lossy()));
    topo.node_members = BTreeMap::new();
    a.set_topology(&topo).await;

    // Deny policy.
    let mut deny_topo = topo.clone();
    deny_topo.version += 1;
    deny_topo.launch.as_mut().unwrap().spawn_policy = SpawnPolicy::Deny;
    a.set_topology(&deny_topo).await;
    let denied = a
        .try_call::<SpawnReply>(
            methods::SPAWN,
            spawn_call(&a, &parent, "deny-1", spawn_spec("deny", None, None)),
        )
        .await;
    match denied {
        Err(wasit_control::CallError::Rpc(e)) => {
            assert_eq!(e.code, codes::SPAWN_REFUSED);
        }
        other => panic!("expected refusal, got {other:?}"),
    }

    // Other host refused.
    let mut allow_topo = topo.clone();
    allow_topo.version += 2;
    allow_topo.launch = Some(launch_settings(&a.dir.to_string_lossy()));
    a.set_topology(&allow_topo).await;
    let other_host = a
        .try_call::<SpawnReply>(
            methods::SPAWN,
            spawn_call(
                &a,
                &parent,
                "other-host",
                spawn_spec("remote", Some("other"), None),
            ),
        )
        .await;
    match other_host {
        Err(wasit_control::CallError::Rpc(e)) => {
            assert_eq!(e.code, codes::SPAWN_REFUSED);
            assert!(
                e.message.contains("may not spawn workers on host other"),
                "{}",
                e.message
            );
        }
        other => panic!("expected other-host refusal, got {other:?}"),
    }

    // CWD outside allowed roots.
    let mut restrictive = allow_topo.clone();
    restrictive.version += 1;
    restrictive
        .launch
        .as_mut()
        .unwrap()
        .allowed_cwd_roots
        .push(a.dir.join("allowed").to_string_lossy().into_owned());
    a.set_topology(&restrictive).await;
    let bad_cwd = a
        .try_call::<SpawnReply>(
            methods::SPAWN,
            spawn_call(
                &a,
                &parent,
                "bad-cwd",
                SpawnSpec {
                    cwd: Some("/tmp/not-allowed".into()),
                    ..spawn_spec("bad", None, None)
                },
            ),
        )
        .await;
    assert!(matches!(
        bad_cwd,
        Err(wasit_control::CallError::Rpc(ref e)) if e.code == codes::SPAWN_REFUSED
    ));

    // Max agents limit.
    let mut limited = allow_topo.clone();
    limited.version += 2;
    let launch = limited.launch.as_mut().unwrap();
    launch.spawn_policy = SpawnPolicy::Always;
    launch.max_agents = 2;
    a.set_topology(&limited).await;

    let _first: SpawnReply = a
        .call(
            methods::SPAWN,
            spawn_call(&a, &parent, "limit-1", spawn_spec("limit", None, None)),
        )
        .await;
    let second = a
        .try_call::<SpawnReply>(
            methods::SPAWN,
            spawn_call(&a, &parent, "limit-2", spawn_spec("limit2", None, None)),
        )
        .await;
    assert!(matches!(
        second,
        Err(wasit_control::CallError::Rpc(ref e)) if e.code == codes::SPAWN_LIMIT || e.code == codes::SPAWN_REFUSED
    ));
}
