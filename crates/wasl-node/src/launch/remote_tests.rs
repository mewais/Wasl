//! Remote spawns (D8): the peer gate's admission of `wasl.node.*` and the caller's launch that
//! waits for a route to the target host.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::watch;
use wasit_core::DriverRegistry;
use wasit_runtime::wire::SessionId;
use wasit_runtime::{Discovery, DiscoveryConfig, RuntimeConfig, SessionManager, ShimLauncher};
use wasl_proto::{
    codes, methods, AgentId, EdgePolicy, ExternalAttach, LaunchSettings, LaunchSpecs,
    NodeDismissRequest, NodeMember, NodeSpawnReply, NodeSpawnRequest, PeerCard, PeerStatus,
    SpawnDecision, SpawnPolicy, SpawnRequest, SpawnSpec, Topology,
};

use super::{admit_node_dismiss, admit_node_spawn};
use crate::transport::{PeerTransport, RouteChanges, TransportError};
use crate::{Node, NodeConfig};

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static N: AtomicU32 = AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "wasl-node-remote-{}-{}",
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

/// A node of `host` that launches workers itself; no session ever runs here.
async fn open(dir: &Dir, host: &str) -> Node {
    let mut cfg = RuntimeConfig::new(dir.0.join("data"), ShimLauncher::binary("/nonexistent"));
    cfg.home = Some(dir.0.clone());
    let sessions = SessionManager::new(cfg).await.unwrap();
    let n = Node::open(NodeConfig::new(host, dir.0.join("wasl")), sessions)
        .await
        .unwrap();
    let discovery = Discovery::new(DiscoveryConfig::new(DriverRegistry::new()));
    n.enable_local_launch(
        discovery,
        Arc::new(|_: &SessionId| unreachable!("no worker starts on this host in these tests")),
    );
    n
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

fn spec(name: &str) -> SpawnSpec {
    SpawnSpec {
        name: name.into(),
        role: "helps".into(),
        driver: Some("fake".into()),
        host: None,
        model: None,
        cwd: Some("/tmp".into()),
        mode: None,
        instruction: None,
        deadline_secs: None,
        launch: None,
    }
}

fn node_spawn(parent_host: &str, launch: &str) -> NodeSpawnRequest {
    NodeSpawnRequest {
        request_id: "r1".into(),
        workstream: "w".into(),
        parent: card(AgentId::new(parent_host, "s1"), "lead"),
        launch: launch.into(),
        spec: spec("worker"),
        decision: SpawnDecision::Policy,
    }
}

async fn set_specs(n: &Node, name: &str, allow_from: &[&str], policy: SpawnPolicy) {
    let mut specs = LaunchSpecs::default();
    specs.specs.insert(
        name.into(),
        LaunchSettings {
            allow_from: allow_from.iter().map(|h| h.to_string()).collect(),
            spawn_policy: policy,
            ..Default::default()
        },
    );
    n.set_launch_specs(specs).await.unwrap();
}

#[tokio::test]
async fn node_spawn_is_admitted_only_from_the_parents_host_through_an_allowing_spec() {
    let dir = Dir::new();
    let n = open(&dir, "b").await;
    set_specs(&n, "worker", &["a"], SpawnPolicy::Ask).await;
    let st = n.lock();
    assert!(admit_node_spawn(&st, "a", &node_spawn("a", "worker")).is_ok());
    // The parent must be an agent of the calling host.
    assert!(admit_node_spawn(&st, "c", &node_spawn("a", "worker")).is_err());
    // The spec must allow the calling host.
    assert!(admit_node_spawn(&st, "c", &node_spawn("c", "worker")).is_err());
    // An unknown spec is refused.
    let why = admit_node_spawn(&st, "a", &node_spawn("a", "nope")).unwrap_err();
    assert!(why.contains("no launch spec"), "{why}");
}

#[tokio::test]
async fn node_dismiss_is_admitted_only_from_the_host_that_had_the_worker_spawned() {
    let dir = Dir::new();
    let n = open(&dir, "b").await;
    let worker = AgentId::new("b", "w1");
    {
        let mut st = n.lock();
        let m = NodeMember {
            request_id: "r1".into(),
            card: card(worker.clone(), "worker"),
            spawned_by: AgentId::new("a", "s1"),
            edge_policy: EdgePolicy::Ask,
            cwd: None,
            model: None,
            mode: None,
            created_ms: 0,
        };
        let _ack = n.put_member(&mut st, "w", m);
    }
    let req = |agent: &AgentId| NodeDismissRequest {
        parent: AgentId::new("a", "s1"),
        agent: agent.clone(),
    };
    let st = n.lock();
    assert!(admit_node_dismiss(&st, "a", &req(&worker)).is_ok());
    assert!(admit_node_dismiss(&st, "c", &req(&worker)).is_err());
    assert!(admit_node_dismiss(&st, "a", &req(&AgentId::new("b", "other"))).is_err());
}

#[tokio::test]
async fn a_denying_spec_refuses_and_grants_no_workstream() {
    let dir = Dir::new();
    let n = open(&dir, "b").await;
    set_specs(&n, "worker", &["a"], SpawnPolicy::Deny).await;
    let e = n.node_spawn(node_spawn("a", "worker")).await.unwrap_err();
    assert_eq!(e.code, codes::SPAWN_REFUSED, "{e:?}");
    assert!(n.topologies().workstreams.is_empty());
}

/// A transport to host `b` that is down until `up` is set; `b` then answers `wasl.node.spawn`.
struct Flaky {
    up: AtomicBool,
    routes: watch::Sender<u64>,
    calls: watch::Sender<u32>,
}

#[async_trait]
impl PeerTransport for Flaky {
    async fn call(&self, host: &str, method: &str, params: Value) -> Result<Value, TransportError> {
        self.calls.send_modify(|c| *c += 1);
        if !self.up.load(Ordering::SeqCst) {
            return Err(TransportError {
                message: format!("no link to {host}"),
                retryable: true,
            });
        }
        assert_eq!(method, methods::NODE_SPAWN);
        let req: NodeSpawnRequest = serde_json::from_value(params).unwrap();
        assert_eq!(req.launch, "worker");
        Ok(serde_json::to_value(NodeSpawnReply {
            agent: AgentId::new(host, "remote1"),
            name: req.spec.name,
            driver: "fake".into(),
            cwd: "/tmp".into(),
            model: None,
            mode: None,
        })
        .unwrap())
    }

    fn changes(&self) -> Option<RouteChanges> {
        Some(RouteChanges::new(self.routes.subscribe()))
    }
}

fn caller_topology(lead: &AgentId, hosts: &[&str]) -> Topology {
    Topology {
        workstream: "w".into(),
        version: 1,
        peers: vec![card(lead.clone(), "lead")],
        edges: Vec::new(),
        limits: Default::default(),
        paused: false,
        launch: Some(LaunchSettings {
            spawn_policy: SpawnPolicy::Always,
            hosts: hosts.iter().map(|h| h.to_string()).collect(),
            ..Default::default()
        }),
        node_members: Default::default(),
    }
}

async fn lead(n: &Node) -> String {
    n.attach_external(ExternalAttach {
        name: "lead".into(),
        driver: None,
        cwd: None,
    })
    .await
    .unwrap()
    .session
}

fn remote_spec(host: &str, launch: Option<&str>) -> SpawnSpec {
    SpawnSpec {
        host: Some(host.into()),
        launch: launch.map(str::to_string),
        ..spec("helper")
    }
}

#[tokio::test]
async fn a_spawn_on_a_host_the_workstream_does_not_list_is_refused() {
    let dir = Dir::new();
    let n = open(&dir, "a").await;
    let sid = lead(&n).await;
    n.set_topology(caller_topology(&AgentId::new("a", sid.clone()), &["b"]))
        .await
        .unwrap();
    for (i, s) in [remote_spec("c", Some("worker")), remote_spec("b", None)]
        .into_iter()
        .enumerate()
    {
        let e = n
            .spawn(SpawnRequest {
                from: sid.clone(),
                request_id: format!("q{i}"),
                spec: s,
            })
            .await
            .unwrap_err();
        assert_eq!(e.code, codes::SPAWN_REFUSED, "{e:?}");
    }
}

#[tokio::test]
async fn a_remote_launch_is_owed_to_its_host_and_waits_for_a_route_change() {
    let dir = Dir::new();
    let n = open(&dir, "a").await;
    let t = Arc::new(Flaky {
        up: AtomicBool::new(false),
        routes: watch::channel(0).0,
        calls: watch::channel(0).0,
    });
    n.attach_transport(t.clone());
    let sid = lead(&n).await;
    let me = AgentId::new("a", sid.clone());
    n.set_topology(caller_topology(&me, &["b"])).await.unwrap();
    let spawn = {
        let n = n.clone();
        let sid = sid.clone();
        tokio::spawn(async move {
            n.spawn(SpawnRequest {
                from: sid,
                request_id: "q1".into(),
                spec: remote_spec("b", Some("worker")),
            })
            .await
        })
    };
    // While it waits for a route, the spawn is owed to b (so the link to b is wanted).
    let mut needs = n.peer_needs();
    needs
        .wait_for(|m| m.get("b").is_some_and(|need| need.owed > 0))
        .await
        .unwrap();
    // The first attempt failed; nothing retries until the routes change.
    t.calls.subscribe().wait_for(|c| *c >= 1).await.unwrap();
    assert_eq!(*t.calls.borrow(), 1);
    t.up.store(true, Ordering::SeqCst);
    t.routes.send_modify(|v| *v += 1);
    let reply = spawn.await.unwrap().unwrap();
    assert_eq!(reply.agent, AgentId::new("b", "remote1"));
    assert_eq!(*t.calls.borrow(), 2);
    let graph = n.topologies().workstreams.remove(0);
    assert!(graph.peers.iter().any(|p| p.agent == reply.agent));
    assert!(graph
        .edges
        .iter()
        .any(|e| e.from == me && e.to == reply.agent));
    let need = n.peer_needs().borrow().get("b").copied().unwrap();
    assert_eq!(need.owed, 0);
    assert!(need.edge);
}
