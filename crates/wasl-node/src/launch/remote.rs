//! Workers on another host (block 5, D8).
//!
//! The calling host plans and approves a spawn like a local one (its workstream's launch
//! settings list the host in `hosts`), then asks that host's node to start the worker from one
//! of its named launch specs (`wasl.node.spawn` over the node transport) and records the reply
//! as a node member of its workstream, whose agent lives on the other host.
//!
//! The target host admits the call only from a host its launch spec allows (see
//! [`admit_node_spawn`]), checks the spec as it would a local spawn (its spawn policy counts
//! only as `deny`: the caller's side already approved), joins the caller's workstream — the
//! one it has, else a granted one holding just the parent — and records the worker as a node
//! member spawned by the parent, so the parent's handoffs to it pass its edge check.

use wasit_control::{codes as ctl_codes, RpcError};
use wasit_runtime::wire::SessionId;
use wasl_proto::{
    codes, methods, AgentId, DismissReply, NodeDismissRequest, NodeMember, NodeSpawnReply,
    NodeSpawnRequest, PeerCard, PeerStatus, SpawnLaunch, Topology,
};

use super::{edge_policy, refused, settle, Remote, Resolved, TopologySpawnAuthority};
use crate::journal::{Ack, Rec};
use crate::node::{err, now_ms, Node};
use crate::state::State;

/// Why host `from` may not make `req` (refused as `link_refused` by the peer gate): the parent
/// must be an agent of the calling host and the launch spec must exist and allow that host.
pub(crate) fn admit_node_spawn(
    st: &State,
    from: &str,
    req: &NodeSpawnRequest,
) -> Result<(), String> {
    if req.parent.agent.host != from {
        return Err("the asking agent is not on the calling host".into());
    }
    match st.launch_specs.specs.get(&req.launch) {
        None => Err(format!("this host has no launch spec {:?}", req.launch)),
        Some(spec) if !spec.allow_from.iter().any(|h| h == from) => Err(format!(
            "launch spec {:?} does not allow host {from}",
            req.launch
        )),
        Some(_) => Ok(()),
    }
}

/// Why host `from` may not make `req`: only the host of the agent that had a worker spawned
/// may dismiss it.
pub(crate) fn admit_node_dismiss(
    st: &State,
    from: &str,
    req: &NodeDismissRequest,
) -> Result<(), String> {
    match member_by_agent(st, &req.agent) {
        Some((_, m)) if m.spawned_by.host == from => Ok(()),
        _ => Err("not a worker spawned for the calling host".into()),
    }
}

fn member_by_agent<'a>(st: &'a State, agent: &AgentId) -> Option<(&'a str, &'a NodeMember)> {
    st.members.iter().find_map(|(ws, ms)| {
        ms.values()
            .find(|m| m.card.agent == *agent)
            .map(|m| (ws.as_str(), m))
    })
}

/// A transport failure as the launch's error: retryable ones (no route yet) stay retryable,
/// so the request waits for the route; a refusal is final.
fn remote_error(host: &str, e: crate::TransportError) -> RpcError {
    if e.retryable {
        RpcError::new(
            ctl_codes::NOT_CONNECTED,
            format!("host {host} cannot be reached: {}", e.message),
        )
    } else {
        err(
            codes::SPAWN_REFUSED,
            format!("host {host} refused: {}", e.message),
        )
    }
}

impl TopologySpawnAuthority {
    /// Caller side: have `at.host` start the worker of an approved request and record it.
    pub(super) async fn launch_remote(
        &self,
        node: &Node,
        launch: &SpawnLaunch,
        r: Resolved,
        at: Remote,
    ) -> Result<(String, NodeMember), RpcError> {
        let parent = {
            let st = node.lock();
            st.card(&launch.parent).cloned()
        }
        .unwrap_or_else(|| PeerCard {
            agent: launch.parent.clone(),
            name: r.parent_name.clone(),
            driver: String::new(),
            role: String::new(),
            description: String::new(),
            status: PeerStatus::Unknown,
        });
        let req = NodeSpawnRequest {
            request_id: launch.request_id.clone(),
            workstream: r.workstream.clone(),
            parent,
            launch: at.spec.clone(),
            spec: launch.spec.clone(),
            decision: launch.decision.clone(),
        };
        let reply: NodeSpawnReply = call(node, &at.host, methods::NODE_SPAWN, &req).await?;
        let m = NodeMember {
            request_id: launch.request_id.clone(),
            card: PeerCard {
                agent: reply.agent,
                name: reply.name,
                driver: reply.driver,
                role: launch.spec.role.clone(),
                description: String::new(),
                status: PeerStatus::Unknown,
            },
            spawned_by: launch.parent.clone(),
            edge_policy: edge_policy(&r.launch, &launch.decision),
            cwd: Some(reply.cwd),
            model: reply.model,
            mode: reply.mode,
            created_ms: now_ms(),
        };
        self.record_member(node, &r.workstream, &launch.decision, m.clone())
            .await?;
        Ok((r.workstream, m))
    }

    /// Caller side: have the worker's host stop it.
    pub(super) async fn dismiss_remote(
        &self,
        node: &Node,
        member: &NodeMember,
    ) -> Result<DismissReply, RpcError> {
        let req = NodeDismissRequest {
            parent: member.spawned_by.clone(),
            agent: member.card.agent.clone(),
        };
        call(node, &member.card.agent.host, methods::NODE_DISMISS, &req).await
    }

    /// Target side of [`methods::NODE_SPAWN`] (admitted by [`admit_node_spawn`]); idempotent by
    /// request id.
    pub(crate) async fn node_spawn(
        &self,
        req: NodeSpawnRequest,
    ) -> Result<NodeSpawnReply, RpcError> {
        let node = self.node()?;
        let parent = req.parent.agent.clone();
        let existing = {
            let st = node.lock();
            let found = st
                .members_of(&req.workstream)
                .find(|m| m.request_id == req.request_id)
                .cloned();
            found
        };
        let member = match existing {
            Some(m) if m.spawned_by != parent => {
                return Err(refused(format!(
                    "request {} was made by another agent",
                    req.request_id
                )))
            }
            Some(m) => m,
            None => self.start_granted(&node, &req).await?,
        };
        self.start_member(&member, &member.card.driver).await?;
        Ok(NodeSpawnReply {
            agent: member.card.agent.clone(),
            name: member.card.name.clone(),
            driver: member.card.driver.clone(),
            cwd: member.cwd.clone().unwrap_or_default(),
            model: member.model.clone(),
            mode: member.mode.clone(),
        })
    }

    /// Check a first-time [`methods::NODE_SPAWN`] against its launch spec and record its
    /// member (with the granted workstream it needs), durably.
    async fn start_granted(
        &self,
        node: &Node,
        req: &NodeSpawnRequest,
    ) -> Result<NodeMember, RpcError> {
        let parent = &req.parent.agent;
        let spec_settings = {
            let st = node.lock();
            let settings = st
                .launch_specs
                .specs
                .get(&req.launch)
                .cloned()
                .ok_or_else(|| refused(format!("no launch spec {:?} here", req.launch)))?;
            Self::admit(&st, &req.workstream, &settings, parent, &req.spec)?;
            settings
        };
        // The parent's session is on another host: its driver (from its card) still names a
        // CLI this host may run, but its working directory means nothing here — this host's
        // home directory (where a login starts) stands in for it. The spec's and the launch
        // spec's own values come first, and the launch spec's allowed lists still apply.
        let caller =
            (!req.parent.driver.trim().is_empty()).then(|| (req.parent.driver.clone(), home_dir()));
        let (driver, model, cwd, mode) = Self::fill(&spec_settings, &req.spec, caller)?;
        let sid = SessionId::random();
        let m = NodeMember {
            request_id: req.request_id.clone(),
            card: PeerCard {
                agent: AgentId::new(node.host_id(), sid.0.clone()),
                name: req.spec.name.trim().to_string(),
                driver,
                role: req.spec.role.clone(),
                description: String::new(),
                status: PeerStatus::Unknown,
            },
            spawned_by: parent.clone(),
            edge_policy: edge_policy(&spec_settings, &req.decision),
            cwd: Some(cwd),
            model,
            mode,
            created_ms: now_ms(),
        };
        let acks = {
            let mut st = node.lock();
            let mut acks: Vec<Ack> = grant_workstream(node, &mut st, req, &spec_settings)
                .into_iter()
                .collect();
            acks.push(node.put_member(&mut st, &req.workstream, m.clone()));
            acks
        };
        settle(acks).await?;
        Ok(m)
    }

    /// Target side of [`methods::NODE_DISMISS`] (admitted by [`admit_node_dismiss`]).
    pub(crate) async fn node_dismiss(
        &self,
        req: NodeDismissRequest,
    ) -> Result<DismissReply, RpcError> {
        let node = self.node()?;
        let member = {
            let st = node.lock();
            member_by_agent(&st, &req.agent).map(|(_, m)| m.clone())
        };
        let member = member
            .filter(|m| m.spawned_by == req.parent)
            .ok_or_else(|| {
                err(
                    codes::NOT_SPAWNED_BY_CALLER,
                    format!("{} was not spawned by {}", req.agent, req.parent),
                )
            })?;
        let sid = SessionId(member.card.agent.session.clone());
        self.sessions.stop(&sid).await.map_err(|e| {
            RpcError::internal(format!("{} could not be stopped: {e}", member.card.name))
        })?;
        Ok(DismissReply {
            agent: member.card.agent,
            name: member.card.name,
        })
    }
}

/// Add the workstream a remote spawn joins when this host has none of that id: just the parent,
/// with the launch spec as its settings (call under the lock).
fn grant_workstream(
    node: &Node,
    st: &mut State,
    req: &NodeSpawnRequest,
    settings: &wasl_proto::LaunchSettings,
) -> Option<Ack> {
    if st.topo.contains_key(&req.workstream) {
        return None;
    }
    let t = Topology {
        workstream: req.workstream.clone(),
        version: 0,
        peers: vec![req.parent.clone()],
        edges: Vec::new(),
        limits: Default::default(),
        paused: false,
        launch: Some(settings.clone()),
        node_members: Default::default(),
    };
    st.topo.insert(t.workstream.clone(), t.clone());
    let rev = st.next_rev();
    Some(
        node.inner
            .journal
            .submit(rev, now_ms(), Rec::Topology(Box::new(t))),
    )
}

/// Call `method` on `host`'s node over the node transport.
async fn call<P: serde::Serialize, T: serde::de::DeserializeOwned>(
    node: &Node,
    host: &str,
    method: &str,
    p: &P,
) -> Result<T, RpcError> {
    let transport = node.transport().ok_or_else(|| {
        RpcError::new(
            ctl_codes::NOT_CONNECTED,
            format!("no route to host {host} is attached"),
        )
    })?;
    let params = serde_json::to_value(p).map_err(|e| RpcError::internal(e.to_string()))?;
    let v = transport
        .call(host, method, params)
        .await
        .map_err(|e| remote_error(host, e))?;
    serde_json::from_value(v).map_err(|e| RpcError::internal(e.to_string()))
}

/// This host's home directory (`HOME`, on Windows `USERPROFILE`), if set.
fn home_dir() -> Option<String> {
    ["HOME", "USERPROFILE"]
        .iter()
        .filter_map(std::env::var_os)
        .map(|h| h.to_string_lossy().into_owned())
        .find(|h| !h.is_empty())
}
