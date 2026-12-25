//! Direct node-to-node links (block 3): this node keeps one live connection to each host it
//! needs, either dialed by it (over ssh, [`dial`]) or dialed by that host (an inbound
//! connection on the peer server), and routes node-to-node messages over it
//! ([`DirectTransport`]).
//!
//! One actor owns the links. It reacts to what the node needs ([`Node::peer_needs`]), to
//! inbound connections coming and going (the peer server's connection changes), to each dialed
//! link's supervisor state, and to the methods of [`Links::service`]:
//!
//! * a host is *wanted* while an edge joins it or a message is owed to it;
//! * not wanted: a dialed link is stopped (an inbound one is never closed by this side);
//! * wanted and connected inbound: this node does not dial (a dial in progress is stopped,
//!   except by the host whose id sorts first, which keeps its own);
//! * wanted, nothing inbound, not dialing: a supervised dial starts; it parks (needs a
//!   connection) when it has no route, reaches the wrong host, or runs out of backoff, and
//!   waits for a new route or a retry;
//! * both directions connected at once: the host whose id sorts first (bytes) keeps the link it
//!   dialed, the other stops its own, so each pair ends with one connection;
//! * a shared ssh connection (an ssh master someone started at the host's [`master_path`]) is
//!   the route tried first while it listens, and one appearing dials at once a wanted link
//!   that is down: the master directory is watched (no polling), so a person who signs in by
//!   hand unblocks a link that waits for a connection;
//! * each entry of a link into `needs_connection` starts a new *episode*
//!   ([`LinkView::episode`]); one interactive sign-in is granted per episode
//!   (`wasl.link.claim_sign_in`), so several agents seeing the same parked link open one
//!   sign-in window between them, not one each.

mod dial;
mod file;
mod master;
mod service;
mod transport;
mod view;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use wasit_control::{
    codes as ctl_codes, connector_reporting, Admission, Backoff, Connection, ControlServer, Hello,
    LinkState, RpcError, Service, Supervised, SupervisedConfig, SupervisedOptions,
};
use wasit_diag::{Code, Ident};
use wasl_proto::diag::{emit, WaslEvent};
use wasl_proto::{LinkDirection, LinkStateView, LinkView, LinksEvent};

use crate::node::{Node, PeerNeed, PeerNeeds};

pub use dial::{host_key_alias, master_path};
pub use transport::DirectTransport;

use dial::Dialer;
pub(crate) use file::{check_host, LinkStore};
use view::{dialed_view, view_codes, AttemptCode};

/// Default first retry delay of a dialed link.
pub const LINK_BACKOFF_INITIAL: Duration = Duration::from_secs(5);

/// Default longest retry delay of a dialed link. A link stops retrying by itself once its next
/// delay would exceed this (the supervisor's `Backoff::exhausted`).
pub const LINK_BACKOFF_MAX: Duration = Duration::from_secs(15 * 60);

/// The backoff of dialed links: delays double from `initial`, are capped at `max` (past which
/// the link gives up), and jitter by ±10%.
pub fn link_backoff(initial: Duration, max: Duration) -> Backoff {
    Backoff {
        initial,
        max,
        multiplier: 2.0,
        jitter: 0.1,
    }
}

/// Settings of [`Links`].
#[derive(Debug, Clone)]
pub struct LinksConfig {
    /// This node's host id.
    pub local: String,
    /// Where link files live (`<data>/links`; one directory per host).
    pub dir: PathBuf,
    /// Where shared ssh connections are looked for (`<run>/ssh`, machine-local; created `0700`
    /// and watched by [`Links::start`]). See [`master_path`].
    pub master_dir: PathBuf,
    /// The hello this node dials with (its `host_id` is `local`).
    pub hello: Hello,
    pub backoff: Backoff,
    /// Bound on one route of one attempt.
    pub route_timeout: Duration,
    /// Bound on one node-to-node call over a link.
    pub call_timeout: Duration,
}

impl LinksConfig {
    pub fn new(
        local: impl Into<String>,
        dir: impl Into<PathBuf>,
        master_dir: impl Into<PathBuf>,
        hello: Hello,
    ) -> Self {
        LinksConfig {
            local: local.into(),
            dir: dir.into(),
            master_dir: master_dir.into(),
            hello,
            backoff: link_backoff(LINK_BACKOFF_INITIAL, LINK_BACKOFF_MAX),
            route_timeout: Duration::from_secs(30),
            call_timeout: Duration::from_secs(20),
        }
    }
}

/// The links of one node. Cheap to clone. See the module docs.
#[derive(Clone)]
pub struct Links {
    shared: Arc<Shared>,
}

/// What the actor is told.
enum Msg {
    /// A dialed link's supervisor (spawned as generation `gen`) changed state.
    State {
        host: String,
        gen: u64,
        state: LinkState,
    },
    /// A route changed or a retry was asked: dial now if the link is down. Answered with the
    /// link's view afterwards.
    Kick {
        host: String,
        reply: oneshot::Sender<LinkView>,
    },
    /// Something appeared at `<master dir>/l-<hex>` (see [`master_path`]): an ssh master may
    /// listen there now.
    MasterAppeared { hex: String },
}

/// One host the actor knows.
struct Entry {
    /// The dial of this host, while this node dials it.
    sup: Option<Supervised>,
    /// Which spawn `sup` is (a stopped supervisor's last reports are ignored).
    gen: u64,
    /// `sup`'s state as last reported (`Stopped` without one).
    sup_state: LinkState,
    /// How `sup`'s last attempt failed (set by its connector).
    last: Arc<Mutex<Option<AttemptCode>>>,
    /// The view last announced.
    view: Option<LinkView>,
}

impl Entry {
    fn new() -> Self {
        Entry {
            sup: None,
            gen: 0,
            sup_state: LinkState::Stopped,
            last: Arc::new(Mutex::new(None)),
            view: None,
        }
    }

    fn dialed_connected(&self) -> bool {
        self.sup.is_some() && self.sup_state.is_connected()
    }

    /// Stops this node's dial (its connection, if any, closes).
    fn stop_dial(&mut self) {
        if let Some(s) = self.sup.take() {
            tokio::spawn(async move { s.stop().await });
        }
        self.sup_state = LinkState::Stopped;
    }

    fn compute(
        &self,
        host: &str,
        inbound: bool,
        owed: u32,
        master: String,
        episode: u64,
    ) -> LinkView {
        let last = *self.last.lock().unwrap_or_else(|e| e.into_inner());
        let own = self
            .sup
            .as_ref()
            .map(|_| dialed_view(&self.sup_state, last));
        let state = match own {
            Some(s @ LinkStateView::Connected { .. }) => s,
            _ if inbound => LinkStateView::Connected {
                direction: LinkDirection::Inbound,
            },
            Some(s) => s,
            None => LinkStateView::Idle,
        };
        LinkView {
            host: host.to_string(),
            state,
            owed,
            master_path: master,
            episode,
        }
    }
}

/// The sign-in episodes of one host. Kept apart from [`Entry`], which is dropped while a host
/// is not wanted: an episode number must never repeat for a host, or a claim made in an old
/// episode could be granted again.
#[derive(Debug, Default, Clone, Copy)]
struct Episodes {
    /// Entries into `needs_connection` so far.
    current: u64,
    /// The episode whose sign-in was granted last (0: none).
    claimed: u64,
}

#[derive(Default)]
struct Table {
    entries: BTreeMap<String, Entry>,
    next_gen: u64,
    episodes: BTreeMap<String, Episodes>,
}

impl Table {
    fn episode(&self, host: &str) -> u64 {
        self.episodes.get(host).map_or(0, |e| e.current)
    }

    /// The episode of `host` once its link is (`parked`) or is not in `needs_connection`,
    /// having been in it before (`was_parked`) or not: entering starts the next episode.
    fn note_parked(&mut self, host: &str, was_parked: bool, parked: bool) -> u64 {
        let eps = self.episodes.entry(host.to_string()).or_default();
        if parked && !was_parked {
            eps.current += 1;
        }
        eps.current
    }

    /// Grants the sign-in of `episode` of `host` once, and only while the link is in it.
    fn claim_sign_in(&mut self, host: &str, episode: u64) -> bool {
        let parked = self
            .entries
            .get(host)
            .and_then(|e| e.view.as_ref())
            .is_some_and(|v| matches!(v.state, LinkStateView::NeedsConnection { .. }));
        let Some(ep) = self.episodes.get_mut(host) else {
            return false;
        };
        if !parked || ep.current != episode || ep.claimed >= episode {
            return false;
        }
        ep.claimed = episode;
        true
    }
}

struct Shared {
    cfg: LinksConfig,
    dialer: Arc<Dialer>,
    peer_server: ControlServer,
    needs: watch::Receiver<PeerNeeds>,
    table: Mutex<Table>,
    /// Sent under the table lock, so a subscriber's snapshot and its events never overlap.
    events: broadcast::Sender<LinksEvent>,
    /// Bumped when a link to some host comes up or goes down (see [`DirectTransport`]).
    routes: watch::Sender<u64>,
    cmds: mpsc::UnboundedSender<Msg>,
    stop: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
    /// Watches [`LinksConfig::master_dir`] while the links run (`None` when the watch could
    /// not start: recorded, and a master then only helps at the next dial).
    master_watch: Mutex<Option<master::MasterWatch>>,
}

impl Shared {
    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn need(&self, host: &str) -> PeerNeed {
        self.needs.borrow().get(host).copied().unwrap_or_default()
    }

    /// The live inbound connection from `host`, if any (the newest when there are several).
    fn inbound(&self, host: &str) -> Option<Connection> {
        self.peer_server
            .connections()
            .into_iter()
            .filter(|c| !c.is_closed() && c.remote_hello().host_id.0 == host)
            .max_by_key(Connection::id)
    }

    fn inbound_hosts(&self) -> BTreeSet<String> {
        self.peer_server
            .connections()
            .iter()
            .filter(|c| !c.is_closed())
            .map(|c| c.remote_hello().host_id.0.clone())
            .collect()
    }

    fn master_path(&self, host: &str) -> String {
        master_path(&self.cfg.master_dir, host)
            .to_string_lossy()
            .into_owned()
    }

    /// The view of `host` now (idle when the actor does not know it).
    fn view(&self, host: &str) -> LinkView {
        let owed = self.need(host).owed;
        let master = self.master_path(host);
        let t = self.table();
        let episode = t.episode(host);
        match t.entries.get(host) {
            Some(e) => e.view.clone().unwrap_or_else(|| {
                e.compute(host, self.inbound(host).is_some(), owed, master, episode)
            }),
            None => LinkView {
                host: host.to_string(),
                state: if self.inbound(host).is_some() {
                    LinkStateView::Connected {
                        direction: LinkDirection::Inbound,
                    }
                } else {
                    LinkStateView::Idle
                },
                owed,
                master_path: master,
                episode,
            },
        }
    }

    fn views(&self) -> Vec<LinkView> {
        self.table()
            .entries
            .values()
            .filter_map(|e| e.view.clone())
            .collect()
    }

    /// Starts dialing `host` (call with the table locked).
    fn spawn_dial(&self, t: &mut Table, host: &str) {
        t.next_gen += 1;
        let gen = t.next_gen;
        let last = Arc::new(Mutex::new(None));
        let connector = {
            let (dialer, host, last) = (self.dialer.clone(), host.to_string(), last.clone());
            connector_reporting(move |attempt| {
                let (dialer, host, last) = (dialer.clone(), host.clone(), last.clone());
                async move { dialer.connect(&host, &attempt, &last).await }
            })
        };
        let on_state = {
            let (tx, host) = (self.cmds.clone(), host.to_string());
            Arc::new(move |s: &LinkState| {
                let _ = tx.send(Msg::State {
                    host: host.clone(),
                    gen,
                    state: s.clone(),
                });
            })
        };
        let sup = Supervised::spawn(
            connector,
            SupervisedOptions {
                config: SupervisedConfig {
                    backoff: self.cfg.backoff.clone(),
                    // Each route is bounded by itself (`route_timeout`); an attempt is as long
                    // as its routes.
                    connect_timeout: None,
                    ..SupervisedConfig::default()
                },
                hooks: None,
                on_state: Some(on_state),
                diag: Some(Ident::new(&format!("links:{host}"))),
                diag_host: Some(Ident::new(host)),
            },
        );
        let e = t.entries.entry(host.to_string()).or_insert_with(Entry::new);
        e.sup_state = sup.current_state();
        e.sup = Some(sup);
        e.gen = gen;
        e.last = last;
    }

    /// Applies the rules of the module docs to every host, then announces what changed.
    fn reconcile(&self) {
        let needs = self.needs.borrow().clone();
        let inbound = self.inbound_hosts();
        let local = self.cfg.local.as_bytes();
        let mut t = self.table();
        let hosts: BTreeSet<String> = needs
            .keys()
            .chain(inbound.iter())
            .chain(t.entries.keys())
            .filter(|h| h.as_str() != self.cfg.local)
            .cloned()
            .collect();
        let mut routes_changed = false;
        for host in hosts {
            let need = needs.get(&host).copied().unwrap_or_default();
            let wanted = need.edge || need.owed > 0;
            let inb = inbound.contains(&host);
            let first = local < host.as_bytes();
            let dial_needed = {
                let e = t.entries.entry(host.clone()).or_insert_with(Entry::new);
                if !wanted {
                    e.stop_dial();
                } else if inb {
                    // The host that sorts first keeps its own dial (connected, or still
                    // connecting: the other side drops its own once this one lands); the other
                    // rides the inbound link.
                    let keep = first
                        && (e.dialed_connected()
                            || matches!(e.sup_state, LinkState::Connecting { .. }));
                    if !keep {
                        e.stop_dial();
                    }
                }
                wanted && !inb && e.sup.is_none()
            };
            if dial_needed {
                self.spawn_dial(&mut t, &host);
            }
            let e = t.entries.get_mut(&host).expect("entry made above");
            if !wanted && !inb && e.sup.is_none() {
                let announced = e.view.is_some();
                if announced && e.view.as_ref().is_some_and(is_up) {
                    routes_changed = true;
                }
                t.entries.remove(&host);
                if announced {
                    let _ = self.events.send(LinksEvent::Removed { host });
                }
                continue;
            }
            let parked = |v: &LinkView| matches!(v.state, LinkStateView::NeedsConnection { .. });
            let was_parked = e.view.as_ref().is_some_and(parked);
            let master = self.master_path(&host);
            let mut view = e.compute(&host, inb, need.owed, master, 0);
            view.episode = t.note_parked(&host, was_parked, parked(&view));
            let e = t.entries.get_mut(&host).expect("entry made above");
            if e.view.as_ref() != Some(&view) {
                if e.view.as_ref().map(is_up) != Some(is_up(&view)) {
                    routes_changed = true;
                }
                // Recorded when the state changes, not on every change of what is owed.
                if e.view.as_ref().map(|v| &v.state) != Some(&view.state) {
                    let (state, code) = view_codes(&view.state);
                    emit(WaslEvent::LinkState {
                        host: Ident::new(&host),
                        state: Code::st(state),
                        code: code.map(|c| Code::new(&c)),
                    });
                }
                e.view = Some(view.clone());
                let _ = self.events.send(LinksEvent::Changed { link: view });
            }
        }
        drop(t);
        if routes_changed {
            self.routes.send_modify(|n| *n += 1);
        }
    }

    fn handle(&self, msg: Msg) {
        match msg {
            Msg::State { host, gen, state } => {
                if let Some(e) = self.table().entries.get_mut(&host) {
                    if e.gen == gen && e.sup.is_some() {
                        e.sup_state = state;
                    }
                }
            }
            Msg::Kick { host, reply } => {
                if let Some(e) = self.table().entries.get(&host) {
                    if let Some(s) = e.sup.as_ref().filter(|_| !e.dialed_connected()) {
                        s.reconnect_now();
                    }
                }
                self.reconcile();
                let _ = reply.send(self.view(&host));
            }
            Msg::MasterAppeared { hex } => {
                // A link that waits (parked or backing off) for the host of that master tries
                // now, the ride first; one that is connected or connecting is left alone.
                let t = self.table();
                let found = t.entries.iter().find(|(h, _)| dial::master_hex(h) == hex);
                if let Some((_, e)) = found {
                    if let Some(s) = e.sup.as_ref().filter(|_| {
                        !matches!(
                            e.sup_state,
                            LinkState::Connected { .. } | LinkState::Connecting { .. }
                        )
                    }) {
                        s.reconnect_now();
                    }
                }
            }
        }
    }

    /// Asks the actor to dial `host` now if its link is down; returns the view afterwards.
    async fn kick(&self, host: &str) -> LinkView {
        let (reply, rx) = oneshot::channel();
        let sent = self.cmds.send(Msg::Kick {
            host: host.to_string(),
            reply,
        });
        match sent {
            Ok(()) => rx.await.unwrap_or_else(|_| self.view(host)),
            Err(_) => self.view(host),
        }
    }
}

fn is_up(v: &LinkView) -> bool {
    matches!(v.state, LinkStateView::Connected { .. })
}

/// The actor (see the module docs); ends at [`Links::shutdown`], stopping every dial.
async fn run(shared: Arc<Shared>, mut cmds: mpsc::UnboundedReceiver<Msg>) {
    let mut needs = shared.needs.clone();
    let mut conns = shared.peer_server.connection_changes();
    loop {
        shared.reconcile();
        tokio::select! {
            _ = shared.stop.cancelled() => break,
            r = needs.changed() => if r.is_err() { break },
            r = conns.changed() => if r.is_err() { break },
            m = cmds.recv() => match m {
                Some(m) => shared.handle(m),
                None => break,
            },
        }
    }
    let dials: Vec<Supervised> = shared
        .table()
        .entries
        .values_mut()
        .filter_map(|e| e.sup.take())
        .collect();
    futures::future::join_all(dials.iter().map(Supervised::stop)).await;
}

impl Links {
    /// Starts the links of `node`, whose peer endpoint is served by `peer_server` (its inbound
    /// connections are the links other hosts dialed).
    pub fn start(cfg: LinksConfig, node: &Node, peer_server: ControlServer) -> Links {
        let (cmds, rx) = mpsc::unbounded_channel();
        let dialer = Arc::new(Dialer {
            local: cfg.local.clone(),
            store: LinkStore::new(cfg.dir.clone()),
            master_dir: cfg.master_dir.clone(),
            hello: cfg.hello.clone(),
            service: crate::service::peer_gate(node),
            route_timeout: cfg.route_timeout,
        });
        let master_watch = master::MasterWatch::start(&cfg.master_dir, cmds.clone());
        let shared = Arc::new(Shared {
            cfg,
            dialer,
            peer_server,
            needs: node.peer_needs(),
            table: Mutex::new(Table::default()),
            events: broadcast::channel(256).0,
            routes: watch::channel(0).0,
            cmds,
            stop: CancellationToken::new(),
            task: Mutex::new(None),
            master_watch: Mutex::new(master_watch),
        });
        let task = tokio::spawn(run(shared.clone(), rx));
        *shared.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
        Links { shared }
    }

    /// The transport that routes node-to-node calls over these links, falling back to `relay`
    /// (the route attached before, e.g. the hub's) for a host with no link.
    pub fn transport(&self, relay: Option<Arc<dyn crate::PeerTransport>>) -> DirectTransport {
        DirectTransport::new(self.shared.clone(), relay)
    }

    /// This node's host id.
    pub fn local(&self) -> &str {
        &self.shared.cfg.local
    }

    /// Where a shared ssh connection to `host` is looked for (see [`master_path`]).
    pub fn master_path(&self, host: &str) -> PathBuf {
        master_path(&self.shared.cfg.master_dir, host)
    }

    /// Dials `host` now if its link is down (a parked or backing-off link tries at once, as
    /// `wasl.link.retry` does); the view afterwards.
    pub async fn kick(&self, host: &str) -> LinkView {
        self.shared.kick(host).await
    }

    /// One dial of `host` over `route` (or the link's own routes) that is closed again at
    /// once, as `wasl.link.test` does. Nothing is stored.
    pub async fn test(
        &self,
        host: &str,
        route: Option<wasl_proto::LinkRoute>,
    ) -> wasl_proto::LinkTestOutcome {
        self.shared.dialer.test(host, route).await
    }

    /// The link files (for the pairing, which keeps its keys next to them).
    pub(crate) fn store(&self) -> &LinkStore {
        &self.shared.dialer.store
    }

    /// The `wasl.links.*` / `wasl.link.*` methods and the `wasl.links` topic (for this node's own
    /// clients only: never mount it where a peer connects).
    pub fn service(&self) -> Arc<dyn Service> {
        Arc::new(service::LinksService::new(self.shared.clone()))
    }

    /// The admission of a connection on the peer endpoint whose dialer said it is host `from`:
    /// its hello must say the same.
    pub fn peer_admission(&self, from: &str) -> Arc<dyn Admission> {
        Arc::new(PeerAdmission {
            from: from.to_string(),
            shared: Arc::downgrade(&self.shared),
        })
    }

    /// Stops the actor and every dial (bounded by each supervisor's own stop).
    pub async fn shutdown(&self) {
        self.shared.stop.cancel();
        // No master can start a dial from here on.
        drop(
            self.shared
                .master_watch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take(),
        );
        let task = self
            .shared
            .task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(t) = task {
            let _ = t.await;
        }
    }
}

/// Admits a peer connection only for the host its dialer named, and not while this node, the
/// host of the pair whose id sorts first, is dialing (or has dialed) that host itself: the pair
/// then settles on this node's dial without both connecting first (the refused side backs off
/// and rides this node's link once it lands; see the module docs).
struct PeerAdmission {
    from: String,
    shared: std::sync::Weak<Shared>,
}

impl Admission for PeerAdmission {
    fn admit(&self, client: &Hello) -> Result<(), RpcError> {
        if client.host_id.0 != self.from {
            return Err(RpcError::new(
                ctl_codes::LINK_REFUSED,
                format!(
                    "the link was opened for host {} but the peer says it is {}",
                    self.from, client.host_id.0
                ),
            ));
        }
        let Some(shared) = self.shared.upgrade() else {
            return Ok(());
        };
        let first = shared.cfg.local.as_bytes() < self.from.as_bytes();
        let dialing = shared.table().entries.get(&self.from).is_some_and(|e| {
            e.sup.is_some()
                && matches!(
                    e.sup_state,
                    LinkState::Connecting { .. } | LinkState::Connected { .. }
                )
        });
        if first && dialing {
            return Err(RpcError::new(
                ctl_codes::LINK_REFUSED,
                format!(
                    "host {} is dialing {} itself: its link is the pair's",
                    shared.cfg.local, self.from
                ),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasl_proto::NeedsConnectionCode;

    fn parked_view(host: &str, episode: u64) -> LinkView {
        LinkView {
            host: host.into(),
            state: LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::Auth,
            },
            owed: 1,
            master_path: String::new(),
            episode,
        }
    }

    #[test]
    fn each_entry_into_needs_connection_is_a_new_episode() {
        let mut t = Table::default();
        assert_eq!(t.note_parked("b", false, false), 0);
        assert_eq!(t.note_parked("b", false, true), 1);
        // Still parked (e.g. the code changed): the same episode.
        assert_eq!(t.note_parked("b", true, true), 1);
        assert_eq!(t.note_parked("b", true, false), 1);
        assert_eq!(t.note_parked("b", false, true), 2);
        assert_eq!(t.note_parked("c", false, true), 1);
    }

    #[test]
    fn one_sign_in_is_granted_per_episode_and_only_while_parked() {
        let mut t = Table::default();
        assert!(!t.claim_sign_in("b", 1), "unknown host");
        let ep = t.note_parked("b", false, true);
        let mut e = Entry::new();
        e.view = Some(parked_view("b", ep));
        t.entries.insert("b".into(), e);
        assert!(!t.claim_sign_in("b", ep + 1), "not the current episode");
        assert!(t.claim_sign_in("b", ep));
        assert!(!t.claim_sign_in("b", ep), "granted once");
        // The link connects, then parks again: a new episode, a new grant.
        t.note_parked("b", true, false);
        let view = t
            .entries
            .get_mut("b")
            .and_then(|e| e.view.as_mut())
            .unwrap();
        view.state = LinkStateView::Connecting;
        assert!(!t.claim_sign_in("b", ep), "not parked");
        let ep2 = t.note_parked("b", false, true);
        let view = t
            .entries
            .get_mut("b")
            .and_then(|e| e.view.as_mut())
            .unwrap();
        *view = parked_view("b", ep2);
        assert!(!t.claim_sign_in("b", ep), "an old episode");
        assert!(t.claim_sign_in("b", ep2));
    }
}
