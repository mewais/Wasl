//! Dialing a host: which routes a link tries and in what order, the command of each, and one
//! connect over a route (bounded, with the far host checked).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wasit_control::ssh::{ssh_argv, SshMode, SshProfile, SshTarget};
use wasit_control::{
    codes, Attempt, ClientOptions, CommandFailureKind, CommandSpec, CommandTransport, ConnConfig,
    ConnectError, ControlClient, Hello, RpcError, Service,
};
use wasit_diag::{Code, Ident, Ms};
use wasl_proto::diag::{emit, foreign, WaslEvent};
use wasl_proto::{LinkCandidate, LinkFile, LinkRoute, LinkTarget, LinkTestOutcome};

use super::file::LinkStore;
use super::view::AttemptCode;

/// One route to a host, as the link tries it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Route {
    /// The shared ssh connection at the host's master path, riding with `candidate`'s target
    /// (see [`ride_candidate`]).
    Ride { candidate: LinkCandidate },
    /// The user's own command; replaces every candidate.
    Custom(Vec<String>),
    /// A candidate (the one that worked last is tried first).
    Candidate {
        candidate: LinkCandidate,
        last_good: bool,
    },
}

impl Route {
    fn label(&self) -> &'static str {
        match self {
            Route::Ride { .. } => "ride",
            Route::Custom(_) => "custom",
            Route::Candidate {
                last_good: true, ..
            } => "last_good",
            Route::Candidate { .. } => "candidate",
        }
    }
}

/// The name `host`'s pinned host keys are filed under (`HostKeyAlias`): a peer's key is pinned
/// independently of the address it is reached at.
pub fn host_key_alias(host: &str) -> String {
    format!("wasl-{host}")
}

/// The shared ssh connection to `host` is looked for at `<master_dir>/l-<16 hex of
/// sha256(host)>`: a fixed, short name (a socket path has a small length limit) that a person or
/// a tool can compute for a host id without asking this node.
pub fn master_path(master_dir: &Path, host: &str) -> PathBuf {
    master_dir.join(format!("l-{}", master_hex(host)))
}

/// The name part of [`master_path`] after `l-`.
pub(crate) fn master_hex(host: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(host.as_bytes());
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// Whether an ssh master listens at `path` (a socket is there; a stale one fails its ride and
/// the routes after it are tried).
pub(crate) fn master_listening(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        std::fs::metadata(path).is_ok_and(|m| m.file_type().is_socket())
    }
    // OpenSSH for Windows has no shared connections.
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

/// The target a ride uses: the master decides where it goes, but ssh still needs a
/// destination and the program to run there — those of the last good candidate, else the
/// first candidate, else the host's key alias `wasl-<host>` running `wasl`.
fn ride_candidate(host: &str, file: &LinkFile) -> LinkCandidate {
    file.last_good
        .clone()
        .or_else(|| file.candidates.first().cloned())
        .unwrap_or_else(|| LinkCandidate {
            target: LinkTarget {
                address: format!("wasl-{host}"),
                ..LinkTarget::default()
            },
            program: "wasl".into(),
        })
}

/// The routes of `file` to `host` in the order a link tries them: a ride on the shared
/// connection first while one listens (`master_up`; someone signed in by hand, so it is the
/// route that works now), then the custom command alone when there is one, else the last good
/// candidate, then every other candidate in order.
pub(crate) fn routes(host: &str, file: &LinkFile, master_up: bool) -> Vec<Route> {
    let mut v: Vec<Route> = Vec::new();
    if master_up {
        v.push(Route::Ride {
            candidate: ride_candidate(host, file),
        });
    }
    if let Some(c) = &file.custom {
        v.push(Route::Custom(c.clone()));
        return v;
    }
    if let Some(g) = &file.last_good {
        v.push(Route::Candidate {
            candidate: g.clone(),
            last_good: true,
        });
    }
    for c in &file.candidates {
        if file.last_good.as_ref() != Some(c) {
            v.push(Route::Candidate {
                candidate: c.clone(),
                last_good: false,
            });
        }
    }
    v
}

/// Dials the links of the node of host `local`.
pub(crate) struct Dialer {
    pub local: String,
    pub store: LinkStore,
    /// Where shared ssh connections are looked for (see [`master_path`]).
    pub master_dir: PathBuf,
    pub hello: Hello,
    /// What the far node may call back over a link this node dialed.
    pub service: Arc<dyn Service>,
    /// Bound on one route (spawn, ssh, the far daemon's start and the handshake).
    pub route_timeout: Duration,
}

impl Dialer {
    /// The shared connection path of `host`.
    pub fn master(&self, host: &str) -> PathBuf {
        master_path(&self.master_dir, host)
    }

    /// The ssh target of `candidate` to `host`, with the pair key and pinned host keys of the
    /// link by default.
    fn target(&self, host: &str, t: &LinkTarget) -> SshTarget {
        let dir = self.store.host_dir(host);
        SshTarget {
            address: t.address.clone(),
            user: t.user.clone(),
            port: t.port,
            jump: t.jump.clone(),
            identity_file: Some(
                t.identity_file
                    .clone()
                    .unwrap_or_else(|| dir.join("id_ed25519").to_string_lossy().into_owned()),
            ),
            known_hosts_file: Some(
                t.known_hosts_file
                    .clone()
                    .unwrap_or_else(|| dir.join("known_hosts").to_string_lossy().into_owned()),
            ),
            options: t.options.clone(),
        }
    }

    /// The command of `route` to `host`: ssh (or the custom command), then the far bridge.
    pub fn argv(&self, host: &str, route: &Route) -> Vec<String> {
        let profile = SshProfile::PeerLink {
            host_key_alias: host_key_alias(host),
        };
        let (mut argv, program) = match route {
            Route::Custom(c) => (c.clone(), "wasl".to_string()),
            Route::Candidate { candidate, .. } => (
                ssh_argv(
                    &self.target(host, &candidate.target),
                    SshMode::Isolated,
                    &profile,
                ),
                candidate.program.clone(),
            ),
            Route::Ride { candidate } => {
                let control = self.master(host);
                (
                    ssh_argv(
                        &self.target(host, &candidate.target),
                        SshMode::Ride { control: &control },
                        &profile,
                    ),
                    candidate.program.clone(),
                )
            }
        };
        argv.extend([
            program,
            "bridge".into(),
            "--peer".into(),
            "--from".into(),
            self.local.clone(),
            "--to".into(),
            host.to_string(),
        ]);
        argv
    }

    /// Why `route` is not dialed to `host` for want of a pair: a candidate that relies on a
    /// default pair file (its key or its pinned host keys, when its target leaves that file
    /// unset) while that file does not exist. `None` when the route may be dialed. Custom and
    /// ride routes are never judged here.
    ///
    /// Such a route is skipped rather than dialed because ssh checks the host keys file first:
    /// with a missing `known_hosts` it reports a host-key error, which would send a person to
    /// the pin instead of to pairing again.
    pub(crate) fn unpaired(&self, host: &str, route: &Route) -> Option<String> {
        let Route::Candidate { candidate, .. } = route else {
            return None;
        };
        let t = &candidate.target;
        let dir = self.store.host_dir(host);
        let key_missing = t.identity_file.is_none() && !dir.join("id_ed25519").is_file();
        let pin_missing = t.known_hosts_file.is_none() && !dir.join("known_hosts").is_file();
        (key_missing || pin_missing).then(|| {
            format!("not paired with {host} (no pair key/pin); pair again or set a connection")
        })
    }

    /// One connect to `host` over `route`, recorded as an attempt with label `what`. Ends
    /// within the route bound; a far node that is not `host` is closed and refused as
    /// `wrong_host`. A route [`unpaired`](Self::unpaired) judges is not dialed: it fails as an
    /// authentication need at once.
    async fn dial(
        &self,
        host: &str,
        route: &Route,
        what: &'static str,
        attempt: Option<&Attempt>,
    ) -> Result<ControlClient, ConnectError> {
        emit(WaslEvent::LinkAttempt {
            host: Ident::new(host),
            route: Code::st(what),
        });
        let began = Instant::now();
        let r = match self.unpaired(host, route) {
            Some(detail) => Err(ConnectError::Command {
                kind: CommandFailureKind::AuthNeeded,
                exit_code: None,
                stderr: detail,
            }),
            None => {
                let mut spec = CommandSpec::new(self.argv(host, route));
                if let Some(a) = attempt {
                    spec = spec.traced(Ident::new(&format!("links:{host}")), a);
                }
                let mut opts = ClientOptions::new(self.hello.clone())
                    .service(self.service.clone())
                    .config(ConnConfig {
                        // A peer node is no client installation: what it stamps on frames is
                        // not trusted.
                        trust_frame_client: false,
                        ..ConnConfig::default()
                    });
                opts.await_ready = true;
                match tokio::time::timeout(
                    self.route_timeout,
                    CommandTransport::connect(&spec, opts),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => Err(ConnectError::Timeout),
                }
            }
        };
        let r = r.and_then(|c| {
            let reached = c.remote_hello().host_id.0.clone();
            if reached == host {
                Ok(c)
            } else {
                c.close();
                Err(ConnectError::Refused(RpcError::new(
                    codes::WRONG_HOST,
                    format!("the route to {host} reached host {reached}"),
                )))
            }
        });
        r.map_err(|e| {
            let e = batch_mode(e);
            let code = AttemptCode::of(&e);
            emit(WaslEvent::LinkAttemptFailed {
                host: Ident::new(host),
                route: Code::st(what),
                code: Code::st(code.as_str()),
                // What ssh or the far side said: code, length and fingerprint only.
                error: foreign(code.as_str(), &e.to_string()),
                ms: Ms::of(began.elapsed()),
            });
            e
        })
    }

    /// One attempt of the link to `host`: reads its link file, tries each route in order and
    /// returns the first connection. When every route fails it returns a failure worth backing
    /// off on if there was one (so a host down on one route is retried), else the first
    /// failure. `last` is set to the class of what is returned (`None` on success); the link's
    /// view reads it. A candidate that connected becomes the file's `last_good`.
    pub async fn connect(
        &self,
        host: &str,
        attempt: &Attempt,
        last: &Mutex<Option<AttemptCode>>,
    ) -> Result<ControlClient, ConnectError> {
        let set = |c: Option<AttemptCode>| *last.lock().unwrap_or_else(|e| e.into_inner()) = c;
        let file = match self.store.read(host).await {
            Ok(f) => f,
            Err(e) => {
                emit(WaslEvent::LinkFileFailed {
                    host: Ident::new(host),
                    error: wasit_diag::ErrorInfo::io(&e),
                });
                set(Some(AttemptCode::Config));
                return Err(ConnectError::Spawn(format!(
                    "the link file of {host} cannot be read: {e}"
                )));
            }
        };
        let routes = routes(host, &file, master_listening(&self.master(host)));
        if routes.is_empty() {
            set(Some(AttemptCode::NoCandidates));
            // Parks the link (the supervisor never retries a command it cannot start) until a
            // route is given.
            return Err(ConnectError::Spawn(format!("no route to {host} is known")));
        }
        let mut backoff: Option<(ConnectError, AttemptCode)> = None;
        let mut first: Option<(ConnectError, AttemptCode)> = None;
        for route in &routes {
            match self.dial(host, route, route.label(), Some(attempt)).await {
                Ok(client) => {
                    set(None);
                    if let Route::Candidate {
                        candidate,
                        last_good: false,
                    } = route
                    {
                        self.remember(host, candidate.clone()).await;
                    }
                    return Ok(client);
                }
                Err(e) => {
                    let code = AttemptCode::of(&e);
                    if code.backs_off() {
                        backoff.get_or_insert((e, code));
                    } else {
                        first.get_or_insert((e, code));
                    }
                }
            }
        }
        let (e, code) = backoff.or(first).expect("at least one route was tried");
        set(Some(code));
        Err(e)
    }

    /// Records `candidate` as the route that worked, unless it was removed meanwhile.
    async fn remember(&self, host: &str, candidate: LinkCandidate) {
        let r = self
            .store
            .update(host, move |f| {
                if f.candidates.contains(&candidate) {
                    f.last_good = Some(candidate);
                }
            })
            .await;
        if let Err(e) = r {
            emit(WaslEvent::LinkFileFailed {
                host: Ident::new(host),
                error: wasit_diag::ErrorInfo::io(&e),
            });
        }
    }

    /// `wasl.link.test`: one connect over `route` (or the link's own routes, until one works),
    /// closed at once. Nothing is stored.
    pub async fn test(&self, host: &str, route: Option<LinkRoute>) -> LinkTestOutcome {
        let began = Instant::now();
        let routes = match route {
            Some(LinkRoute::Custom(c)) => vec![Route::Custom(c)],
            Some(LinkRoute::Candidate(c)) => vec![Route::Candidate {
                candidate: c,
                last_good: false,
            }],
            None => match self.store.read(host).await {
                Ok(f) => routes(host, &f, master_listening(&self.master(host))),
                Err(e) => {
                    return LinkTestOutcome {
                        ok: false,
                        code: Some(AttemptCode::Config.as_str().into()),
                        detail: Some(format!("the link file cannot be read: {e}")),
                        ms: ms(began),
                    }
                }
            },
        };
        let mut failure: Option<(AttemptCode, String)> = None;
        for r in &routes {
            match self.dial(host, r, "test", None).await {
                Ok(c) => {
                    c.close();
                    return LinkTestOutcome {
                        ok: true,
                        code: None,
                        detail: None,
                        ms: ms(began),
                    };
                }
                Err(e) => {
                    failure.get_or_insert((AttemptCode::of(&e), e.to_string()));
                }
            }
        }
        let (code, detail) = failure.unwrap_or((
            AttemptCode::NoCandidates,
            format!("no route to {host} is known"),
        ));
        LinkTestOutcome {
            ok: false,
            code: Some(code.as_str().into()),
            detail: Some(detail),
            ms: ms(began),
        }
    }
}

fn ms(began: Instant) -> u64 {
    u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// A peer link runs ssh in batch mode: nothing can prompt, so a connection lost after sign-in
/// is a dropped connection to retry, not a person's next click (as it is for an interactive
/// host, where a retry would ask again).
fn batch_mode(e: ConnectError) -> ConnectError {
    match e {
        ConnectError::Command {
            kind: CommandFailureKind::ConnectionLost,
            stderr,
            ..
        } => ConnectError::Io(stderr),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasit_control::NoService;
    use wasl_proto::LinkTarget;

    fn cand(addr: &str) -> LinkCandidate {
        LinkCandidate {
            target: LinkTarget {
                address: addr.into(),
                ..LinkTarget::default()
            },
            program: "wasl".into(),
        }
    }

    fn dialer() -> Dialer {
        Dialer {
            local: "a".into(),
            store: LinkStore::new("/links".into()),
            master_dir: "/run/ssh".into(),
            hello: Hello::new("t", "a", "peer"),
            service: Arc::new(NoService),
            route_timeout: Duration::from_secs(1),
        }
    }

    #[test]
    fn custom_wins_else_last_good_first_without_repeats() {
        let (x, y) = (cand("x"), cand("y"));
        let mut f = LinkFile {
            candidates: vec![x.clone(), y.clone()],
            custom: None,
            last_good: Some(y.clone()),
        };
        let r = routes("b", &f, false);
        assert_eq!(r.len(), 2);
        assert_eq!(
            r[0],
            Route::Candidate {
                candidate: y,
                last_good: true
            }
        );
        assert_eq!(
            r[1],
            Route::Candidate {
                candidate: x,
                last_good: false
            }
        );
        f.custom = Some(vec!["ssh".into(), "h".into()]);
        assert_eq!(
            routes("b", &f, false),
            vec![Route::Custom(vec!["ssh".into(), "h".into()])]
        );
        assert!(routes("b", &LinkFile::default(), false).is_empty());
    }

    #[test]
    fn a_listening_master_is_ridden_first_with_the_best_known_target() {
        let (x, y) = (cand("x"), cand("y"));
        let f = LinkFile {
            candidates: vec![x.clone(), y.clone()],
            custom: Some(vec!["my-ssh".into()]),
            last_good: Some(y.clone()),
        };
        let r = routes("b", &f, true);
        assert_eq!(r[0], Route::Ride { candidate: y });
        assert_eq!(r[1], Route::Custom(vec!["my-ssh".into()]));
        assert_eq!(r.len(), 2);
        let only_first = LinkFile {
            candidates: vec![x.clone()],
            ..LinkFile::default()
        };
        assert_eq!(
            routes("b", &only_first, true)[0],
            Route::Ride { candidate: x }
        );
        let bare = routes("b", &LinkFile::default(), true);
        assert_eq!(bare.len(), 1);
        let d = dialer();
        let s = d.argv("b", &bare[0]).join(" ");
        assert!(s.contains("-o ControlMaster=no"), "{s}");
        assert!(
            s.contains(&format!("-o ControlPath={}", d.master("b").display())),
            "{s}"
        );
        assert!(
            s.ends_with("-- wasl-b wasl bridge --peer --from a --to b"),
            "{s}"
        );
    }

    #[test]
    fn the_master_path_is_short_and_fixed_per_host() {
        let p = master_path(Path::new("/run/ssh"), "b");
        let name = p.file_name().unwrap().to_str().unwrap();
        assert_eq!(name.len(), 2 + 16);
        assert!(name.starts_with("l-"));
        assert_eq!(p, master_path(Path::new("/run/ssh"), "b"));
        assert_ne!(p, master_path(Path::new("/run/ssh"), "c"));
        // sha256("b") = 3e23e816 0039594a …
        assert_eq!(name, "l-3e23e8160039594a");
    }

    #[test]
    fn a_candidate_runs_the_peer_bridge_with_pinned_keys() {
        let d = dialer();
        let argv = d.argv(
            "b",
            &Route::Candidate {
                candidate: cand("h"),
                last_good: false,
            },
        );
        let s = argv.join(" ");
        assert!(s.starts_with("ssh -T "), "{s}");
        assert!(s.contains("-o HostKeyAlias=wasl-b"), "{s}");
        assert!(
            s.contains("-o UserKnownHostsFile=/links/b/known_hosts"),
            "{s}"
        );
        assert!(s.contains("-i /links/b/id_ed25519"), "{s}");
        assert!(
            s.ends_with("-- h wasl bridge --peer --from a --to b"),
            "{s}"
        );
        let custom = d.argv("b", &Route::Custom(vec!["my-ssh".into(), "h".into()]));
        assert_eq!(
            custom,
            ["my-ssh", "h", "wasl", "bridge", "--peer", "--from", "a", "--to", "b"]
        );
    }

    /// A fresh link directory for one test (removed by the test at its end).
    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("wasl-unpaired-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn dialer_in(dir: &Path) -> Dialer {
        Dialer {
            store: LinkStore::new(dir.to_path_buf()),
            ..dialer()
        }
    }

    #[test]
    fn a_default_pair_file_that_is_missing_means_not_paired() {
        let dir = scratch("predicate");
        let d = dialer_in(&dir);
        let plain = Route::Candidate {
            candidate: cand("h"),
            last_good: false,
        };
        let detail = d.unpaired("b", &plain).expect("no pair files: not paired");
        assert_eq!(
            detail,
            "not paired with b (no pair key/pin); pair again or set a connection"
        );
        // Only one default file present is still missing the other.
        std::fs::create_dir_all(dir.join("b")).unwrap();
        std::fs::write(dir.join("b").join("id_ed25519"), "k").unwrap();
        assert!(d.unpaired("b", &plain).is_some(), "no known_hosts");
        std::fs::write(dir.join("b").join("known_hosts"), "p").unwrap();
        assert_eq!(d.unpaired("b", &plain), None, "both present: dialed");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn explicit_files_custom_and_ride_routes_are_not_judged() {
        let dir = scratch("explicit");
        let d = dialer_in(&dir);
        let mut explicit = cand("h");
        explicit.target.identity_file = Some("/keys/k".into());
        explicit.target.known_hosts_file = Some("/keys/kh".into());
        let explicit = Route::Candidate {
            candidate: explicit,
            last_good: false,
        };
        assert_eq!(d.unpaired("b", &explicit), None);
        let custom = Route::Custom(vec!["my-ssh".into()]);
        assert_eq!(d.unpaired("b", &custom), None);
        let ride = Route::Ride {
            candidate: cand("h"),
        };
        assert_eq!(d.unpaired("b", &ride), None);
    }

    #[tokio::test]
    async fn a_route_without_its_pair_files_is_skipped_as_auth_and_the_link_says_so() {
        let dir = scratch("skipped");
        let d = dialer_in(&dir);
        let route = Route::Candidate {
            candidate: cand("h"),
            last_good: false,
        };
        // The route is not dialed: it fails at once, as an authentication need.
        let e = match d.dial("b", &route, "candidate", None).await {
            Err(e) => e,
            Ok(_) => panic!("a route without pair files must not connect"),
        };
        assert_eq!(AttemptCode::of(&e), AttemptCode::Auth);
        // Every route skipped: the link parks as needing a connection (auth).
        d.store
            .update("b", move |f| f.candidates = vec![cand("h")])
            .await
            .unwrap();
        let last = Mutex::new(None);
        let attempt = Attempt::new(1);
        let r = d.connect("b", &attempt, &last).await;
        assert!(r.is_err(), "no route may connect");
        assert_eq!(*last.lock().unwrap(), Some(AttemptCode::Auth));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
