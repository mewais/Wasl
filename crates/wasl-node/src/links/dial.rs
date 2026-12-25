//! Dialing a host: which routes a link tries and in what order, the command of each, and one
//! connect over a route (bounded, with the far host checked).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wasit_control::ssh::{ssh_argv, SshMode, SshProfile, SshTarget};
use wasit_control::{
    codes, Attempt, ClientOptions, CommandFailureKind, CommandSpec, CommandTransport, ConnConfig,
    ConnectError, ControlClient, Hello, RpcError, Service,
};
use wasit_diag::{Code, Ident, Ms};
use wasl_proto::diag::{emit, foreign, WaslEvent};
use wasl_proto::{LinkCandidate, LinkFile, LinkRoute, LinkTestOutcome};

use super::file::LinkStore;
use super::view::AttemptCode;

/// One route to a host, as the link tries it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Route {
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
            Route::Custom(_) => "custom",
            Route::Candidate {
                last_good: true, ..
            } => "last_good",
            Route::Candidate { .. } => "candidate",
        }
    }
}

/// The routes of `file` in the order a link tries them: the custom command alone when there is
/// one, else the last good candidate, then every other candidate in order.
pub(crate) fn routes(file: &LinkFile) -> Vec<Route> {
    if let Some(c) = &file.custom {
        return vec![Route::Custom(c.clone())];
    }
    let mut v: Vec<Route> = Vec::new();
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
    pub hello: Hello,
    /// What the far node may call back over a link this node dialed.
    pub service: Arc<dyn Service>,
    /// Bound on one route (spawn, ssh, the far daemon's start and the handshake).
    pub route_timeout: Duration,
}

impl Dialer {
    /// The command of `route` to `host`: ssh (or the custom command), then the far bridge.
    pub fn argv(&self, host: &str, route: &Route) -> Vec<String> {
        let (mut argv, program) = match route {
            Route::Custom(c) => (c.clone(), "wasl".to_string()),
            Route::Candidate { candidate, .. } => {
                let t = &candidate.target;
                let dir = self.store.host_dir(host);
                let target =
                    SshTarget {
                        address: t.address.clone(),
                        user: t.user.clone(),
                        port: t.port,
                        jump: t.jump.clone(),
                        identity_file: Some(t.identity_file.clone().unwrap_or_else(|| {
                            dir.join("id_ed25519").to_string_lossy().into_owned()
                        })),
                        known_hosts_file: Some(t.known_hosts_file.clone().unwrap_or_else(|| {
                            dir.join("known_hosts").to_string_lossy().into_owned()
                        })),
                        options: t.options.clone(),
                    };
                let profile = SshProfile::PeerLink {
                    host_key_alias: format!("wasl-{host}"),
                };
                (
                    ssh_argv(&target, SshMode::Isolated, &profile),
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

    /// One connect to `host` over `route`, recorded as an attempt with label `what`. Ends
    /// within the route bound; a far node that is not `host` is closed and refused as
    /// `wrong_host`.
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
        let mut spec = CommandSpec::new(self.argv(host, route));
        if let Some(a) = attempt {
            spec = spec.traced(Ident::new(&format!("links:{host}")), a);
        }
        let mut opts = ClientOptions::new(self.hello.clone())
            .service(self.service.clone())
            .config(ConnConfig {
                // A peer node is no client installation: what it stamps on frames is not
                // trusted.
                trust_frame_client: false,
                ..ConnConfig::default()
            });
        opts.await_ready = true;
        let r =
            match tokio::time::timeout(self.route_timeout, CommandTransport::connect(&spec, opts))
                .await
            {
                Ok(r) => r,
                Err(_) => Err(ConnectError::Timeout),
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
        let routes = routes(&file);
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
                Ok(f) => routes(&f),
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
        let r = routes(&f);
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
            routes(&f),
            vec![Route::Custom(vec!["ssh".into(), "h".into()])]
        );
        assert!(routes(&LinkFile::default()).is_empty());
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
}
