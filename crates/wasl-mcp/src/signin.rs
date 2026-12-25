//! Interactive sign-in to hosts whose link needs the user (D12).
//!
//! The front-end follows the daemon's links ([`topics::LINKS`]). When the link to a host this
//! session has work for enters `needs_connection{auth}`, and the front-end runs inside tmux
//! (`$TMUX` when it started), it claims the episode's sign-in; the one front-end granted it
//! opens a tmux window running `<exe> connect <host>`. Every tool result that involves such a
//! host carries `"connect": "<exe> connect <host>"`, so the user can run it by hand.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use wasit_control::{CallError, RequestOpts, Supervised};
use wasl_proto::links::{methods as link_methods, topics as link_topics};
use wasl_proto::{
    ClaimSignIn, LinkStateView, LinkView, LinksEvent, NeedsConnectionCode, SignInClaim,
};

const CLAIM_DEADLINE: Duration = Duration::from_secs(10);

/// See the module docs. Cheap to clone.
#[derive(Clone)]
pub(crate) struct SignIn {
    inner: Arc<Inner>,
}

struct Inner {
    link: Supervised,
    /// How the user runs the sign-in: this program.
    exe: String,
    /// The daemon location flags `exe connect` needs to reach this server's daemon.
    daemon_flags: Vec<String>,
    /// Whether to open a tmux window (`$TMUX` was set at start).
    tmux: bool,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Hosts this session has had work for.
    work: BTreeSet<String>,
    /// Hosts whose link needs a sign-in now, with its episode.
    auth: BTreeMap<String, u64>,
    /// Episodes this front-end already claimed (or tried to).
    claimed: BTreeSet<(String, u64)>,
}

impl SignIn {
    /// Follow the daemon's links over `link` (in the background, for the process's life).
    pub(crate) fn start(
        link: Supervised,
        exe: String,
        daemon_flags: Vec<String>,
        tmux: bool,
    ) -> SignIn {
        let s = SignIn {
            inner: Arc::new(Inner {
                link,
                exe,
                daemon_flags,
                tmux,
                state: Mutex::new(State::default()),
            }),
        };
        let watcher = s.clone();
        tokio::spawn(async move { watcher.follow().await });
        s
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The command that signs in to `host`.
    pub(crate) fn command(&self, host: &str) -> String {
        self.connect_line(host, |w| w.to_string())
    }

    /// `<exe> connect <host> <daemon flags…>`, each word passed through `word`.
    fn connect_line(&self, host: &str, word: impl Fn(&str) -> String) -> String {
        let mut words = vec![word(&self.inner.exe), "connect".into(), word(host)];
        words.extend(self.inner.daemon_flags.iter().map(|f| word(f)));
        words.join(" ")
    }

    /// This session has work for `hosts`: offer their sign-ins, and add the `connect` hint
    /// to the tool result `v` for the first that needs one.
    pub(crate) fn involve<'a>(&self, v: &mut Value, hosts: impl IntoIterator<Item = &'a str>) {
        let mut hint = None;
        let mut offer = Vec::new();
        {
            let mut st = self.state();
            for h in hosts {
                if st.work.insert(h.to_string()) {
                    if let Some(ep) = st.auth.get(h) {
                        offer.push((h.to_string(), *ep));
                    }
                }
                if hint.is_none() && st.auth.contains_key(h) {
                    hint = Some(self.command(h));
                }
            }
        }
        for (h, ep) in offer {
            self.offer(h, ep);
        }
        if let (Some(c), Some(obj)) = (hint, v.as_object_mut()) {
            obj.insert("connect".into(), json!(c));
        }
    }

    /// Track `view`; offer its sign-in when it needs one for a host with work.
    fn update(&self, view: &LinkView) {
        let needs_auth = matches!(
            view.state,
            LinkStateView::NeedsConnection {
                code: NeedsConnectionCode::Auth
            }
        );
        let offer = {
            let mut st = self.state();
            if needs_auth {
                st.auth.insert(view.host.clone(), view.episode);
                st.work.contains(&view.host)
            } else {
                st.auth.remove(&view.host);
                false
            }
        };
        if offer {
            self.offer(view.host.clone(), view.episode);
        }
    }

    /// Claim `host`'s sign-in for `episode` (once per episode from here) and, when granted,
    /// open the tmux window.
    fn offer(&self, host: String, episode: u64) {
        if !self.inner.tmux || !self.state().claimed.insert((host.clone(), episode)) {
            return;
        }
        let s = self.clone();
        tokio::spawn(async move {
            let claim = ClaimSignIn {
                host: host.clone(),
                episode,
            };
            let granted = s
                .inner
                .link
                .request::<SignInClaim>(
                    link_methods::LINK_CLAIM_SIGN_IN,
                    &claim,
                    RequestOpts::new(CLAIM_DEADLINE),
                    CLAIM_DEADLINE,
                )
                .await
                .is_ok_and(|c| c.granted);
            if granted {
                s.open_window(&host).await;
            }
        });
    }

    async fn open_window(&self, host: &str) {
        let command = self.connect_line(host, quote);
        // The window shows whatever goes wrong; nothing to report back to the agent. Inheriting:
        // the window opens in the user's tmux (`$TMUX` and the rest of their environment).
        let _ = wasit_process::command_inheriting("tmux")
            .args([
                "new-window",
                "-n",
                &format!("wasl-connect-{host}"),
                &command,
            ])
            .status()
            .await;
    }

    /// Follow [`link_topics::LINKS`], subscribing again after every reconnect; ends when the
    /// link to the daemon is stopped, or when the daemon does not serve the topic.
    async fn follow(self) {
        let mut states = self.inner.link.state();
        loop {
            if states.wait_for(|s| s.is_connected()).await.is_err() {
                return;
            }
            let sub = match self.inner.link.current() {
                Some(client) => client.subscribe(link_topics::LINKS, None).await,
                None => Err(CallError::NotConnected),
            };
            let mut sub = match sub {
                Ok(sub) => sub,
                // Refused (an older daemon): no sign-in offers from here.
                Err(CallError::Rpc(_)) => return,
                // Lost meanwhile: wait for the link to change.
                Err(_) => {
                    if states.changed().await.is_err() {
                        return;
                    }
                    continue;
                }
            };
            while let Some((_, v)) = sub.next().await {
                match serde_json::from_value::<LinksEvent>(v) {
                    Ok(LinksEvent::Snapshot { links }) => {
                        self.state().auth.clear();
                        for l in &links {
                            self.update(l);
                        }
                    }
                    Ok(LinksEvent::Changed { link }) => self.update(&link),
                    Ok(LinksEvent::Removed { host }) => {
                        self.state().auth.remove(&host);
                    }
                    Err(_) => {}
                }
            }
            // The subscription ended with its connection: wait for the next one.
            if states.changed().await.is_err() {
                return;
            }
        }
    }
}

/// `s` as one word for `sh`.
fn quote(s: &str) -> String {
    if !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || "/._-+:@".contains(c))
    {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::quote;

    #[test]
    fn words_are_quoted_for_the_shell() {
        assert_eq!(quote("/usr/bin/wasl"), "/usr/bin/wasl");
        assert_eq!(quote("/a b/wasl"), "'/a b/wasl'");
        assert_eq!(quote("it's"), r"'it'\''s'");
    }
}
