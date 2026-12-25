//! The `wasl.pair.*` methods (see [`wasl_proto::pair`]).

use std::io;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use wasit_control::{CallContext, RpcError, Service};
use wasit_diag::{Code, Ident};
use wasl_proto::diag::{emit, foreign, WaslEvent};
use wasl_proto::pair::{codes, methods, pair_comment};
use wasl_proto::{
    LinkRoute, LinkTestOutcome, PairAcceptParams, PairAcceptResult, PairCreateParams,
    PairCreateResult, PairPinParams, PairPinResult, PairRemoveParams, PairRemoveResult, PairStatus,
    PairStatusParams, PairStatusResult,
};

use super::files;
use super::lines::{self, PublicKey};
use super::PairConfig;
use crate::links::{check_host, Links};

const KEY: &str = "id_ed25519";
const KEY_PUB: &str = "id_ed25519.pub";
const KNOWN_HOSTS: &str = "known_hosts";

pub(super) struct PairService {
    cfg: PairConfig,
    links: Links,
    /// One pairing change at a time on this node: a create and a remove of the same host, or
    /// two accepts, never interleave their file steps.
    changes: tokio::sync::Mutex<()>,
}

fn params<T: DeserializeOwned>(p: Value) -> Result<T, RpcError> {
    serde_json::from_value(p).map_err(|e| RpcError::invalid_params(e.to_string()))
}

fn ok<T: Serialize>(v: T) -> Result<Value, RpcError> {
    serde_json::to_value(v).map_err(|e| RpcError::internal(e.to_string()))
}

fn invalid(message: impl Into<String>) -> RpcError {
    RpcError::new(codes::PAIR_INVALID, message)
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)))
}

fn path_text(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}

impl PairService {
    pub fn new(cfg: PairConfig, links: Links) -> Self {
        PairService {
            cfg,
            links,
            changes: tokio::sync::Mutex::new(()),
        }
    }

    /// `host` may name another host of a pairing: a plain id, not this node's own.
    fn host(&self, host: &str) -> Result<(), RpcError> {
        check_host(host).map_err(RpcError::invalid_params)?;
        if host == self.links.local() {
            return Err(RpcError::invalid_params(format!(
                "{host} is this node: it does not pair with itself"
            )));
        }
        Ok(())
    }

    fn host_dir(&self, host: &str) -> PathBuf {
        self.cfg.dir.join(host)
    }

    /// The error of an `authorized_keys` read or write of `path`. Access refused to the
    /// administrators' file needs an elevated process (see `admin.rs`).
    fn authorized_error(&self, path: &Path, e: &io::Error) -> RpcError {
        let admin = self.cfg.admin_keys.as_deref() == Some(path);
        if admin && e.kind() == io::ErrorKind::PermissionDenied {
            return RpcError::new(
                codes::NEEDS_ELEVATION,
                format!(
                    "this login is an administrator, so sshd reads its keys from {}, which only an elevated process may write: run once as Administrator, or have the other host dial this one, or set a custom connection",
                    path.display()
                ),
            );
        }
        RpcError::new(
            codes::AUTHORIZED_KEYS_IO,
            format!("{}: {e}", path.display()),
        )
    }

    fn accepted_keys(&self) -> Result<PathBuf, RpcError> {
        self.cfg.accepted_keys().cloned().ok_or_else(|| {
            RpcError::new(
                codes::AUTHORIZED_KEYS_IO,
                "no authorized_keys file is known (no home directory): give the daemon --authorized-keys",
            )
        })
    }

    async fn create(&self, p: PairCreateParams) -> Result<PairCreateResult, RpcError> {
        self.host(&p.host)?;
        let _one = self.changes.lock().await;
        let dir = self.host_dir(&p.host);
        let (root, d) = (self.cfg.dir.clone(), dir.clone());
        blocking(move || {
            wasit_runtime::machine::ensure_private_dir(&root)?;
            wasit_runtime::machine::ensure_private_dir(&d)
        })
        .await
        .map_err(|e| RpcError::new(wasl_proto::codes::IO, format!("{}: {e}", dir.display())))?;
        let exists = dir.join(KEY).is_file() && dir.join(KEY_PUB).is_file();
        let step = match (exists, p.rotate) {
            (true, false) => "kept",
            (true, true) => "rotated",
            (false, _) => "created",
        };
        if step != "kept" {
            files::keygen(
                &self.cfg.ssh_keygen,
                &dir,
                &pair_comment(self.links.local()),
            )
            .await
            .map_err(|e| RpcError::new(codes::KEYGEN, e))?;
        }
        let text = std::fs::read_to_string(dir.join(KEY_PUB)).map_err(|e| {
            RpcError::new(
                codes::KEYGEN,
                format!("{}: {e}", dir.join(KEY_PUB).display()),
            )
        })?;
        let key = PublicKey::parse(text.trim()).map_err(|e| RpcError::new(codes::KEYGEN, e))?;
        emit(WaslEvent::PairStep {
            host: Ident::new(&p.host),
            step: Code::st(step),
        });
        Ok(PairCreateResult {
            public_key: format!("{} {}", key.text(), pair_comment(self.links.local())),
        })
    }

    async fn accept(&self, p: PairAcceptParams) -> Result<PairAcceptResult, RpcError> {
        self.host(&p.from)?;
        let key = PublicKey::parse(&p.public_key).map_err(invalid)?;
        let line =
            lines::authorized_line(&self.cfg.forced_command, &p.from, &key).map_err(invalid)?;
        // Read before anything is written: without a host key the other side cannot pin, and
        // the pairing would be half made.
        let host_keys = files::read_host_keys(&self.cfg.host_key_files);
        if host_keys.is_empty() {
            return Err(RpcError::new(
                codes::HOST_KEYS_MISSING,
                format!(
                    "none of this machine's ssh host keys could be read ({})",
                    self.cfg
                        .host_key_files
                        .iter()
                        .map(|f| f.display().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            ));
        }
        let target = self.accepted_keys()?;
        let _one = self.changes.lock().await;
        let (path, from) = (target.clone(), p.from.clone());
        let removed = blocking(move || files::edit_authorized(&path, &from, Some(&line)))
            .await
            .map_err(|e| self.authorized_error(&target, &e))?;
        emit(WaslEvent::PairStep {
            host: Ident::new(&p.from),
            step: Code::st(if removed > 0 { "replaced" } else { "accepted" }),
        });
        Ok(PairAcceptResult {
            host_id: self.links.local().to_string(),
            host_keys,
            authorized_keys: path_text(&target),
            replaced: removed > 0,
            warning: files::openssh_warning().await,
        })
    }

    async fn pin(&self, p: PairPinParams) -> Result<PairPinResult, RpcError> {
        self.host(&p.host)?;
        let text = lines::known_hosts(&p.host, &p.host_keys).map_err(invalid)?;
        {
            let _one = self.changes.lock().await;
            let (root, dir) = (self.cfg.dir.clone(), self.host_dir(&p.host));
            let file = dir.join(KNOWN_HOSTS);
            blocking(move || {
                wasit_runtime::machine::ensure_private_dir(&root)?;
                wasit_runtime::machine::ensure_private_dir(&dir)?;
                files::write_replacing(&dir, &file, text.as_bytes())
            })
            .await
            .map_err(|e| RpcError::new(wasl_proto::codes::IO, e.to_string()))?;
        }
        emit(WaslEvent::PairStep {
            host: Ident::new(&p.host),
            step: Code::st("pinned"),
        });
        let test = match p.test.unwrap_or(true) {
            true => Some(self.check_dial(&p.host).await),
            false => None,
        };
        // A failed check is reported, not undone: the keys are right or wrong independently of
        // whether the far sshd takes the key yet.
        let link = self.links.kick(&p.host).await;
        Ok(PairPinResult { link, test })
    }

    /// The pin's test dial: only this node holds the pair key, so only it can tell whether the
    /// far side's sshd takes it. Over the route the link would use first (its last good
    /// candidate, else its first), or its own routes when it has no candidate.
    async fn check_dial(&self, host: &str) -> LinkTestOutcome {
        let route = match self.links.store().read(host).await {
            Ok(f) => f
                .last_good
                .or_else(|| f.candidates.into_iter().next())
                .map(LinkRoute::Candidate),
            Err(_) => None,
        };
        let mut outcome = self.links.test(host, route).await;
        if outcome.code.as_deref() == Some("auth") {
            let ssh = outcome.detail.take().unwrap_or_default();
            outcome.detail = Some(format!(
                "{host}'s sshd did not accept the pair key: it may not read the authorized_keys file wasl.pair.accept wrote (AuthorizedKeysFile), may be older than OpenSSH 7.2 (`restrict`), or may use administrators_authorized_keys. ssh said: {ssh}"
            ));
        }
        outcome
    }

    async fn remove(&self, p: PairRemoveParams) -> Result<PairRemoveResult, RpcError> {
        self.host(&p.host)?;
        let _one = self.changes.lock().await;
        let dir = self.host_dir(&p.host);
        for name in [KEY, KEY_PUB, KNOWN_HOSTS] {
            let path = dir.join(name);
            files::remove_if_present(&path).map_err(|e| {
                RpcError::new(wasl_proto::codes::IO, format!("{}: {e}", path.display()))
            })?;
        }
        let authorized_lines = match self.cfg.accepted_keys().cloned() {
            Some(target) => {
                let (path, host) = (target.clone(), p.host.clone());
                blocking(move || files::edit_authorized(&path, &host, None))
                    .await
                    .map_err(|e| self.authorized_error(&target, &e))?
            }
            None => 0,
        };
        emit(WaslEvent::PairStep {
            host: Ident::new(&p.host),
            step: Code::st("removed"),
        });
        Ok(PairRemoveResult {
            key: path_text(&dir.join(KEY)),
            known_hosts: path_text(&dir.join(KNOWN_HOSTS)),
            authorized_lines,
        })
    }

    async fn status(&self, p: PairStatusParams) -> Result<PairStatusResult, RpcError> {
        let authorized = match self.cfg.accepted_keys() {
            Some(path) => {
                files::read_authorized(path).map_err(|e| self.authorized_error(path, &e))?
            }
            None => String::new(),
        };
        let paired = lines::paired_hosts(&authorized);
        let hosts: Vec<String> = match p.host {
            Some(h) => {
                self.host(&h)?;
                vec![h]
            }
            None => {
                let mut hosts = paired.clone();
                let entries = std::fs::read_dir(&self.cfg.dir)
                    .into_iter()
                    .flatten()
                    .flatten();
                for e in entries {
                    let Some(name) = e.file_name().to_str().map(str::to_owned) else {
                        continue;
                    };
                    let has = |f: &str| e.path().join(f).is_file();
                    if check_host(&name).is_ok()
                        && (has(KEY) || has(KNOWN_HOSTS))
                        && !hosts.contains(&name)
                    {
                        hosts.push(name);
                    }
                }
                hosts.sort();
                hosts
            }
        };
        let pairs = hosts
            .into_iter()
            .map(|host| {
                let dir = self.host_dir(&host);
                PairStatus {
                    key: path_text(&dir.join(KEY)),
                    pinned: dir.join(KNOWN_HOSTS).is_file(),
                    authorized: paired.contains(&host),
                    host,
                }
            })
            .collect();
        Ok(PairStatusResult { pairs })
    }

    async fn dispatch(&self, method: &str, p: Value) -> Result<Value, RpcError> {
        match method {
            methods::PAIR_CREATE => ok(self.create(params(p)?).await?),
            methods::PAIR_ACCEPT => ok(self.accept(params(p)?).await?),
            methods::PAIR_PIN => ok(self.pin(params(p)?).await?),
            methods::PAIR_REMOVE => ok(self.remove(params(p)?).await?),
            methods::PAIR_STATUS => ok(self.status(params(p)?).await?),
            other => Err(RpcError::method_not_found(other)),
        }
    }
}

/// The host a call's params name, for its failure record.
fn named_host(p: &Value) -> &str {
    p.get("host")
        .or_else(|| p.get("from"))
        .and_then(Value::as_str)
        .unwrap_or("")
}

#[async_trait]
impl Service for PairService {
    async fn call(&self, _ctx: CallContext, method: &str, p: Value) -> Result<Value, RpcError> {
        let host = named_host(&p).to_string();
        let r = self.dispatch(method, p).await;
        if let Err(e) = &r {
            emit(WaslEvent::PairFailed {
                host: Ident::new(&host),
                step: Code::new(method.rsplit('.').next().unwrap_or(method)),
                code: Code::new(&e.code),
                // What the OS, ssh-keygen or the caller's input said: not kept as text.
                error: foreign(&e.code, &e.message),
            });
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_names_the_host_of_its_params() {
        assert_eq!(named_host(&serde_json::json!({"host":"b"})), "b");
        assert_eq!(named_host(&serde_json::json!({"from":"a"})), "a");
        assert_eq!(named_host(&serde_json::json!({})), "");
    }
}
