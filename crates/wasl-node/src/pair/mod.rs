//! Pairing (block 4): the keys a direct link to another host dials with, and the line that lets
//! another host's link in (see [`wasl_proto::pair`] for the flow and the methods).
//!
//! On the dialing host `A`, the pair key and the pinned host keys of the link to `B` live next
//! to its link file (`<links dir>/<B>/{id_ed25519, id_ed25519.pub, known_hosts}`), where a
//! candidate route takes them by default. On `B`, `A`'s key is one line of this login's
//! `authorized_keys`, marked `wasl-pair:A`, whose forced command runs only `B`'s peer bridge.

mod admin;
mod files;
mod lines;
mod service;

use std::path::PathBuf;
use std::sync::Arc;

use wasit_control::Service;

use crate::links::Links;

pub use admin::detect_admin_keys;
pub use files::{default_authorized_keys, default_host_key_files};

/// Settings of [`Pairing`].
#[derive(Debug, Clone)]
pub struct PairConfig {
    /// The links' directory (`<data>/links`): each host's pair key and pinned host keys go in
    /// `<dir>/<host>`.
    pub dir: PathBuf,
    /// The `authorized_keys` this node writes accepted keys to (see
    /// [`default_authorized_keys`]); `None` when there is none to use (no home directory and
    /// none configured): accepting then fails with `authorized_keys_io`.
    pub authorized_keys: Option<PathBuf>,
    /// This machine's ssh host public keys, as files; missing ones are skipped (see
    /// [`default_host_key_files`]).
    pub host_key_files: Vec<PathBuf>,
    /// The forced command of an accepted key, without its `--from <host>` (appended per key):
    /// this node's peer bridge in `--forced` mode with this node's layout. Each word must be a
    /// plain token (see `wasl.pair.accept`'s `pair_invalid`).
    pub forced_command: Vec<String>,
    /// The `ssh-keygen` program.
    pub ssh_keygen: String,
    /// The machine-wide file administrators' keys must go to on Windows, when this login is one
    /// (see [`detect_admin_keys`]); it replaces `authorized_keys`.
    pub admin_keys: Option<PathBuf>,
}

impl PairConfig {
    /// The settings for the links directory `dir` and the forced command `forced_command`,
    /// with this machine's defaults for the rest.
    pub fn new(dir: impl Into<PathBuf>, forced_command: Vec<String>) -> Self {
        PairConfig {
            dir: dir.into(),
            authorized_keys: default_authorized_keys(),
            host_key_files: default_host_key_files(),
            forced_command,
            ssh_keygen: "ssh-keygen".into(),
            admin_keys: None,
        }
    }

    /// The file accepted keys go to: the administrators' file when it applies, else
    /// `authorized_keys`.
    fn accepted_keys(&self) -> Option<&PathBuf> {
        self.admin_keys.as_ref().or(self.authorized_keys.as_ref())
    }
}

/// The pairing of one node. Cheap to clone.
#[derive(Clone)]
pub struct Pairing {
    inner: Arc<service::PairService>,
}

impl Pairing {
    /// The pairing of the node whose links are `links` (its test dials and redials go through
    /// them).
    pub fn new(cfg: PairConfig, links: Links) -> Pairing {
        Pairing {
            inner: Arc::new(service::PairService::new(cfg, links)),
        }
    }

    /// The `wasl.pair.*` methods (for this node's own clients only: never mount it where a
    /// peer connects).
    pub fn service(&self) -> Arc<dyn Service> {
        self.inner.clone()
    }
}
