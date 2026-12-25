//! Where a node keeps what it knows about its link to each host: `<dir>/<host>/link.json`
//! (directories `0700`, the file `0600`, replaced atomically), next to the default key and
//! known_hosts of that link.

use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;

use wasl_proto::LinkFile;

/// The longest host id a link file is kept for (it names a directory).
const HOST_MAX: usize = 128;

/// Why `host` cannot name a link (it becomes a directory name, so only a plain id is taken).
pub(crate) fn check_host(host: &str) -> Result<(), String> {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '@' | '+');
    if host.is_empty() || host.len() > HOST_MAX || host.starts_with('.') || !host.chars().all(plain)
    {
        return Err(format!(
            "a link's host id has 1 to {HOST_MAX} of [A-Za-z0-9._@+-] and does not start with '.': {host:?}"
        ));
    }
    Ok(())
}

/// The link files under one directory. Updates are serialised so a read-modify-write (a new
/// candidate list, the route that worked) never loses another.
#[derive(Clone)]
pub(crate) struct LinkStore {
    dir: PathBuf,
    writes: Arc<tokio::sync::Mutex<()>>,
}

impl LinkStore {
    pub fn new(dir: PathBuf) -> Self {
        LinkStore {
            dir,
            writes: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// `<dir>/<host>` (the host must have passed [`check_host`]).
    pub fn host_dir(&self, host: &str) -> PathBuf {
        self.dir.join(host)
    }

    /// The link file of `host`; a missing one is the default (no routes).
    pub async fn read(&self, host: &str) -> io::Result<LinkFile> {
        let path = self.host_dir(host).join("link.json");
        blocking(move || match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(LinkFile::default()),
            Err(e) => Err(e),
        })
        .await
    }

    /// Applies `change` to the link file of `host` and stores the result.
    pub async fn update(
        &self,
        host: &str,
        change: impl FnOnce(&mut LinkFile) + Send + 'static,
    ) -> io::Result<LinkFile> {
        let _one_writer = self.writes.lock().await;
        let mut file = self.read(host).await?;
        change(&mut file);
        let (root, dir) = (self.dir.clone(), self.host_dir(host));
        let body = serde_json::to_vec_pretty(&file).map_err(io::Error::other)?;
        blocking(move || {
            wasit_runtime::machine::ensure_private_dir(&root)?;
            wasit_runtime::machine::ensure_private_dir(&dir)?;
            write_private(&dir, "link.json", &body)
        })
        .await?;
        Ok(file)
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)))
}

/// Writes `<dir>/<name>` as a `0600` file: a temporary file, synced, renamed into place.
fn write_private(dir: &std::path::Path, name: &str, body: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!(
        ".{name}.{}.{:08x}.tmp",
        std::process::id(),
        fastrand::u32(..)
    ));
    let written = (|| {
        let mut o = std::fs::OpenOptions::new();
        o.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            o.mode(0o600);
        }
        let mut f = o.open(&tmp)?;
        f.write_all(body)?;
        f.sync_all()?;
        std::fs::rename(&tmp, dir.join(name))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasl_proto::{LinkCandidate, LinkTarget};

    #[test]
    fn only_plain_ids_name_a_link() {
        for ok in ["b", "host-1.lab", "a_b@c+d"] {
            assert!(check_host(ok).is_ok(), "{ok}");
        }
        for bad in ["", ".", "..", "../x", "a/b", "a b", ".hidden", "c:d"] {
            assert!(check_host(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn a_missing_file_is_empty_and_an_update_is_private_and_kept() {
        let dir = std::env::temp_dir().join(format!("wasl-links-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = LinkStore::new(dir.clone());
        assert_eq!(store.read("b").await.unwrap(), LinkFile::default());
        let c = LinkCandidate {
            target: LinkTarget {
                address: "h".into(),
                ..LinkTarget::default()
            },
            program: "wasl".into(),
        };
        let c2 = c.clone();
        store
            .update("b", move |f| f.candidates = vec![c2])
            .await
            .unwrap();
        assert_eq!(store.read("b").await.unwrap().candidates, vec![c]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p: PathBuf| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(dir.join("b")), 0o700);
            assert_eq!(mode(dir.join("b").join("link.json")), 0o600);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
