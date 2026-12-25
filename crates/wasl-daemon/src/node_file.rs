//! This node's identity on disk: `<layout.data>/node.json` holds the host id the node chose on
//! its first start, so the id survives restarts, replacements and changed flags.
//!
//! The file is shared with the session runtime, which records the machine there for its
//! siblings on a shared home (`key`, `hostname`, `boot_id`, `last_seen_ms`) and keeps fields it
//! does not know (our `host_id`) when it rewrites the file at its start. The daemon writes the
//! whole record once, before it binds ([`write_node_file`]).

use std::io::{self, Write};

use serde::{Deserialize, Serialize};

use crate::layout::{self, Layout};

/// The node file's name in [`Layout::data`].
pub const NODE_FILE: &str = "node.json";

/// Longest host id accepted (bytes).
pub const HOST_ID_MAX: usize = 128;

/// Where this node's host id came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostIdSource {
    /// `node.json` of an earlier start.
    Stored,
    /// `--adopt-host-id`: the id of the daemon this one replaced.
    Adopted,
    /// `--host-id`.
    Flag,
    /// This machine's host name.
    Hostname,
}

/// This node's host id and how it was chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostIdentity {
    pub host_id: String,
    pub source: HostIdSource,
    /// A `--host-id` that differs from the stored id (which wins); the daemon records it.
    pub ignored_flag: Option<String>,
}

/// What `node.json` holds. Unknown fields are not kept; the runtime's are written back.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct NodeRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_id: Option<String>,
    #[serde(default)]
    hostname: String,
    #[serde(default)]
    key: String,
    #[serde(default)]
    boot_id: Option<String>,
    #[serde(default)]
    last_seen_ms: u64,
}

/// Why a host id is not acceptable.
pub fn check_host_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > HOST_ID_MAX {
        return Err(format!(
            "a host id has 1 to {HOST_ID_MAX} bytes, got {}",
            id.len()
        ));
    }
    if id.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!(
            "a host id has no whitespace or control characters: {id:?}"
        ));
    }
    Ok(())
}

fn read_record(layout: &Layout) -> io::Result<Option<NodeRecord>> {
    match std::fs::read(layout.data.join(NODE_FILE)) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The host id stored in `layout`'s `node.json`, if there is a valid one.
pub fn stored_host_id(layout: &Layout) -> Option<String> {
    read_record(layout)
        .ok()
        .flatten()
        .and_then(|r| r.host_id)
        .filter(|id| check_host_id(id).is_ok())
}

/// This node's host id: the stored one wins (a differing `flag` is reported in
/// [`HostIdentity::ignored_flag`]); on a first start `adopt`, then `flag`, then
/// [`layout::node_hostname`]. Reads only; [`write_node_file`] stores the result.
///
/// A given `adopt` or `flag` that is not a valid host id is an error, as is a `node.json` that
/// cannot be read. A host name that is not a valid id cannot be the default either.
pub fn resolve_host_id(
    layout: &Layout,
    adopt: Option<String>,
    flag: Option<String>,
) -> Result<HostIdentity, String> {
    for (name, v) in [("--adopt-host-id", &adopt), ("--host-id", &flag)] {
        if let Some(v) = v {
            check_host_id(v).map_err(|e| format!("{name}: {e}"))?;
        }
    }
    let stored = read_record(layout)
        .map_err(|e| format!("cannot read {}: {e}", layout.data.join(NODE_FILE).display()))?
        .and_then(|r| r.host_id)
        .filter(|id| check_host_id(id).is_ok());
    if let Some(host_id) = stored {
        let ignored_flag = flag.filter(|f| *f != host_id);
        return Ok(HostIdentity {
            host_id,
            source: HostIdSource::Stored,
            ignored_flag,
        });
    }
    let (host_id, source) = match (adopt, flag) {
        (Some(a), _) => (a, HostIdSource::Adopted),
        (None, Some(f)) => (f, HostIdSource::Flag),
        (None, None) => {
            let h = layout::node_hostname();
            check_host_id(&h).map_err(|e| format!("this machine's host name: {e}"))?;
            (h, HostIdSource::Hostname)
        }
    };
    Ok(HostIdentity {
        host_id,
        source,
        ignored_flag: None,
    })
}

/// Writes `node.json` for `host_id` (temporary file, synced, renamed into place).
pub fn write_node_file(layout: &Layout, host_id: &str) -> io::Result<()> {
    let rec = NodeRecord {
        host_id: Some(host_id.to_string()),
        hostname: layout::node_hostname(),
        key: layout.machine.clone(),
        boot_id: wasit_runtime::machine::boot_id(),
        last_seen_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64),
    };
    let body = serde_json::to_vec(&rec).map_err(io::Error::other)?;
    std::fs::create_dir_all(&layout.data)?;
    let tmp = layout.data.join(format!(
        ".{NODE_FILE}.{}.{:08x}.tmp",
        std::process::id(),
        fastrand::u32(..)
    ));
    let written = (|| {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        f.write_all(&body)?;
        f.sync_all()?;
        std::fs::rename(&tmp, layout.data.join(NODE_FILE))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// The host names of the other machines of `layout`'s shared root whose node serves
/// `host_id` (from each `<root>/machines/<key>/node.json` but this machine's own), for a peer
/// bridge that landed on a cluster node and must hop on to the host's own. Unreadable records
/// are skipped: they cannot name the host.
pub(crate) fn hosts_serving(layout: &Layout, host_id: &str) -> Vec<String> {
    let machines = layout.root.join("machines");
    let entries = std::fs::read_dir(&machines).into_iter().flatten().flatten();
    entries
        .filter(|e| e.file_name().to_str() != Some(layout.machine.as_str()))
        .filter_map(|e| std::fs::read(e.path().join(NODE_FILE)).ok())
        .filter_map(|bytes| serde_json::from_slice::<NodeRecord>(&bytes).ok())
        .filter(|r| r.host_id.as_deref() == Some(host_id) && !r.hostname.is_empty())
        .map(|r| r.hostname)
        .collect()
}

/// The host id a helper (`bridge`, `stop`) announces: the stored one, else the host name.
pub(crate) fn helper_host_id(layout: &Layout) -> String {
    stored_host_id(layout).unwrap_or_else(layout::node_hostname)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_ids_are_bounded_and_have_no_blanks() {
        assert!(check_host_id("box-1").is_ok());
        assert!(check_host_id("").is_err());
        assert!(check_host_id(&"x".repeat(HOST_ID_MAX)).is_ok());
        assert!(check_host_id(&"x".repeat(HOST_ID_MAX + 1)).is_err());
        assert!(check_host_id("a b").is_err());
        assert!(check_host_id("a\u{7}").is_err());
    }

    #[test]
    fn the_written_id_is_read_back_and_keeps_the_runtime_fields() {
        let t = std::env::temp_dir().join(format!("wasl-node-file-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&t);
        let layout = Layout::resolve_with_machine(&t, Some(t.join("run")), "k1".into()).unwrap();
        write_node_file(&layout, "h-1").unwrap();
        assert_eq!(stored_host_id(&layout).as_deref(), Some("h-1"));
        let v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(layout.data.join(NODE_FILE)).unwrap()).unwrap();
        assert_eq!(v["key"], "k1");
        assert!(v["last_seen_ms"].as_u64().unwrap() > 0);
        let r = resolve_host_id(&layout, None, Some("other".into())).unwrap();
        assert_eq!(
            (r.host_id.as_str(), r.source, r.ignored_flag.as_deref()),
            ("h-1", HostIdSource::Stored, Some("other"))
        );
        assert!(resolve_host_id(&layout, Some("bad id".into()), None).is_err());
        let _ = std::fs::remove_dir_all(&t);
    }

    #[test]
    fn the_machines_serving_a_host_are_found_but_this_one() {
        let t = std::env::temp_dir().join(format!("wasl-node-hosts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&t);
        let at = |key: &str| {
            Layout::resolve_with_machine(&t, Some(t.join(format!("run-{key}"))), key.into())
                .unwrap()
        };
        let record = |key: &str, host: &str, hostname: &str| {
            let d = t.join("machines").join(key);
            std::fs::create_dir_all(&d).unwrap();
            let body = serde_json::json!({"host_id": host, "hostname": hostname, "key": key});
            std::fs::write(d.join(NODE_FILE), body.to_string()).unwrap();
        };
        record("k1", "b", "n1");
        record("k2", "b", "n2");
        record("k3", "c", "n3");
        std::fs::create_dir_all(t.join("machines").join("k4")).unwrap();
        assert_eq!(hosts_serving(&at("k1"), "b"), ["n2"]);
        assert_eq!(hosts_serving(&at("k3"), "c"), Vec::<String>::new());
        let mut both = hosts_serving(&at("k3"), "b");
        both.sort();
        assert_eq!(both, ["n1", "n2"]);
        let _ = std::fs::remove_dir_all(&t);
    }
}
