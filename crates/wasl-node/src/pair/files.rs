//! The files and programs a pairing touches: the `authorized_keys` file (locked, rewritten
//! atomically), this machine's ssh host keys, `ssh-keygen` and `ssh -V`.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::lines::{self, PublicKey};

/// The `authorized_keys` of this login unless configured: `~/.ssh/authorized_keys`
/// (`%USERPROFILE%\.ssh\authorized_keys` on Windows). `None` without a home directory.
pub fn default_authorized_keys() -> Option<PathBuf> {
    let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    std::env::var_os(home)
        .filter(|h| !h.is_empty())
        .map(|h| PathBuf::from(h).join(".ssh").join("authorized_keys"))
}

/// This machine's ssh host public keys unless configured: `ssh_host_{ed25519,ecdsa,rsa}_key.pub`
/// in `/etc/ssh` (`%PROGRAMDATA%\ssh` on Windows).
pub fn default_host_key_files() -> Vec<PathBuf> {
    let dir = if cfg!(windows) {
        std::env::var_os("PROGRAMDATA")
            .filter(|d| !d.is_empty())
            .map_or_else(|| PathBuf::from(r"C:\ProgramData"), PathBuf::from)
            .join("ssh")
    } else {
        PathBuf::from("/etc/ssh")
    };
    ["ed25519", "ecdsa", "rsa"]
        .iter()
        .map(|k| dir.join(format!("ssh_host_{k}_key.pub")))
        .collect()
}

/// The host keys in `files` (each `<type> <base64>`), skipping files that are missing,
/// unreadable or not a key: a machine has some of the usual types, not all.
pub(crate) fn read_host_keys(files: &[PathBuf]) -> Vec<String> {
    files
        .iter()
        .filter_map(|f| std::fs::read_to_string(f).ok())
        .filter_map(|text| PublicKey::parse(text.trim()).ok())
        .map(|k| k.text())
        .collect()
}

/// The file the pairing lines really live in: a symlinked `authorized_keys` is rewritten at its
/// target (renaming over the link would replace the link with a file).
fn target_of(path: &Path) -> io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(p) => Ok(p),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(path.to_path_buf()),
        Err(e) => Err(e),
    }
}

/// Reads `authorized_keys` (missing: empty).
pub(crate) fn read_authorized(path: &Path) -> io::Result<String> {
    match std::fs::read_to_string(path) {
        Ok(t) => Ok(t),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(e),
    }
}

/// Removes every pairing line of `from` from the `authorized_keys` at `path` and appends `new`
/// when given; returns how many lines were removed. Holds an exclusive lock on
/// `<target>.wasl-lock` meanwhile (two daemons of a shared home, or two calls, never lose each
/// other's lines) and replaces the file atomically: a temporary file in the same directory,
/// synced, `0600`, renamed over it. A missing file is created only when there is a line to add
/// (with its directory, `0700`). Blocking: run it off the async threads.
pub(crate) fn edit_authorized(path: &Path, from: &str, new: Option<&str>) -> io::Result<u32> {
    let target = target_of(path)?;
    let dir = target
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
    if new.is_some() {
        create_private_dir(&dir)?;
    } else if !target.exists() {
        return Ok(0);
    }
    let lock_path = with_suffix(&target, ".wasl-lock");
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)?;
    lock.lock()?;
    let existing = read_authorized(&target)?;
    let (text, removed) = lines::rewrite_authorized(&existing, from, new);
    if removed > 0 || new.is_some() {
        write_replacing(&dir, &target, text.as_bytes())?;
    }
    // Unlocked explicitly (closing would too), before the file is closed.
    let _ = lock.unlock();
    Ok(removed)
}

/// `<path><suffix>`.
fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_owned();
    os.push(suffix);
    PathBuf::from(os)
}

/// Creates `dir` owner-only when it is missing (`~/.ssh` must not be open to others or sshd
/// ignores it); an existing directory is the user's and is left as it is.
fn create_private_dir(dir: &Path) -> io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    let b = {
        use std::os::unix::fs::DirBuilderExt;
        let mut b = std::fs::DirBuilder::new();
        b.mode(0o700);
        b
    };
    #[cfg(not(unix))]
    let b = std::fs::DirBuilder::new();
    match b.create(dir) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(e),
        _ => Ok(()),
    }
}

/// Replaces `target` (in `dir`) with `body`: temporary file, synced, `0600`, renamed.
pub(crate) fn write_replacing(dir: &Path, target: &Path, body: &[u8]) -> io::Result<()> {
    let name = target
        .file_name()
        .map_or_else(|| "file".into(), |n| n.to_string_lossy().into_owned());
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
        drop(f);
        std::fs::rename(&tmp, target)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// Removes `path`; a missing one is not an error. Whether it was there.
pub(crate) fn remove_if_present(path: &Path) -> io::Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Makes the pair key `<dir>/id_ed25519[.pub]` with `ssh_keygen` (no passphrase: a daemon uses
/// it unattended), commented `comment`. Generated under a temporary name and renamed into
/// place, the public half first, so the private key's presence means a complete pair.
pub(crate) async fn keygen(ssh_keygen: &str, dir: &Path, comment: &str) -> Result<(), String> {
    let tmp = dir.join(".id.tmp");
    let tmp_pub = dir.join(".id.tmp.pub");
    // A run that died half-way left these; ssh-keygen would ask before overwriting.
    for p in [&tmp, &tmp_pub] {
        remove_if_present(p).map_err(|e| format!("cannot remove {}: {e}", p.display()))?;
    }
    let out = wasit_process::command(ssh_keygen)
        .args(["-q", "-t", "ed25519", "-N", "", "-C", comment, "-f"])
        .arg(&tmp)
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .map_err(|e| format!("cannot run {ssh_keygen}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "{ssh_keygen} failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let placed = (|| {
        private(&tmp_pub)?;
        private(&tmp)?;
        std::fs::rename(&tmp_pub, dir.join("id_ed25519.pub"))?;
        std::fs::rename(&tmp, dir.join("id_ed25519"))
    })();
    placed.map_err(|e| format!("cannot put the new key in place in {}: {e}", dir.display()))
}

fn private(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

/// A warning when the local OpenSSH is older than 7.2 (which refuses a line with `restrict`).
/// Best effort: `ssh -V` names the client, which is usually the same package as the server;
/// when it cannot be run or read nothing is said (the pin's test dial is what tells).
pub(crate) async fn openssh_warning() -> Option<String> {
    let out = wasit_process::command("ssh")
        .arg("-V")
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .ok()?;
    // `ssh -V` prints on stderr.
    let text =
        String::from_utf8_lossy(&out.stderr).into_owned() + &String::from_utf8_lossy(&out.stdout);
    let (major, minor) = lines::parse_openssh_version(&text)?;
    ((major, minor) < (7, 2)).then(|| {
        format!(
            "this machine's OpenSSH is {major}.{minor}: an sshd older than 7.2 refuses the pair key's `restrict` option"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("wasl-pair-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn edits_lock_replace_and_keep_others() {
        let d = scratch("edit");
        let ak = d.join(".ssh").join("authorized_keys");
        assert_eq!(edit_authorized(&ak, "a", None).unwrap(), 0);
        assert!(!ak.exists(), "nothing to remove creates nothing");
        assert_eq!(
            edit_authorized(&ak, "a", Some("k1 wasl-pair:a")).unwrap(),
            0
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(ak.parent().unwrap()), 0o700);
            assert_eq!(mode(&ak), 0o600);
        }
        let mut text = read_authorized(&ak).unwrap();
        text.insert_str(0, "ssh-rsa OTHER me@x\n");
        std::fs::write(&ak, &text).unwrap();
        assert_eq!(
            edit_authorized(&ak, "a", Some("k2 wasl-pair:a")).unwrap(),
            1
        );
        assert_eq!(
            read_authorized(&ak).unwrap(),
            "ssh-rsa OTHER me@x\nk2 wasl-pair:a\n"
        );
        assert_eq!(edit_authorized(&ak, "a", None).unwrap(), 1);
        assert_eq!(read_authorized(&ak).unwrap(), "ssh-rsa OTHER me@x\n");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_file_is_rewritten_at_its_target() {
        let d = scratch("link");
        std::fs::create_dir_all(&d).unwrap();
        let real = d.join("real_keys");
        std::fs::write(&real, "keep\n").unwrap();
        let link = d.join("authorized_keys");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        edit_authorized(&link, "a", Some("k wasl-pair:a")).unwrap();
        assert!(std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(
            std::fs::read_to_string(&real).unwrap(),
            "keep\nk wasl-pair:a\n"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn a_key_is_made_in_place_and_host_keys_are_read() {
        let d = scratch("keygen");
        std::fs::create_dir_all(&d).unwrap();
        keygen("ssh-keygen", &d, "wasl-pair:a").await.unwrap();
        let public = std::fs::read_to_string(d.join("id_ed25519.pub")).unwrap();
        assert!(public.starts_with("ssh-ed25519 "), "{public}");
        assert!(public.trim_end().ends_with(" wasl-pair:a"), "{public}");
        assert!(d.join("id_ed25519").is_file());
        assert!(!d.join(".id.tmp").exists());
        let keys = read_host_keys(&[d.join("missing.pub"), d.join("id_ed25519.pub")]);
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].split(' ').count(), 2);
        let e = keygen("/nonexistent/ssh-keygen", &d, "c")
            .await
            .unwrap_err();
        assert!(e.contains("cannot run"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }
}
