//! `pair <target>`: pairs this host with the host at `target` in one interactive ssh login.
//!
//! The login runs `<program> peer authorize --from <this host> [<remote flag>…]` on the far
//! host and the two sides talk one JSON line each way (ssh asks for passwords and host keys on
//! the terminal, not on these pipes):
//!
//! 1. far → here: `{"host_id", "program"}` — who the far node is and its executable;
//! 2. here: `wasl.pair.create` for that host; here → far: `{"public_key"}`;
//! 3. far: `wasl.pair.accept`; far → here: its `PairAcceptResult` (host keys); it exits 0;
//! 4. here: `[peers.<host>]` is appended to `wasl.toml` when it has none (the file is otherwise
//!    left as it was) and applied (`wasl.config.reload`), then `wasl.pair.pin` pins the host keys
//!    and test-dials the link with the pair key; the pin's result is printed.
//!
//! The keys pinned are the ones this login's ssh trusted for the target (its known-hosts
//! entries, found with `ssh -G` + `ssh-keygen -F`), re-filed under the link's key alias: the far
//! node's own report (its `/etc/ssh` keys) need not be what that address presents — another
//! sshd, a port forward. Only when ssh recorded no key (host key checking off) are the far
//! node's keys pinned, with a warning.
//!
//! The block is added before the pin so the test dial has the route to try.

use std::path::Path;
use std::process::{ExitCode, Stdio};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use wasit_control::ssh::{ssh_argv, SshMode, SshProfile, SshTarget};
use wasl_proto::daemon::CONFIG_RELOAD;
use wasl_proto::pair::methods as pair;
use wasl_proto::pair::{
    PairAcceptParams, PairAcceptResult, PairCreateParams, PairCreateResult, PairPinParams,
    PairPinResult,
};
use wasl_proto::{ConfigApplied, LinkTarget};

use super::{
    print_applied, print_json, shell_word, split_target, Cx, Daemon, Failure, Outcome, Parsed,
};
use crate::config::{self, Appended};

/// The far side's first line.
#[derive(Debug, Serialize, Deserialize)]
struct Introduce {
    host_id: String,
    program: String,
}

/// This side's line: the key the far side authorizes.
#[derive(Debug, Serialize, Deserialize)]
struct Offer {
    public_key: String,
}

pub(super) async fn pair(cx: &Cx<'_>, args: &[String]) -> Outcome {
    let p = Parsed::new(
        args,
        &[
            "--port",
            "--identity",
            "--option",
            "--program",
            "--remote-flag",
        ],
        &[],
    )?;
    let target = p.single("target ([user@]host)")?;
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    let (user, address) = split_target(&target);
    let ssh = SshTarget {
        address: address.clone(),
        user: user.clone(),
        port: super::port(&p)?,
        jump: Vec::new(),
        identity_file: p.value("--identity").map(str::to_owned),
        known_hosts_file: None,
        options: p.values("--option"),
    };
    let program = p.value("--program").unwrap_or("wasl").to_string();
    let mut argv = ssh_argv(&ssh, SshMode::Isolated, &SshProfile::Interactive);
    let login = argv.clone();
    let remote: Vec<String> = [
        program.as_str(),
        "peer",
        "authorize",
        "--from",
        &d.info.host_id,
    ]
    .iter()
    .map(|w| w.to_string())
    .chain(p.values("--remote-flag"))
    .map(|w| shell_word(&w))
    .collect();
    argv.push(remote.join(" "));

    let mut child = wasit_process::command_inheriting(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| Failure::Other(format!("cannot run {}: {e}", argv[0])))?;
    let (Some(mut to_far), Some(from_far)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(Failure::Other("ssh has no pipes".into()));
    };
    let mut lines = BufReader::new(from_far).lines();
    let mut next_line = async |what: &str| -> Result<String, Failure> {
        match lines.next_line().await {
            Ok(Some(l)) => Ok(l),
            Ok(None) | Err(_) => Err(Failure::Other(format!(
                "the far side ended before it sent {what} (see ssh's messages above)"
            ))),
        }
    };
    let intro: Introduce = decode(&next_line("its host id").await?)?;
    let key: PairCreateResult = d
        .call(
            pair::PAIR_CREATE,
            PairCreateParams {
                host: intro.host_id.clone(),
                rotate: false,
            },
        )
        .await?;
    let offer = serde_json::to_string(&Offer {
        public_key: key.public_key,
    })
    .map_err(|e| Failure::Other(e.to_string()))?;
    to_far
        .write_all(format!("{offer}\n").as_bytes())
        .await
        .map_err(|e| Failure::Other(format!("cannot write to ssh: {e}")))?;
    to_far.flush().await.ok();
    let accepted: PairAcceptResult = decode(&next_line("its host keys").await?)?;
    drop(to_far);
    let status = child
        .wait()
        .await
        .map_err(|e| Failure::Other(format!("ssh: {e}")))?;
    if !status.success() {
        return Err(Failure::Other(format!("ssh ended with {status}")));
    }
    if let Some(w) = &accepted.warning {
        eprintln!("warning: {}: {w}", intro.host_id);
    }

    let host_keys = match trusted_host_keys(&login).await {
        Ok(keys) if !keys.is_empty() => keys,
        found => {
            let why = found
                .err()
                .unwrap_or_else(|| "ssh recorded no host key for it".into());
            eprintln!(
                "warning: {target}: cannot tell which host key ssh trusted ({why}); pinning the \
                 keys {} reports",
                intro.host_id
            );
            accepted.host_keys
        }
    };

    let route = LinkTarget {
        address,
        user,
        port: ssh.port,
        ..LinkTarget::default()
    };
    let config_ok = add_peer(&d, &intro.host_id, &route, &intro.program).await;
    let pinned: PairPinResult = d
        .call(
            pair::PAIR_PIN,
            PairPinParams {
                host: intro.host_id.clone(),
                host_keys,
                test: Some(true),
            },
        )
        .await?;
    print_json(&pinned);
    match &pinned.test {
        Some(t) if !t.ok => Err(Failure::Other(format!(
            "paired with {}, but the test dial failed: {} {}",
            intro.host_id,
            t.code.as_deref().unwrap_or("?"),
            t.detail.as_deref().unwrap_or("")
        ))),
        _ if !config_ok => Ok(ExitCode::from(1)),
        _ => Ok(ExitCode::SUCCESS),
    }
}

/// The host keys the ssh command `login` (up to its destination) trusts for its target: the
/// entries of its known-hosts files for the name it checks (`HostKeyAlias`, else
/// `[host]:port` / `host`), as `<type> <base64>`. Revoked and CA lines are not host keys.
async fn trusted_host_keys(login: &[String]) -> Result<Vec<String>, String> {
    let (ssh, rest) = login.split_first().ok_or("no ssh command")?;
    let out = wasit_process::command_inheriting(ssh)
        .arg("-G")
        .args(rest)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| format!("cannot run {ssh} -G: {e}"))?;
    if !out.status.success() {
        return Err(format!("{ssh} -G ended with {}", out.status));
    }
    let resolved = String::from_utf8_lossy(&out.stdout);
    let setting = |name: &str| {
        resolved.lines().find_map(|l| {
            l.split_once(' ')
                .filter(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.trim().to_string())
        })
    };
    let name = match setting("hostkeyalias").filter(|a| a != "none") {
        Some(alias) => alias,
        None => {
            let host = setting("hostname").ok_or("ssh -G names no host")?;
            match setting("port").filter(|p| p != "22") {
                Some(port) => format!("[{host}]:{port}"),
                None => host,
            }
        }
    };
    let files: Vec<String> = ["userknownhostsfile", "globalknownhostsfile"]
        .iter()
        .filter_map(|k| setting(k))
        .flat_map(|v| v.split_whitespace().map(expand_home).collect::<Vec<_>>())
        .filter(|f| f != "/dev/null" && Path::new(f).is_file())
        .collect();
    let mut keys = Vec::new();
    for file in files {
        let found = wasit_process::command_inheriting("ssh-keygen")
            .args(["-F", &name, "-f", &file])
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|e| format!("cannot run ssh-keygen: {e}"))?;
        // Exit 1: no entry in this file.
        for line in String::from_utf8_lossy(&found.stdout).lines() {
            let mut words = line.split_whitespace();
            match (words.next(), words.next(), words.next()) {
                (Some(first), Some(typ), Some(key))
                    if !first.starts_with('#') && !first.starts_with('@') =>
                {
                    let k = format!("{typ} {key}");
                    if !keys.contains(&k) {
                        keys.push(k);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(keys)
}

/// `path` with a leading `~/` made the home directory (`ssh -G` prints known-hosts files as
/// configured, unexpanded).
fn expand_home(path: &str) -> String {
    match (path.strip_prefix("~/"), std::env::var_os("HOME")) {
        (Some(rest), Some(home)) => Path::new(&home).join(rest).to_string_lossy().into_owned(),
        _ => path.to_string(),
    }
}

/// Appends `[peers.<host>]` to `wasl.toml` when it has none and reloads. `false` when the
/// file could not be changed or applied (said on stderr; the pairing itself stands).
async fn add_peer(d: &Daemon, host: &str, route: &LinkTarget, program: &str) -> bool {
    let path = d.layout.config_file();
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => {
            eprintln!("warning: cannot read {}: {e}", path.display());
            return false;
        }
    };
    match config::append_peer(&text, host, route, program) {
        Ok(Appended::Added(new)) => {
            if let Err(e) = write_owner_only(&path, &new) {
                eprintln!("warning: cannot write {}: {e}", path.display());
                return false;
            }
        }
        Ok(Appended::Present) => {}
        Ok(Appended::Conflict(w)) => eprintln!("warning: {}: {w}", path.display()),
        Err(e) => {
            eprintln!(
                "warning: {} does not parse ({e}); add [peers.{host}] by hand",
                path.display()
            );
            return false;
        }
    }
    match d
        .call::<ConfigApplied>(CONFIG_RELOAD, serde_json::Value::Null)
        .await
    {
        Ok(applied) => {
            if !applied.warnings.is_empty() {
                print_applied(&applied);
            }
            true
        }
        Err(e) => {
            eprintln!("warning: {}: {}", e.code, e.message);
            false
        }
    }
}

/// Replaces `path` with `text` atomically, readable and writable by its owner only.
fn write_owner_only(path: &Path, text: &str) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("toml.tmp");
    std::fs::write(&tmp, text)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(&tmp, path)
}

fn decode<T: serde::de::DeserializeOwned>(line: &str) -> Result<T, Failure> {
    serde_json::from_str(line).map_err(|e| {
        Failure::Other(format!(
            "the far side said something unexpected ({e}): {}",
            line.chars().take(200).collect::<String>()
        ))
    })
}

/// `peer authorize --from <host>`: the far side of [`pair`], run in its ssh login.
pub(super) async fn authorize(cx: &Cx<'_>, p: Parsed) -> Outcome {
    let from = p.required("--from")?;
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    let exe = std::env::current_exe()
        .map(|e| {
            std::fs::canonicalize(&e)
                .map(|c| wasit_process::plain_path(&c))
                .unwrap_or(e)
        })
        .map_err(|e| Failure::Other(format!("cannot locate the executable: {e}")))?;
    print_json(&Introduce {
        host_id: d.info.host_id.clone(),
        program: exe.to_string_lossy().into_owned(),
    });
    let mut line = String::new();
    BufReader::new(tokio::io::stdin())
        .read_line(&mut line)
        .await
        .map_err(|e| Failure::Other(format!("cannot read the key: {e}")))?;
    let offer: Offer = decode(line.trim())?;
    let accepted: PairAcceptResult = d
        .call(
            pair::PAIR_ACCEPT,
            PairAcceptParams {
                from,
                public_key: offer.public_key,
            },
        )
        .await?;
    print_json(&accepted);
    Ok(ExitCode::SUCCESS)
}
