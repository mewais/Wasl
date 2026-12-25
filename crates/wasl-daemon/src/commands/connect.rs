//! `connect <host>`: signs in to a peer host on this terminal, so a link that waits for a
//! connection (`needs_connection`, e.g. the host wants a password or a second factor) can ride
//! it.
//!
//! The sign-in opens a shared ssh connection at the link's `master_path` (the user's own login,
//! not the pair key), with ssh prompting here; once it is up, the link is retried and rides it.
//! The route is the link's last good one, else its first candidate, with the pair key's identity
//! left out; `--port`, `--identity` and `--option` change it. The host key is checked as the
//! link checks it — against the link's pin under its key alias — since the link then rides this
//! connection: a sign-in must reach the host the link was paired with, not whatever the user's
//! own `known_hosts` trusts at that address.

use std::path::Path;
use std::process::ExitCode;

use wasit_control::ssh::{master_log, ssh_argv, SshMode, SshProfile, SshTarget};
use wasl_proto::links::methods as link;
use wasl_proto::{LinkFile, LinkHostRequest, LinkStatusRequest, LinkView, LinksStatus};

use super::{print_json, Cx, Daemon, Failure, Outcome, Parsed};

pub(super) async fn run(cx: &Cx<'_>, args: &[String]) -> Outcome {
    let p = Parsed::new(args, &["--port", "--identity", "--option"], &[])?;
    let host = p.single("host")?;
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    let status: LinksStatus = d
        .call(
            link::LINK_STATUS,
            LinkStatusRequest {
                host: Some(host.clone()),
            },
        )
        .await?;
    let Some(view) = status.links.into_iter().find(|l| l.host == host) else {
        return Err(Failure::Other(format!("no link to {host} is known here")));
    };
    let link_dir = d.layout.data.join("links").join(&host);
    let mut target = route_of(&link_dir.join("link.json"), &host)?;
    if let Some(port) = super::port(&p)? {
        target.port = Some(port);
    }
    if let Some(id) = p.value("--identity") {
        target.identity_file = Some(id.to_string());
    }
    target.options.extend(p.values("--option"));
    // After the user's options: ssh takes the first value of an option, so theirs win.
    pin_host_key(&mut target, &link_dir.join("known_hosts"), &host);
    let master = Path::new(&view.master_path);
    if let Some(dir) = master.parent() {
        std::fs::create_dir_all(dir)
            .map_err(|e| Failure::Other(format!("cannot create {}: {e}", dir.display())))?;
    }
    let argv = ssh_argv(
        &target,
        SshMode::SignInTty { control: master },
        &SshProfile::Interactive,
    );
    // On this terminal: ssh asks here, then backgrounds itself as the shared connection.
    let status = wasit_process::command_inheriting(&argv[0])
        .args(&argv[1..])
        .status()
        .await
        .map_err(|e| Failure::Other(format!("cannot run {}: {e}", argv[0])))?;
    if !status.success() {
        let log = master_log(master);
        let tail = std::fs::read_to_string(&log)
            .map(|t| {
                t.lines()
                    .rev()
                    .take(5)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default();
        return Err(Failure::Other(format!(
            "ssh ended with {status} (log {}){}{tail}",
            log.display(),
            if tail.is_empty() { "" } else { ":\n" }
        )));
    }
    let view: LinkView = d.call(link::LINK_RETRY, LinkHostRequest { host }).await?;
    print_json(&view);
    Ok(ExitCode::SUCCESS)
}

/// Check the host key against the link's pin: the route's own known-hosts file, else the
/// link's (`pin`), under the link's key alias, strictly. A link with neither (a route reached
/// through the user's ssh configuration) keeps the user's own host key checking.
fn pin_host_key(target: &mut SshTarget, pin: &Path, host: &str) {
    if target.known_hosts_file.is_none() && pin.is_file() {
        target.known_hosts_file = Some(pin.to_string_lossy().into_owned());
    }
    if target.known_hosts_file.is_some() {
        target.options.extend([
            format!("HostKeyAlias={}", wasl_node::host_key_alias(host)),
            "StrictHostKeyChecking=yes".to_string(),
        ]);
    }
}

/// The route to sign in by, from the link's stored file: its last good candidate, else its
/// first, without the pair key (a sign-in is the user's own login).
fn route_of(file: &Path, host: &str) -> Result<SshTarget, Failure> {
    let none = || {
        Failure::Other(format!(
            "no route to {host} is known: add [peers.{host}] to wasl.toml (or pair) first"
        ))
    };
    let stored: LinkFile = match std::fs::read(file) {
        Ok(b) => serde_json::from_slice(&b)
            .map_err(|e| Failure::Other(format!("{}: {e}", file.display())))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(none()),
        Err(e) => return Err(Failure::Other(format!("{}: {e}", file.display()))),
    };
    let c = stored
        .last_good
        .or_else(|| stored.candidates.into_iter().next())
        .ok_or_else(none)?;
    let t = c.target;
    Ok(SshTarget {
        address: t.address,
        user: t.user,
        port: t.port,
        jump: t.jump,
        identity_file: None,
        known_hosts_file: t.known_hosts_file,
        options: t.options,
    })
}
