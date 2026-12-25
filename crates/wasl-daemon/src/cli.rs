//! The command line of `serve`, `bridge`, `stop` and `identity`: the core's flags plus each
//! part's (see [`crate::part::PartSpec::flags`]). An unknown flag is an error.

use std::path::PathBuf;
use std::time::Duration;

use wasit_core::DriverId;
use wasit_runtime::{RuntimeConfig, ShimLauncher};

use crate::layout::{self, Layout};
use crate::node_file::{resolve_host_id, HostIdentity};
use crate::part::{PartArgs, PartSpec};

/// What a peer bridge was asked: who dials (`from`) and which host it means (`to`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerBridge {
    pub from: String,
    pub to: Option<String>,
}

/// The core's flags, the parts' values, and the arguments as given.
#[derive(Debug, Clone, Default)]
pub(crate) struct Options {
    pub root: Option<PathBuf>,
    pub run_dir: Option<PathBuf>,
    pub socket: Option<PathBuf>,
    pub host_id: Option<String>,
    /// `--adopt-host-id`: the host id of the daemon this one replaces (seeds `node.json` on a
    /// first start; a stored id still wins).
    pub adopt_host_id: Option<String>,
    pub driver_bin: Vec<(String, String)>,
    pub driver_env: Vec<(String, String, String)>,
    pub handshake_timeout: Option<Duration>,
    pub stop_grace: Option<Duration>,
    pub command_timeout: Option<Duration>,
    pub spawn_wait: Option<Duration>,
    pub spawn_reattach: Option<Duration>,
    /// `bridge` only: never start a daemon.
    pub no_start: bool,
    /// `bridge --peer --from <A> [--to <B>]`: a direct link from host A's node, opened on the
    /// daemon's peer endpoint instead of its own (see [`PeerBridge`]).
    pub peer: Option<PeerBridge>,
    /// `bridge --peer --forced`: the bridge is a pair key's forced command; what the dialer
    /// asked for is in `SSH_ORIGINAL_COMMAND` (see [`forced_ask`]).
    pub forced: bool,
    /// `bridge --peer --hopped`: this bridge was started by a cluster node of the same shared
    /// home on the way to the dialed host; it does not hop again.
    pub hopped: bool,
    /// `--authorized-keys <path>`: the `authorized_keys` accepted pair keys are written to.
    pub authorized_keys: Option<PathBuf>,
    /// `--ssh-host-key <path>` (repeatable): this machine's ssh host public keys.
    pub ssh_host_keys: Vec<PathBuf>,
    /// `serve --link-backoff-initial <ms>`: the first retry delay of a dialed link (default 5 s).
    pub link_backoff_initial: Option<Duration>,
    /// `serve --link-backoff-max <ms>`: the longest retry delay of a dialed link; the link stops
    /// retrying once its next delay would exceed it (default 15 min).
    pub link_backoff_max: Option<Duration>,
    /// Each part's values, in the order of the build's parts.
    pub parts: Vec<PartArgs>,
    /// The arguments as given minus the bridge's own (`--no-start`, `--peer`, `--from`,
    /// `--to`): what `bridge` hands the `serve` it starts.
    pub raw: Vec<String>,
}

impl Options {
    /// Parses `args`; the bridge's own flags are accepted only when `bridge` is true.
    pub(crate) fn parse(
        args: &[String],
        parts: &[PartSpec],
        bridge: bool,
    ) -> Result<Options, String> {
        let mut o = Options {
            parts: vec![PartArgs::default(); parts.len()],
            ..Options::default()
        };
        // The bridge's own flags first: they are not handed to the `serve` a bridge starts
        // (`raw` is everything else).
        let (mut peer, mut from, mut to) = (false, None, None);
        let (mut forced, mut hopped) = (false, false);
        let mut i = 0;
        while i < args.len() {
            let flag = args[i].as_str();
            match flag {
                "--no-start" if bridge => o.no_start = true,
                "--peer" if bridge => peer = true,
                "--forced" if bridge => forced = true,
                "--hopped" if bridge => hopped = true,
                "--from" | "--to" if bridge => {
                    let v = args
                        .get(i + 1)
                        .cloned()
                        .ok_or(format!("{flag} needs a value"))?;
                    if flag == "--from" {
                        from = Some(v);
                    } else {
                        to = Some(v);
                    }
                    i += 1;
                }
                _ => o.raw.push(args[i].clone()),
            }
            i += 1;
        }
        o.peer = match (peer, from) {
            (true, Some(from)) => Some(PeerBridge { from, to }),
            (true, None) => return Err("--peer needs --from <host>".into()),
            (false, None) if to.is_none() => None,
            (false, _) => return Err("--from and --to are for --peer".into()),
        };
        if (forced || hopped) && o.peer.is_none() {
            return Err("--forced and --hopped are for --peer".into());
        }
        (o.forced, o.hopped) = (forced, hopped);
        let raw = o.raw.clone();
        let mut it = raw.iter();
        while let Some(flag) = it.next() {
            let mut val = || it.next().cloned().ok_or(format!("{flag} needs a value"));
            let ms = |v: String| {
                v.parse::<u64>()
                    .map(Duration::from_millis)
                    .map_err(|e| format!("{flag}: {e}"))
            };
            match flag.as_str() {
                "--root" => o.root = Some(PathBuf::from(val()?)),
                "--run-dir" => o.run_dir = Some(PathBuf::from(val()?)),
                "--socket" => o.socket = Some(PathBuf::from(val()?)),
                "--host-id" => o.host_id = Some(val()?),
                "--adopt-host-id" => o.adopt_host_id = Some(val()?),
                "--driver-bin" => {
                    let v = val()?;
                    let (d, p) = v
                        .split_once('=')
                        .ok_or(format!("--driver-bin expects DRIVER=PATH, got {v:?}"))?;
                    o.driver_bin.push((d.into(), p.into()));
                }
                "--driver-env" => {
                    let v = val()?;
                    let bad = || format!("--driver-env expects DRIVER=KEY=VALUE, got {v:?}");
                    let (d, kv) = v.split_once('=').ok_or_else(bad)?;
                    let (k, x) = kv.split_once('=').ok_or_else(bad)?;
                    o.driver_env.push((d.into(), k.into(), x.into()));
                }
                "--handshake-timeout-ms" => o.handshake_timeout = Some(ms(val()?)?),
                "--stop-grace-ms" => o.stop_grace = Some(ms(val()?)?),
                "--command-timeout-ms" => o.command_timeout = Some(ms(val()?)?),
                "--spawn-wait-ms" => o.spawn_wait = Some(ms(val()?)?),
                "--spawn-reattach-ms" => o.spawn_reattach = Some(ms(val()?)?),
                "--link-backoff-initial" => o.link_backoff_initial = Some(ms(val()?)?),
                "--link-backoff-max" => o.link_backoff_max = Some(ms(val()?)?),
                "--authorized-keys" => o.authorized_keys = Some(PathBuf::from(val()?)),
                "--ssh-host-key" => o.ssh_host_keys.push(PathBuf::from(val()?)),
                other => {
                    let found = parts.iter().enumerate().find_map(|(i, p)| {
                        p.flags.iter().find(|f| f.name == other).map(|f| (i, f))
                    });
                    let Some((i, f)) = found else {
                        return Err(format!("unknown option {other}"));
                    };
                    let v = if f.takes_value { Some(val()?) } else { None };
                    o.parts[i].push(f.name, v);
                }
            }
        }
        Ok(o)
    }

    /// The layout of `--root` (default [`layout::default_root`]) and `--run-dir`, with the
    /// `--socket` override. Creates the runtime directory.
    pub(crate) fn layout(&self) -> Result<Layout, String> {
        let root = self.root.clone().unwrap_or_else(layout::default_root);
        Layout::resolve(root, self.run_dir.clone())
            .map(|l| l.with_socket(self.socket.clone()))
            .map_err(|e| format!("cannot prepare the runtime directory: {e}"))
    }

    /// These options with `wasl.toml`'s `host_id` as `--host-id` when no `--host-id` was given
    /// and this node has no stored id yet: the file names a node on its first start only, as
    /// the flag does (a later difference is a reload warning, see `file_supervisor`).
    pub(crate) fn with_config_host_id(mut self, layout: &Layout) -> Options {
        if self.host_id.is_none() && crate::node_file::stored_host_id(layout).is_none() {
            self.host_id = crate::config::seed_host_id(&layout.config_file());
        }
        self
    }

    /// This node's host id for `layout` under these options (see [`resolve_host_id`]).
    pub(crate) fn host_identity(&self, layout: &Layout) -> Result<HostIdentity, String> {
        resolve_host_id(layout, self.adopt_host_id.clone(), self.host_id.clone())
    }

    /// The host id a helper (`bridge`, `stop`, `identity`) announces: what a daemon started
    /// with these options would serve under — the stored id, else the flags', else the host
    /// name — read only. Unreadable or invalid input falls back to the stored id or host name.
    pub(crate) fn helper_host_id(&self, layout: &Layout) -> String {
        self.host_identity(layout)
            .map_or_else(|_| crate::node_file::helper_host_id(layout), |i| i.host_id)
    }

    /// The `authorized_keys` accepted pair keys go to: `--authorized-keys`, else
    /// [`AUTHORIZED_KEYS_ENV`], else the login's own (`None` without a home directory).
    pub(crate) fn authorized_keys(&self) -> Option<PathBuf> {
        self.authorized_keys
            .clone()
            .or_else(|| {
                std::env::var_os(AUTHORIZED_KEYS_ENV)
                    .filter(|v| !v.is_empty())
                    .map(PathBuf::from)
            })
            .or_else(wasl_node::default_authorized_keys)
    }

    /// This machine's ssh host public keys: every `--ssh-host-key`, else the paths of
    /// [`SSH_HOST_KEYS_ENV`] (the platform's path-list syntax), else the usual files.
    pub(crate) fn ssh_host_keys(&self) -> Vec<PathBuf> {
        if !self.ssh_host_keys.is_empty() {
            return self.ssh_host_keys.clone();
        }
        match std::env::var_os(SSH_HOST_KEYS_ENV).filter(|v| !v.is_empty()) {
            Some(v) => std::env::split_paths(&v).collect(),
            None => wasl_node::default_host_key_files(),
        }
    }

    /// The forced command of the pair keys this daemon accepts (without `--from`): `exe` (the
    /// canonical path of this executable) running its peer bridge in `--forced` mode, with
    /// `--root` and `--run-dir` only when this daemon was given them — a pair key's login may
    /// have none of the environment that chose this daemon's layout, so the layout rides in the
    /// command. The run directory is machine-local, but so is an `authorized_keys` line's use:
    /// the line names this machine's daemon.
    pub(crate) fn forced_command(&self, exe: &std::path::Path) -> Vec<String> {
        let mut v = vec![
            exe.to_string_lossy().into_owned(),
            "bridge".into(),
            "--peer".into(),
            "--forced".into(),
        ];
        for (flag, path) in [("--root", &self.root), ("--run-dir", &self.run_dir)] {
            if let Some(p) = path {
                let abs = std::path::absolute(p).unwrap_or_else(|_| p.clone());
                v.extend([flag.to_string(), abs.to_string_lossy().into_owned()]);
            }
        }
        v
    }

    /// The session runtime's configuration for `layout` under these options.
    pub(crate) fn runtime_config(
        &self,
        layout: &Layout,
        build: &str,
    ) -> Result<RuntimeConfig, String> {
        let launcher = ShimLauncher::current_exe("shim").map_err(|e| e.to_string())?;
        let mut cfg = RuntimeConfig::new(layout.data.clone(), launcher);
        cfg.derivation = build.to_string();
        cfg.run_dir = Some(layout.sessions_run.clone());
        // The owner records name the `machines/<key>` directory this daemon holds.
        cfg.node = Some(wasit_runtime::wire::NodeIdentity {
            key: layout.machine.clone(),
            hostname: layout::node_hostname(),
            boot_id: wasit_runtime::machine::boot_id(),
        });
        for (d, p) in &self.driver_bin {
            let id = DriverId::new(d.clone());
            cfg.registry.get(&id).map_err(|e| e.to_string())?;
            cfg.overrides.entry(id).or_default().binary = Some(p.clone());
        }
        for (d, k, v) in &self.driver_env {
            let id = DriverId::new(d.clone());
            cfg.registry.get(&id).map_err(|e| e.to_string())?;
            cfg.overrides
                .entry(id)
                .or_default()
                .env
                .push((k.clone(), v.clone()));
        }
        if let Some(t) = self.handshake_timeout {
            cfg.timeouts.handshake = t;
        }
        if let Some(t) = self.stop_grace {
            cfg.timeouts.stop_grace = t;
        }
        if let Some(t) = self.command_timeout {
            cfg.timeouts.command = t;
        }
        Ok(cfg)
    }
}

/// Environment override of the `authorized_keys` path (`--authorized-keys` wins).
pub(crate) const AUTHORIZED_KEYS_ENV: &str = "WASL_AUTHORIZED_KEYS";
/// Environment override of the ssh host public key files, as a path list (`--ssh-host-key`
/// wins).
pub(crate) const SSH_HOST_KEYS_ENV: &str = "WASL_SSH_HOST_KEYS";

/// What the dialer of a forced bridge asked for, read from its `SSH_ORIGINAL_COMMAND`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForcedAsk {
    /// The host the dialer means.
    pub to: Option<String>,
    /// The dialer is a cluster node's hop (`--hopped`).
    pub hopped: bool,
}

/// Checks the command a pair key's login asked for (`original`, `SSH_ORIGINAL_COMMAND`; `None`
/// for a login that asked for none) against the forced command's `--from` (`from`): it must be
/// `<program> bridge --peer --from <from> [--to <host>]`, split on whitespace, with the program
/// any single word (the dialer names its own path to Wasl). A cluster node's hop also says
/// `--hopped` and its own `--root`/`--run-dir`; those are accepted and the layout ones ignored:
/// the forced command already names this machine's layout, and the key's owner chose it.
/// Anything else is refused, so the key can never run another command.
pub(crate) fn forced_ask(original: Option<&str>, from: &str) -> Result<ForcedAsk, String> {
    let refuse = || format!("this key runs only the Wasl peer bridge for {from}");
    let words: Vec<&str> = original.unwrap_or("").split_whitespace().collect();
    let [_program, "bridge", rest @ ..] = words.as_slice() else {
        return Err(refuse());
    };
    let (mut peer, mut said_from, mut to, mut hopped) = (false, None, None, false);
    let mut it = rest.iter();
    while let Some(w) = it.next() {
        match *w {
            "--peer" if !peer => peer = true,
            "--hopped" if !hopped => hopped = true,
            "--from" if said_from.is_none() => said_from = Some(*it.next().ok_or_else(refuse)?),
            "--to" if to.is_none() => to = Some(it.next().ok_or_else(refuse)?.to_string()),
            "--root" | "--run-dir" => {
                it.next().ok_or_else(refuse)?;
            }
            _ => return Err(refuse()),
        }
    }
    if !peer || said_from != Some(from) {
        return Err(refuse());
    }
    Ok(ForcedAsk { to, hopped })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::part::FlagSpec;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn core_and_part_flags_parse_and_unknown_ones_fail() {
        static FLAGS: &[FlagSpec] = &[
            FlagSpec {
                name: "--hub",
                takes_value: false,
            },
            FlagSpec {
                name: "--cap",
                takes_value: true,
            },
        ];
        let parts = [PartSpec {
            name: "p",
            version: "1.0.0",
            satisfies: &[],
            flags: FLAGS,
            build: |_| Ok(None),
        }];
        let o = Options::parse(
            &s(&[
                "--root",
                "/r",
                "--hub",
                "--cap",
                "7",
                "--stop-grace-ms",
                "5",
                "--no-start",
            ]),
            &parts,
            true,
        )
        .unwrap();
        assert_eq!(o.root, Some(PathBuf::from("/r")));
        assert!(o.parts[0].has("--hub"));
        assert_eq!(o.parts[0].value("--cap"), Some("7"));
        assert_eq!(o.stop_grace, Some(Duration::from_millis(5)));
        assert!(o.no_start);
        assert!(!o.raw.contains(&"--no-start".to_string()));
        let e = Options::parse(&s(&["--data", "/x"]), &parts, false).unwrap_err();
        assert!(e.contains("--data"), "{e}");
        assert!(Options::parse(&s(&["--no-start"]), &parts, false).is_err());
    }

    #[test]
    fn a_forced_bridge_takes_only_the_peer_bridge_for_its_host() {
        let ok = |c: &str| forced_ask(Some(c), "a");
        assert_eq!(
            ok("wasl bridge --peer --from a --to b"),
            Ok(ForcedAsk {
                to: Some("b".into()),
                hopped: false
            })
        );
        assert_eq!(
            ok("/opt/x/wasl  bridge --peer --from a"),
            Ok(ForcedAsk {
                to: None,
                hopped: false
            })
        );
        assert_eq!(
            ok("/n1/wasl bridge --peer --hopped --from a --to b --root /r --run-dir /d"),
            Ok(ForcedAsk {
                to: Some("b".into()),
                hopped: true
            })
        );
        for bad in [
            "",
            "sh -c touch M",
            "wasl serve",
            "wasl bridge",
            "wasl bridge --from a --to b",
            "wasl bridge --peer --from c --to b",
            "wasl bridge --peer --from a --to",
            "wasl bridge --peer --from a --to b; rm -rf ~",
            "wasl bridge --peer --from a --socket /x",
            "wasl bridge --peer --from a --from a",
            "bridge --peer --from a",
        ] {
            let e = ok(bad).unwrap_err();
            assert_eq!(
                e, "this key runs only the Wasl peer bridge for a",
                "{bad:?}"
            );
        }
        assert!(forced_ask(None, "a").is_err());
    }

    #[test]
    fn pairing_flags_and_the_forced_command() {
        let o = Options::parse(
            &s(&[
                "--authorized-keys",
                "/k",
                "--ssh-host-key",
                "/h1",
                "--ssh-host-key",
                "/h2",
                "--root",
                "/r",
            ]),
            &[],
            false,
        )
        .unwrap();
        assert_eq!(o.authorized_keys(), Some(PathBuf::from("/k")));
        assert_eq!(
            o.ssh_host_keys(),
            [PathBuf::from("/h1"), PathBuf::from("/h2")]
        );
        #[cfg(unix)]
        assert_eq!(
            o.forced_command(std::path::Path::new("/bin/wasl")),
            ["/bin/wasl", "bridge", "--peer", "--forced", "--root", "/r"]
        );
        let b = Options::parse(
            &s(&["--peer", "--forced", "--hopped", "--from", "a"]),
            &[],
            true,
        )
        .unwrap();
        assert!(b.forced && b.hopped);
        assert!(b.raw.is_empty(), "{:?}", b.raw);
        assert!(Options::parse(&s(&["--forced"]), &[], true).is_err());
        assert!(Options::parse(&s(&["--peer", "--forced", "--from", "a"]), &[], false).is_err());
    }

    #[test]
    fn peer_flags_belong_to_the_bridge_and_are_not_handed_to_serve() {
        let o = Options::parse(
            &s(&[
                "--peer",
                "--from",
                "a",
                "--to",
                "b",
                "--link-backoff-initial",
                "20",
            ]),
            &[],
            true,
        )
        .unwrap();
        assert_eq!(
            o.peer,
            Some(PeerBridge {
                from: "a".into(),
                to: Some("b".into())
            })
        );
        assert_eq!(o.raw, s(&["--link-backoff-initial", "20"]));
        assert_eq!(o.link_backoff_initial, Some(Duration::from_millis(20)));
        assert!(Options::parse(&s(&["--peer"]), &[], true).is_err());
        assert!(Options::parse(&s(&["--to", "b"]), &[], true).is_err());
        assert!(Options::parse(&s(&["--peer", "--from", "a"]), &[], false).is_err());
    }

    #[test]
    fn link_backoff_flags_take_milliseconds() {
        let o = Options::parse(
            &s(&["--link-backoff-initial", "20", "--link-backoff-max", "300"]),
            &[],
            false,
        )
        .unwrap();
        assert_eq!(o.link_backoff_initial, Some(Duration::from_millis(20)));
        assert_eq!(o.link_backoff_max, Some(Duration::from_millis(300)));
        assert!(Options::parse(&s(&["--link-backoff-max"]), &[], false).is_err());
        assert!(Options::parse(&s(&["--link-backoff-max", "x"]), &[], false).is_err());
    }
}
