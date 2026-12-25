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
        let mut i = 0;
        while i < args.len() {
            let flag = args[i].as_str();
            match flag {
                "--no-start" if bridge => o.no_start = true,
                "--peer" if bridge => peer = true,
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
