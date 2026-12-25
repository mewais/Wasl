//! The user's commands of standalone Wasl: clients of the daemon that first make sure one runs
//! (`client::ensure_daemon`, automatic policy).
//!
//! ```text
//! <bin> pair <target> [--port N] [--identity F] [--option K=V]… [--program P] [--remote-flag W]…
//! <bin> peer authorize --from <host>
//! <bin> peer set-connection <host> (-- <argv…> | --clear)
//! <bin> peer test <host> [-- <argv…>]
//! <bin> peer status [<host>] [--watch]
//! <bin> connect <host> [--port N] [--identity F] [--option K=V]…
//! <bin> session new --driver D --name N [--cwd C] [--model M] [--mode M]
//! <bin> session adopt --resume <native id> --driver D --name N [--cwd C]
//! <bin> gates [--once]
//! <bin> reload
//! ```
//!
//! Each also takes the daemon's `--root`, `--run-dir` and `--socket` (before a `--`). Results go
//! to stdout as JSON (except `gates`, which is a line dialogue); errors to stderr as
//! `<bin>: <code>: <message>`, with exit status 1 (2 for a bad command line).

mod connect;
mod gates;
mod pair;
mod peer;
mod session;

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use serde::de::DeserializeOwned;
use serde::Serialize;
use wasit_control::Hello;
use wasit_control::{
    local_endpoint, CallError, ClientOptions, ControlClient, RequestOpts, RpcError,
};
use wasl_proto::daemon::{DaemonIdentity, DaemonInfo, ReplacePolicy, CONFIG_RELOAD};
use wasl_proto::ConfigApplied;

use crate::cli::Options;
use crate::client::{ensure_daemon, EnsureSpec};
use crate::layout::Layout;
use crate::DaemonBuild;

/// The commands of this module.
const COMMANDS: &[&str] = &["pair", "peer", "connect", "session", "gates", "reload"];

/// Runs `cmd` when it is one of this module's: `None` otherwise.
pub(crate) fn run(build: &DaemonBuild, cmd: &str, args: &[String]) -> Option<ExitCode> {
    if !COMMANDS.contains(&cmd) {
        return None;
    }
    wasit_diag::install_panic_hook(crate::diag::developer());
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("{}: cannot start the runtime: {e}", build.name);
            return Some(ExitCode::from(1));
        }
    };
    let cx = Cx { build, cmd };
    let r = rt.block_on(async {
        match cmd {
            "pair" => pair::pair(&cx, args).await,
            "peer" => peer::run(&cx, args).await,
            "connect" => connect::run(&cx, args).await,
            "session" => session::run(&cx, args).await,
            "gates" => gates::run(&cx, args).await,
            _ => reload(&cx, args).await,
        }
    });
    // Stdin readers may still block a thread; the process is ending.
    rt.shutdown_background();
    Some(match r {
        Ok(code) => code,
        Err(Failure::Usage(m)) => {
            eprintln!("{} {cmd}: {m}", build.name);
            ExitCode::from(2)
        }
        Err(Failure::Rpc(e)) => {
            eprintln!("{}: {}: {}", build.name, e.code, e.message);
            ExitCode::from(1)
        }
        Err(Failure::Other(m)) => {
            eprintln!("{}: {m}", build.name);
            ExitCode::from(1)
        }
    })
}

/// How a command failed.
pub(super) enum Failure {
    /// A bad command line.
    Usage(String),
    /// The daemon refused.
    Rpc(RpcError),
    Other(String),
}

impl From<RpcError> for Failure {
    fn from(e: RpcError) -> Self {
        Failure::Rpc(e)
    }
}

type Outcome = Result<ExitCode, Failure>;

/// What every command runs with.
pub(super) struct Cx<'a> {
    build: &'a DaemonBuild,
    cmd: &'a str,
}

/// A command line split into the daemon's layout flags, the command's flags, its positional
/// words and what follows `--`.
#[derive(Debug, Default)]
pub(super) struct Parsed {
    pub opts: Options,
    values: Vec<(&'static str, String)>,
    switches: Vec<&'static str>,
    pub positional: Vec<String>,
    /// The words after `--`, when there was one.
    pub trailing: Option<Vec<String>>,
}

impl Parsed {
    /// Splits `args`: `values` are the command's flags that take a value (the next word,
    /// whatever it looks like), `switches` those that take none.
    pub fn new(
        args: &[String],
        values: &[&'static str],
        switches: &[&'static str],
    ) -> Result<Parsed, Failure> {
        let mut p = Parsed::default();
        let mut it = args.iter();
        while let Some(w) = it.next() {
            let mut value = |flag: &str| {
                it.next()
                    .cloned()
                    .ok_or_else(|| Failure::Usage(format!("{flag} needs a value")))
            };
            match w.as_str() {
                "--" => {
                    p.trailing = Some(it.by_ref().cloned().collect());
                }
                "--root" => p.opts.root = Some(PathBuf::from(value(w)?)),
                "--run-dir" => p.opts.run_dir = Some(PathBuf::from(value(w)?)),
                "--socket" => p.opts.socket = Some(PathBuf::from(value(w)?)),
                f if values.contains(&f) => {
                    let flag = values
                        .iter()
                        .find(|v| **v == f)
                        .copied()
                        .unwrap_or_default();
                    p.values.push((flag, value(w)?));
                }
                f if switches.contains(&f) => {
                    p.switches.push(
                        switches
                            .iter()
                            .find(|v| **v == f)
                            .copied()
                            .unwrap_or_default(),
                    );
                }
                f if f.starts_with("--") => {
                    return Err(Failure::Usage(format!("unknown option {f}")))
                }
                _ => p.positional.push(w.clone()),
            }
        }
        Ok(p)
    }

    /// The last value given for `flag`.
    pub fn value(&self, flag: &str) -> Option<&str> {
        self.values
            .iter()
            .rev()
            .find(|(f, _)| *f == flag)
            .map(|(_, v)| v.as_str())
    }

    /// Every value given for `flag`, in order.
    pub fn values(&self, flag: &str) -> Vec<String> {
        self.values
            .iter()
            .filter(|(f, _)| *f == flag)
            .map(|(_, v)| v.clone())
            .collect()
    }

    pub fn has(&self, switch: &str) -> bool {
        self.switches.contains(&switch)
    }

    /// The value of a required `flag`.
    pub fn required(&self, flag: &str) -> Result<String, Failure> {
        self.value(flag)
            .map(str::to_owned)
            .ok_or_else(|| Failure::Usage(format!("{flag} is required")))
    }

    /// The one positional word, named `what` in the error.
    pub fn single(&self, what: &str) -> Result<String, Failure> {
        match self.positional.as_slice() {
            [one] => Ok(one.clone()),
            [] => Err(Failure::Usage(format!("which {what}?"))),
            more => Err(Failure::Usage(format!("unexpected {:?}", &more[1..]))),
        }
    }
}

/// A connection to the daemon of a command's layout.
pub(super) struct Daemon {
    pub client: ControlClient,
    pub info: DaemonInfo,
    pub layout: Layout,
}

impl Daemon {
    /// Makes sure the daemon of `opts`' layout runs (this build or a newer one) and connects to
    /// it as `role`.
    pub async fn connect(cx: &Cx<'_>, opts: &Options, role: &str) -> Result<Daemon, Failure> {
        let built = crate::build_parts(cx.build, opts).map_err(Failure::Other)?;
        let (info, layout, hello) = ensure_running(opts, built.identity, &built.build)
            .await
            .map_err(Failure::Other)?;
        let mut hello = hello;
        hello.role = role.to_string();
        let client = ControlClient::connect_endpoint(
            &local_endpoint(std::path::Path::new(&info.socket)),
            ClientOptions::new(hello),
        )
        .await
        .map_err(|e| Failure::Other(format!("cannot reach the daemon: {e}")))?;
        Ok(Daemon {
            client,
            info,
            layout,
        })
    }

    /// A request without a deadline: the user waits for it, and may interrupt it.
    pub async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: impl Serialize,
    ) -> Result<T, RpcError> {
        self.client
            .request_with(method, params, RequestOpts::unbounded())
            .await
            .map_err(CallError::into_rpc)
    }
}

/// Makes sure the daemon of `opts`' layout runs (this build, identified by `own` and
/// `build`, or a newer one; automatic policy): what serves, where, and the hello to greet it
/// with (role `cli`).
pub(crate) async fn ensure_running(
    opts: &Options,
    own: DaemonIdentity,
    build: &str,
) -> Result<(DaemonInfo, Layout, Hello), String> {
    let layout = opts.layout()?;
    let hello = crate::serve::client_hello(build, &opts.helper_host_id(&layout));
    let exe = std::env::current_exe().map_err(|e| format!("cannot locate the executable: {e}"))?;
    let mut args: Vec<OsString> = vec!["serve".into()];
    for (flag, path) in [
        ("--root", &opts.root),
        ("--run-dir", &opts.run_dir),
        ("--socket", &opts.socket),
    ] {
        if let Some(p) = path {
            args.extend([OsString::from(flag), p.clone().into_os_string()]);
        }
    }
    let ensured = ensure_daemon(EnsureSpec {
        layout: layout.clone(),
        exe,
        args,
        env: Vec::new(),
        own,
        policy: ReplacePolicy::Automatic,
        hello: hello.clone(),
    })
    .await
    .map_err(|e| e.to_string())?;
    Ok((ensured.info().clone(), layout, hello))
}

/// Prints `v` as one JSON line.
pub(super) fn print_json(v: &impl Serialize) {
    match serde_json::to_string(v) {
        Ok(s) => println!("{s}"),
        Err(e) => eprintln!("cannot encode the result: {e}"),
    }
}

/// `reload`: applies `wasl.toml` now; exit 1 when it does not read (nothing is applied then).
async fn reload(cx: &Cx<'_>, args: &[String]) -> Outcome {
    let p = Parsed::new(args, &[], &[])?;
    if !p.positional.is_empty() || p.trailing.is_some() {
        return Err(Failure::Usage(format!("{} takes no arguments", cx.cmd)));
    }
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    let applied: ConfigApplied = d.call(CONFIG_RELOAD, serde_json::Value::Null).await?;
    print_applied(&applied);
    Ok(ExitCode::SUCCESS)
}

/// Prints what a reload did, warnings on stderr too.
pub(super) fn print_applied(applied: &ConfigApplied) {
    for w in &applied.warnings {
        eprintln!("warning: {w}");
    }
    match serde_json::to_string_pretty(applied) {
        Ok(s) => println!("{s}"),
        Err(e) => eprintln!("cannot encode the result: {e}"),
    }
}

/// Quotes `word` for a POSIX-style remote shell (ssh runs the remote command through the
/// login's shell), unless it needs none.
pub(super) fn shell_word(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./=:@%+,".contains(c));
    if plain {
        word.to_string()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

/// `[user@]host` of a command line.
pub(super) fn split_target(target: &str) -> (Option<String>, String) {
    match target.rsplit_once('@') {
        Some((u, h)) if !u.is_empty() => (Some(u.to_string()), h.to_string()),
        _ => (None, target.to_string()),
    }
}

/// A `--port` value.
pub(super) fn port(p: &Parsed) -> Result<Option<u16>, Failure> {
    p.value("--port")
        .map(|v| {
            v.parse()
                .map_err(|e| Failure::Usage(format!("--port {v:?}: {e}")))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn command_lines_split_into_layout_flags_values_and_words() {
        let p = Parsed::new(
            &s(&[
                "B",
                "--remote-flag",
                "--root",
                "--remote-flag",
                "/rb",
                "--port",
                "22",
                "--root",
                "/ra",
            ]),
            &["--remote-flag", "--port"],
            &[],
        )
        .ok()
        .unwrap();
        assert_eq!(p.positional, ["B"]);
        assert_eq!(p.values("--remote-flag"), ["--root", "/rb"]);
        assert_eq!(p.opts.root, Some(PathBuf::from("/ra")));
        assert_eq!(port(&p).ok().unwrap(), Some(22));
        let p = Parsed::new(&s(&["B", "--", "ssh", "--x"]), &[], &["--clear"])
            .ok()
            .unwrap();
        assert_eq!(p.trailing, Some(s(&["ssh", "--x"])));
        assert!(matches!(
            Parsed::new(&s(&["--bogus"]), &[], &[]),
            Err(Failure::Usage(_))
        ));
        assert!(matches!(
            Parsed::new(&s(&["--port"]), &["--port"], &[]),
            Err(Failure::Usage(_))
        ));
    }

    #[test]
    fn remote_words_are_quoted_only_when_needed() {
        assert_eq!(shell_word("/opt/wasl"), "/opt/wasl");
        assert_eq!(shell_word("a b"), "'a b'");
        assert_eq!(shell_word("it's"), r"'it'\''s'");
        assert_eq!(shell_word(""), "''");
        assert_eq!(
            split_target("me@b.example"),
            (Some("me".into()), "b.example".into())
        );
        assert_eq!(split_target("b"), (None, "b".into()));
    }
}
