//! The cluster hop of a peer bridge: a link to host `B` whose route lands on another machine
//! of `B`'s shared home (a login node, a sibling compute node) goes on from there to the
//! machine whose node serves `B`, by ssh with the login's own configuration and keys, and
//! splices the dialer's stdio to the far bridge. The far bridge is started with `--hopped`, so
//! a hop never chains.
//!
//! The hop must not prompt (`BatchMode=yes`): nobody can answer on a bridge. When it cannot go
//! on (no key, unknown host key, the machine down) its ssh ends before writing a byte, and the
//! dialer is told `hop_failed`, which parks its link as needing a connection rather than
//! retrying a route that will fail the same way.

use std::process::{ExitCode, Stdio};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use wasit_control::ssh::{ssh_argv, SshMode, SshProfile, SshTarget};
use wasit_control::{codes, RpcError};
use wasit_diag::{Code, ErrorInfo};
use wasl_proto::diag::{emit, WaslEvent};

use crate::cli::Options;
use crate::layout;

/// The command of the hop to `hostname`: ssh in batch mode, then this executable's peer
/// bridge for `from` → `to`, `--hopped`, under the same data root when one was given (the
/// shared home is the same path there). The run directory is not passed on: it is
/// machine-local, and the far machine resolves its own.
pub(crate) fn hop_argv(
    o: &Options,
    exe: &std::path::Path,
    from: &str,
    to: &str,
    hostname: &str,
) -> Vec<String> {
    let target = SshTarget {
        address: hostname.to_string(),
        options: vec!["BatchMode=yes".into()],
        ..SshTarget::default()
    };
    let mut argv = ssh_argv(&target, SshMode::Isolated, &SshProfile::Interactive);
    argv.extend([
        exe.to_string_lossy().into_owned(),
        "bridge".into(),
        "--peer".into(),
        "--hopped".into(),
        "--from".into(),
        from.to_string(),
        "--to".into(),
        to.to_string(),
    ]);
    if let Some(root) = &o.root {
        let abs = std::path::absolute(root).unwrap_or_else(|_| root.clone());
        argv.extend(["--root".into(), abs.to_string_lossy().into_owned()]);
    }
    argv
}

/// Runs the hop to `hostname` and splices stdio until it ends; its exit code is the bridge's.
pub(crate) async fn run(o: &Options, from: &str, to: &str, hostname: &str) -> ExitCode {
    let failed = |why: String| async move {
        let here = layout::node_hostname();
        crate::goodbye(
            false,
            RpcError::new(
                codes::HOP_FAILED,
                format!("{here} cannot reach {hostname} without a prompt: {why}"),
            ),
            "hop_failed",
            None,
        )
        .await
    };
    let exe = match std::env::current_exe().and_then(std::fs::canonicalize) {
        Ok(p) => wasit_process::plain_path(&p),
        Err(e) => return failed(format!("cannot locate the executable: {e}")).await,
    };
    let argv = hop_argv(o, &exe, from, to, hostname);
    let spawned = wasit_process::command(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn();
    let mut child = match spawned {
        Ok(c) => c,
        Err(e) => return failed(format!("cannot run ssh: {e}")).await,
    };
    let (Some(mut to_far), Some(mut from_far)) = (child.stdin.take(), child.stdout.take()) else {
        return failed("ssh has no pipes".into()).await;
    };
    // The dialer may speak first: its bytes go on from the start.
    let up = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut tokio::io::stdin(), &mut to_far).await;
        let _ = to_far.shutdown().await;
    });
    let mut first = vec![0u8; 8192];
    let n = from_far.read(&mut first).await.unwrap_or(0);
    if n == 0 {
        up.abort();
        let status = child.wait().await;
        let how = status.map_or_else(|e| e.to_string(), |s| s.to_string());
        return failed(format!("its ssh ended ({how})")).await;
    }
    let mut stdout = tokio::io::stdout();
    let down = async {
        stdout.write_all(&first[..n]).await?;
        stdout.flush().await?;
        tokio::io::copy(&mut from_far, &mut stdout).await?;
        stdout.flush().await
    };
    let spliced = down.await;
    up.abort();
    let status = child.wait().await;
    let error = match (&spliced, &status) {
        (Err(e), _) | (_, Err(e)) => Some(ErrorInfo::io(e)),
        _ => None,
    };
    emit(WaslEvent::BridgeEnd {
        reason: Code::st("hop_ended"),
        error,
    });
    let code = status.ok().and_then(|s| s.code()).unwrap_or(1);
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    #[test]
    fn the_hop_runs_the_far_bridge_without_prompts_and_without_this_run_dir() {
        let o = Options {
            root: Some(PathBuf::from("/home/u/.wasl")),
            run_dir: Some(PathBuf::from("/tmp/run-n1")),
            ..Options::default()
        };
        let argv = hop_argv(&o, Path::new("/opt/wasl/bin/wasl"), "a", "b", "n2");
        let s = argv.join(" ");
        assert!(s.starts_with("ssh -T "), "{s}");
        assert!(s.contains("-o BatchMode=yes"), "{s}");
        assert!(s.contains("-o ControlPath=none"), "{s}");
        assert!(
            s.ends_with(
                "-- n2 /opt/wasl/bin/wasl bridge --peer --hopped --from a --to b --root /home/u/.wasl"
            ),
            "{s}"
        );
        assert!(!s.contains("run-n1"), "{s}");
    }
}
