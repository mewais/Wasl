//! `session new | adopt`: a managed worker session, with this daemon's Wasl MCP front-end
//! bound to it. It works on the tasks delegated to it; nothing prompts it otherwise. `adopt`
//! continues a conversation the agent's CLI already has (`--resume <native id>`), so a
//! conversation started by hand becomes a worker.

use std::path::Path;
use std::process::ExitCode;

use wasit_core::{AgentConfig, DriverId};
use wasit_runtime::wire::{
    methods as rt, CreateSession, CreateSessionReply, ResumeRequest, SessionId,
};

use super::{print_json, Cx, Daemon, Failure, Outcome, Parsed};

pub(super) async fn run(cx: &Cx<'_>, args: &[String]) -> Outcome {
    let Some((sub, rest)) = args.split_first() else {
        return Err(Failure::Usage("new | adopt".into()));
    };
    let (p, resume) = match sub.as_str() {
        "new" => (
            Parsed::new(
                rest,
                &["--driver", "--name", "--cwd", "--model", "--mode"],
                &[],
            )?,
            None,
        ),
        "adopt" => {
            let p = Parsed::new(rest, &["--resume", "--driver", "--name", "--cwd"], &[])?;
            let id = p.required("--resume")?;
            (p, Some(id))
        }
        other => return Err(Failure::Usage(format!("unknown session command {other:?}"))),
    };
    if !p.positional.is_empty() {
        return Err(Failure::Usage(format!("unexpected {:?}", p.positional)));
    }
    let driver = p.required("--driver")?;
    let name = p.required("--name")?;
    let cwd = match p.value("--cwd") {
        Some(c) => c.to_string(),
        None => std::env::current_dir()
            .map_err(|e| Failure::Other(format!("no working directory: {e}")))?
            .to_string_lossy()
            .into_owned(),
    };
    let exe = std::env::current_exe()
        .map_err(|e| Failure::Other(format!("cannot locate the executable: {e}")))?;
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    // The id is chosen here so the session's MCP front-end can be told which session it is.
    let id = SessionId::random();
    let mut req = CreateSession::new(DriverId::new(driver));
    req.id = Some(id.clone());
    req.cwd = Some(cwd);
    req.model = p.value("--model").map(str::to_owned);
    req.mode = p.value("--mode").map(str::to_owned);
    req.name = Some(name.clone());
    req.resume = match resume {
        Some(native_session_id) => ResumeRequest::Resume { native_session_id },
        None => ResumeRequest::New,
    };
    req.config = AgentConfig {
        mcp_servers: vec![wasl_mcp::mcp_server_config(
            &exe,
            &["mcp".to_string()],
            Path::new(&d.info.socket),
            id.as_str(),
        )],
        ..AgentConfig::default()
    };
    let reply: CreateSessionReply = d.call(rt::SESSIONS_CREATE, &req).await?;
    print_json(&serde_json::json!({ "id": reply.id, "name": name }));
    Ok(ExitCode::SUCCESS)
}
