//! `peer authorize | set-connection | test | status`: one peer host's link.

use std::process::ExitCode;

use wasl_proto::links::methods as link;
use wasl_proto::links::topics;
use wasl_proto::{
    LinkRoute, LinkStatusRequest, LinkTestOutcome, LinkTestRequest, LinkView, LinksStatus,
    SetConnectionRequest,
};

use super::{print_json, Cx, Daemon, Failure, Outcome, Parsed};

pub(super) async fn run(cx: &Cx<'_>, args: &[String]) -> Outcome {
    let Some((sub, rest)) = args.split_first() else {
        return Err(Failure::Usage(
            "authorize | set-connection | test | status".into(),
        ));
    };
    match sub.as_str() {
        "authorize" => super::pair::authorize(cx, Parsed::new(rest, &["--from"], &[])?).await,
        "set-connection" => set_connection(cx, Parsed::new(rest, &[], &["--clear"])?).await,
        "test" => test(cx, Parsed::new(rest, &[], &[])?).await,
        "status" => status(cx, Parsed::new(rest, &[], &["--watch"])?).await,
        other => Err(Failure::Usage(format!("unknown peer command {other:?}"))),
    }
}

/// `set-connection <host> -- <argv…>` sets the custom connection; `--clear` removes it. Set
/// this way it is the user's, and a reload of `wasl.toml` keeps it.
async fn set_connection(cx: &Cx<'_>, p: Parsed) -> Outcome {
    let host = p.single("host")?;
    let custom = match (p.has("--clear"), &p.trailing) {
        (true, None) => None,
        (false, Some(argv)) if !argv.is_empty() => Some(argv.clone()),
        _ => return Err(Failure::Usage("give either -- <argv…> or --clear".into())),
    };
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    let view: LinkView = d
        .call(
            link::LINK_SET_CONNECTION,
            SetConnectionRequest { host, custom },
        )
        .await?;
    print_json(&view);
    Ok(ExitCode::SUCCESS)
}

/// `test <host> [-- <argv…>]`: one dial (of the given command, else of the link's own routes);
/// exit 1 when it fails.
async fn test(cx: &Cx<'_>, p: Parsed) -> Outcome {
    let host = p.single("host")?;
    let route = p.trailing.clone().map(LinkRoute::Custom);
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    let outcome: LinkTestOutcome = d
        .call(link::LINK_TEST, LinkTestRequest { host, route })
        .await?;
    print_json(&outcome);
    Ok(if outcome.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

/// `status [<host>] [--watch]`: the links' views; `--watch` then prints each change of the
/// `wasl.links` topic as it happens, until the daemon goes.
async fn status(cx: &Cx<'_>, p: Parsed) -> Outcome {
    let host = match p.positional.as_slice() {
        [] => None,
        [h] => Some(h.clone()),
        more => return Err(Failure::Usage(format!("unexpected {:?}", &more[1..]))),
    };
    let d = Daemon::connect(cx, &p.opts, "cli").await?;
    if !p.has("--watch") {
        let s: LinksStatus = d
            .call(link::LINK_STATUS, LinkStatusRequest { host })
            .await?;
        for v in &s.links {
            print_json(v);
        }
        return Ok(ExitCode::SUCCESS);
    }
    let mut sub = d
        .client
        .subscribe(topics::LINKS, None)
        .await
        .map_err(|e| Failure::Rpc(e.into_rpc()))?;
    while let Some((_, event)) = sub.next().await {
        let shown = match &host {
            None => true,
            // A snapshot is shown whole; a change only for the host asked about.
            Some(h) => {
                event.get("event").and_then(|e| e.as_str()) == Some("snapshot")
                    || event.get("host").and_then(|v| v.as_str()) == Some(h)
                    || event.pointer("/link/host").and_then(|v| v.as_str()) == Some(h)
            }
        };
        if shown {
            print_json(&event);
        }
    }
    Err(Failure::Other("the daemon went away".into()))
}
