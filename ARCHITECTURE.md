# Wasl architecture

The target design is §5 (and the rules in §1) of the Wasit repo's `ARCHITECTURE.md`; this file
only records how Wasl implements it and where it deviates.

## Shape

```
agent CLI ──stdio MCP──▶ wasl mcp ──control socket──▶ machine daemon (wasl-daemon)
                                                     ├─ RuntimeService (wasit-runtime: sessions)
                                                     └─ NodeService    (wasl-node: wasl.*)
host daemon A ◀──bridge──▶ hub (RoutingService) ◀──bridge──▶ host daemon B
```

The daemon and its parts are described in "Daemon" below. The routing lines above describe the
relay that is still in place; direct node-to-node links replace it in a later block.

- **Addressing**: a peer is a session, `AgentId = "<host>/<session>"`.
- **Topology** (`wasl.topology.set`, per workstream, versioned, idempotent) is pushed by the
  supervisor and journaled by the node. Changes apply live. A session with no outgoing edge has
  no peers (`list_peers` is empty with a note; `delegate` says "no connections configured").
- **Tasks**: `delegate` creates one task per target and returns at once. Every state change is
  an upsert record (with a node-wide revision) in `<data>/wasl/journal.ndjson`, submitted under
  the state lock and awaited after it; the journal is compacted on open and its sequence numbers
  are the cursors of the `wasl.tasks` / `wasl.edges` / `wasl.spawns` topics. `task_wait` waits on per-task
  `watch` channels, never on a lock.
- **Handoff gates**: an `ask` edge raises `GateRequest::Handoff` on the sending session through
  Wasit's external-gate facility (`SessionManager::raise_gate`, journaled as session notes, so
  it shows in `pending_gates` and survives restarts). The answer is an `answer_gate` command,
  which the node sees as an `input` event when replaying the session's events from the cursor
  recorded before the raise. Allow once / always allow (`permission_updates` set; rewrites the
  edge, emits a `wasl.edges` event) / deny. Without a supervisor connection (no peer with role
  `hub`/`gui`/`supervisor`), the task waits for `wasl.task.decide` from the MCP front-end,
  which elicits or denies.
- **Routing**: same host = direct call. Other hosts = `wasl.node.*` requests addressed to the
  host and sent on the `Uplink` (the hub's connection into this daemon, or the hub's own links
  when the daemon is the hub). The outbox pump sends what the journal says is owed (deliveries,
  withdrawals, state reports), each as its own task, retrying retryable failures on backoff and
  at once when the uplink changes. `PeerTransport` allows other transports.
- **Delivery**: the receiving node queues tasks FIFO per session, waits for the session to be
  idle (continuing it if its process ended), records the session cursor and usage, sends the
  prompt (provenance header with a `[wasl task <id>]` marker + instruction) and follows the
  session's events: tool calls → progress, turn completed → result (final reply + usage delta),
  exit/loss → failed. A restart resumes from the recorded cursor (and resubmits only if the
  prompt never reached the journal). Cancel/deadline interrupt the running turn or dequeue.
- **Safety**: causation chain + hop on every task (re-entry ⇒ `cycle`, depth ⇒ `max_depth`),
  per-task deadline at both ends (⇒ `expired`), optional per-workstream budget.

- **Spawning** (`wasl.spawn`, MCP `spawn_agent` / `dismiss_agent`): Wasl never launches a
  process. The node asks its `SpawnAuthority` — the supervisor — in short calls:
  `wasl.supervisor.spawn_plan` (policy, limits, defaults resolved; whether a human must approve),
  then, after the human, `wasl.supervisor.spawn_launch` (launch, record in the workstream with a
  connection from the caller, return the new topology), which must be idempotent by the
  request id. In between the node raises `GateRequest::Spawn` on the calling session (choices:
  allow once / always allow spawning in this workstream / always allow spawning and handoffs to
  spawned agents / deny with an optional reason) and watches it like a handoff gate. Each
  request is journaled per request id (`asking → launching → launched → done | failed`): the MCP
  front-end reuses the id when it re-sends after a daemon restart, recovery resumes watching or
  launching, so nothing is started twice. With an instruction, the first task is delegated over
  the new connection (gated by its policy like any other). A daemon that is not the hub forwards
  `wasl.supervisor.*` over the hub's connection (`UplinkSpawnAuthority`, host-less requests the
  hub serves itself); the hub sets its own authority. No authority, or no supervisor reachable
  within `spawn_connect_wait`: `spawn_unavailable`. `list_peers` carries `spawnable` (hosts,
  drivers, models, remaining) from the authority.
- **Node spawn authority and launch settings** (`wasl-proto/src/launch.rs`). A topology whose
  `launch` is set (`LaunchSettings`: `spawn_policy` ask / always / deny, `handoffs_always_allow`,
  `max_agents`, `max_depth`, allowed drivers, models and working-directory roots, member
  defaults) makes the node itself the authority for that workstream's spawns on its host
  (`TopologySpawnAuthority`, enabled by `Node::enable_local_launch(discovery, worker_mcp)`, which
  every daemon's core calls): it checks each request against the settings, raises the spawn gate
  under `ask`, and launches the worker through its own session manager with the daemon's Wasl
  MCP front-end. What it launched is a `NodeMember` (request id, card, `spawned_by`, edge
  policy, created time): owned and journaled by the node, part of the effective graph that
  `wasl.topology.get` returns in `node_members`, and ignored in a pushed topology. A supervisor
  adopts members by pushing peers that contain them; the workstream's removal ends them. A
  topology without `launch` keeps the supervisor as the authority, as above.
- **How a request ended** (`wasl-proto/src/end.rs`, the one vocabulary for spawn requests and
  handoff gates): an `End` (`EndCode` machine word, plus the supervisor's error code as `cause`
  for `refused` / `launch_failed`). A spawn's final state (`Failed{code, message, end}`, or
  `Done` = `launched`) is journaled with it; its `message` is the sentence the agent's tool
  result carries and the human-facing detail. A final refusal before any gate (the supervisor's
  plan refusal, a deadline already past) is a journaled record too (no plan). The same code and
  sentence go to the session as the reason of the gate's resolution (`resolve_gate(.., reason)`,
  Wasit `GateReason`), and the node publishes every ended request once on the `wasl.spawns`
  topic (`SpawnEnded`; cursors are the journal's, replay yields every ended request). Not
  recorded: a supervisor that cannot be reached (nobody to tell; `RequestFailed` in the
  diagnostics, and the agent may ask again).
- **Gates and the turn that asked.** A handoff or spawn gate is raised *bound to the turn open on
  the sending session* (`SessionManager::raise_gate_for_turn`, Wasit's `TurnBinding`; rules in
  Wasit's ARCHITECTURE.md, external gates): a handoff gate follows an interrupt of that turn (the
  task outlives a turn that ends normally), a spawn gate follows every end of it (the blocked
  `spawn_agent` call can no longer receive a result). The *session's reducer* resolves the gate,
  in the step that interrupts or ends the turn and ahead of the turn's own completion, with the
  runtime's `turn_interrupted` / `turn_ended` (the very words of `EndCode::TurnInterrupted` /
  `TurnEnded`: one meaning, owned by the runtime) and the sentence the node supplied when it
  raised the gate. The node does not watch the turn: its watcher only observes `gate_resolved`
  and settles the task or spawn with the matching ending. A gate raised while no turn is open
  belongs to the session. Everything else that takes a gate down (cancel, deadline, a decision
  elsewhere, the caller gone, the supervisor's refusal) stays the node's, via `resolve_gate`. A
  gate raised before this existed carries no binding and keeps living until answered or
  withdrawn.

## Daemon (`wasl-daemon`)

The machine daemon is the `wasl-daemon` crate: a library that a binary runs with `run(DaemonBuild)`.
A binary is the core plus the parts it lists. `wasl` lists none; `marsad-agent` lists `marsad.host`
and `marsad.hub`. Wasl never depends on Marsad: a product's code enters only as parts. A machine
runs one daemon, on one endpoint, `<run>/daemon.sock` (layout: Wasit ARCHITECTURE §4.2).

- **Core.** One `ServiceMux` serves Wasit's `RuntimeService` (`host.info`, `sessions.*`,
  `session.*`, …), `DiagService` (`diag.*`), the Wasl node (`wasl.*`) and `daemon.*`:
  `daemon.info` returns the `DaemonInfo` (identity, host id, machine key, data directory, pid,
  executable, socket, and each part's `info`); `daemon.shutdown` takes `requested` or
  `replace{by}`; topic `daemon.events` (live only, no replay) carries `restarting{by}`.
- **Parts** (`part.rs`). A `PartSpec` (name, version, `satisfies`, flags, `build`) is what a
  binary lists. `build` returns the part when the daemon's flags enable it; each built part joins
  the identity. A `DaemonPart` has `name`, `features`, `info`, `admit`, `mount` (adds its methods to
  the mux), `wrap` (wraps the whole service, as the hub's routing does) and `shutdown`. Mount,
  wrap and admission run in registration order; shutdown in reverse. Each part receives a
  `PartCtx`: the layout, its own directory `<data>/parts/<name>/`, the sessions, the node, and a
  `Supervision` claim (the node's uplink and spawn authority, at most one claimant).
- **Identity and replacement.** `DaemonIdentity` is the core's semver, the build id, the target,
  and the parts as name → {version, satisfies}. `wasl_proto::daemon::may_replace(new, running,
  policy)` decides, first match wins: (1) a running part with no counterpart in the new identity
  (by name or `satisfies`) → keep; (2) an older part or core → keep; (3) an unordered version
  pair → keep under `Automatic`, replace under `Provisioning`; (4) a strictly newer part or core
  → replace; (5) a part the running daemon lacks → replace; (6) all equal → keep, except under
  `Provisioning` when the build id differs. `Automatic` is used by every start and client;
  `Provisioning` by a hub that installs a helper. `marsad.host` satisfies `pre-identity` (builds
  without identities), so a new `marsad-agent` replaces such a daemon, while plain `wasl` keeps a
  Marsad daemon (rule 1) and never replaces one.
- **Startup** (`serve.rs`, in order): (1) the starting lock, then the endpoint under its instance
  lock; a running daemon that may be replaced is asked to stop and waited for, otherwise this one
  exits with `EXIT_ANOTHER_INSTANCE`; (2) the legacy alias, when there is one; (3) the legacy data
  move (`data_move.rs`); (4) adoption of the flat layout (`adopt.rs`); (5) the login environment,
  the session runtime (re-adopting its sessions) and the node; (6) the core's methods; (7–8) each
  part's `mount`, then `wrap`; (9) the server, with admission, and the node's supervision (the
  claiming part's, else whoever connects with a supervisor role); (10) the readiness line, then
  the starting lock is dropped; (11) both endpoints served until a signal or `daemon.shutdown`.
  A failed step records a content-free `DaemonFailed` and exits non-zero.
- **Admission** (Wasit ARCHITECTURE §4): before the server sends its hello, each part's `admit` in
  order, then the core, which requires the client to carry feature `wasl.daemon/1`. A client
  without it is refused with `update_required` and "update the Wasl client on <host>"; Marsad's
  host part refuses clients of earlier Marsad builds first, with "update Marsad on <host>".
- **Shutdown.** A replacement publishes `daemon.events` `restarting` before its listeners go (so
  their locks are free for the successor); connections get a goodbye (`restarting`, or
  `shutting_down`) within 2 s; the parts shut down in reverse order. Sessions are never stopped:
  their shims outlive the daemon.
- **Clients** (`client.rs`, used by `marsad-client` and `bridge`). `ensure_daemon` probes the
  endpoint, then the legacy alias; with no daemon it starts one detached; with one running it
  applies `may_replace`: keep and use it, or stop it (`daemon.shutdown` with `replace{by}`) and
  start its own. `wasl bridge` ensures under `Automatic` (`--no-start` only probes). A foreground
  `wasl serve` that finds a daemon exits with 3 unless it may replace it. `mcp`, `shim` and the
  drivers' wrappers never start or replace a daemon.
- **Commands and flags.** `serve`, `bridge`, `stop`, `identity` (the identity the binary would
  serve with these flags; nothing is started), `mcp`, `shim`, the user commands below, and the
  binary's own. Core flags:
  `--root` (default `~/.wasl`), `--run-dir`, `--socket`, `--host-id`, `--adopt-host-id`,
  `--driver-bin`,
  `--driver-env`, the timeout flags, and each part's flags. An unknown flag is an error; `--data`
  is no longer accepted.
- **Environment.** `WASL_MACHINE_KEY`, `WASL_NODE_HOSTNAME`, `WASL_RUNTIME_DIR` (layout overrides,
  with no `MARSAD_*` fallback) and `WASL_LOG` (developer text on stderr; the diagnostics file is
  unaffected). `wasl mcp` also reads `WASL_SOCKET` and `WASL_SESSION` when its flags are absent.
- **Host id** (`node_file.rs`). A daemon's host id is its own, kept in `<data>/node.json`
  (`host_id`, beside the runtime's machine fields, which each owner rewrites keeping the others'):
  the stored id wins; on a first start it is `--adopt-host-id` (what a replacing daemon is given:
  the id of the daemon it replaces, so a replacement never renames the host), else `--host-id`,
  else the machine's host name. A `--host-id` that differs from the stored id is ignored and
  recorded. Nobody else imposes it: a hub learns it from the link's hello, and agents are
  addressed by it (`AgentId.host`); Wasit's router resolves it to the link (Wasit ARCHITECTURE
  §4.1). Two daemons sharing a data directory share the id: give one a fresh data directory.
- **Clients.** Each client installation carries a client id in its hello (Wasit §4.1); the
  node answers a repeated `wasl.task.decide` with `already_answered`.
- **Standalone configuration** (`config.rs`, `file_supervisor.rs`). `<root>/wasl.toml` is
  read and validated whole (`toml`, with spans: every error is `<file>:<line>: <message>`;
  unknown keys are errors; the file must be owner-only, mode within `0600`, else `config`) before
  anything is applied. The file supervisor is a core feature (it runs under `marsad-agent` too)
  and a client of the daemon's own endpoint with role `file-supervisor`, which is not a
  supervisor role: it pushes what any local client could. It applies once the daemon is ready
  and on `wasl.config.reload` (→ `ConfigApplied`), never by watching the file. Order: launch
  specs (`wasl.launch_specs.set`, when they differ); each changed `[peers.<h>]` (address →
  `wasl.links.set_candidates`, `command` → `wasl.link.set_connection`); each `[[workstream]]`
  as workstream `file:<name>`, resolved against the host's sessions (a local name is a session
  id, else a session's name, else the external agent of that name, whose id the name fixes) and
  pushed with `wasl.topology.set`. `<data>/wasl/file-supervisor.json` keeps, per workstream, the
  hash of its resolved graph and its version (bumped only when the hash changes, so an unchanged
  reload reports `changed: false`), the hash of each peer entry, and `custom_from_file`: a reload
  clears only a custom connection the file set, so one set with `wasl peer set-connection`
  survives. A workstream that does not resolve (an edge into a name no session has, an ambiguous
  name) or that the node refuses is skipped with a warning and what was in force stays; one the
  file no longer declares is removed. `host_id` seeds the host id on a first start only (when no
  `--host-id` is given); a later difference is a reload warning.
- **User commands** (`commands/`): `pair`, `peer authorize|set-connection|test|status`,
  `connect`, `session new|adopt`, `gates`, `reload`; each ensures the daemon first and talks to
  it as a client. `pair` is one interactive ssh login (`ssh_argv(…, Isolated, Interactive)`, ssh
  prompting on the terminal) running `peer authorize` on the far host, with one JSON line each
  way (far host id and program → `wasl.pair.create`'s public key → `wasl.pair.accept`'s result);
  it then appends `[peers.<B>]` with `toml_edit` (the rest of the file is kept byte for byte; an
  existing block with another target is warned about and left), reloads, and
  `wasl.pair.pin{test: true}`. `connect` runs `ssh_argv(route, SignInTty{master_path},
  Interactive)` on the terminal for the link's last good (else first) candidate without the pair
  identity, and on exit 0 `wasl.link.retry`. `gates` connects with role `supervisor` and lists
  the handoff and spawn gates of `host.sessions` snapshots plus `wasl.approvals`; it answers with
  `session.command` `answer_gate`, `wasl.task.decide` or `wasl.spawn.decide`. `session new|adopt`
  picks the session id itself so the injected `wasl mcp --socket … --session <id>` names it
  (`adopt`: `ResumeRequest::Resume`).

## Diagnostics

Wasl logs status only (Wasit's `ARCHITECTURE.md` §9): ids, sizes, counts, timings, states and
error codes, never what an agent or a person wrote (prompts, titles, results, progress text,
handoff reasons, agent and session names and descriptions, spawn text) and never anything read
back from the journal or the audit trail.

- Every log record is a `WaslEvent` (`wasl-proto/src/diag.rs`, declared with `diag_events!`):
  there is no `tracing` call in Wasl. Ids are `Ident`s (`host` and `session` are two fields: an
  agent address has a `/`); workstream ids are not written (a workstream is named by the
  supervisor).
- Errors reach a record by their source: `ErrorInfo::io` for an `io::Error`; `ours` for the
  node's own journal and audit-trail errors (an operation and the OS's reason; the audit
  reader's errors never quote a line); `foreign` (code, length, fingerprint) for everything else
  (`RpcError`, `CommandError`, transport and stream messages, a `serde` error read from the
  journal). `crates/wasl/tests/diag_sites.rs` pins every `ErrorInfo::ours(` and `DiagText::new(`
  site.
- Failures that used to be swallowed or only debug-logged (a failed decision after the human
  clicked, journal and audit write failures, resubscribes, peer-status errors, withdrawals) are
  recorded events; control flow and retries are unchanged.
- `wasl serve` writes `<data>/diag/daemon.ndjson`; `wasl bridge` appends to the shared
  `<data>/diag/aux.ndjson`; `wasl mcp` has no sink (it knows a socket and a session, not a data
  directory; the daemon's `wasl.request` / `wasl.request_failed` records show what it asked) and
  its panic prints and records nothing. `WASL_LOG=<filter>` is the developer override: plain
  `tracing` text on stderr and the usual panic message. `tracing` output of libraries is only
  counted.
- Not built yet: the task / gate / spawn trail (a projection of the journal) and trace ids.

## Wasit additions made for Wasl

- `wasit-runtime`: external gates (`raise_gate` / `resolve_gate`), `CreateSession::id`.
- `wasit-control`: `Uplink`, `ControlServer::connection_changes`, `Admission` (`with_admission`),
  and the `lifecycle` module (`start_detached`, `stop_daemon`, `Readiness`).
- `wasit-core`: `GateRequest::Handoff`, `GateRequest::Spawn`, `McpServerConfig::trusted` (rendered per driver so the
  CLI does not prompt for Wasl's tools).

## Deviations

- The budget is accounted per sending node (the cost of results it received), not globally.
- `message` is a task of mode `message` (gated like any delegation; its result is ignored).
- The multi-daemon tests run on Linux, macOS and Windows (local endpoints are Unix sockets or named pipes).
- `transfer` is not implemented (a new task mode / node methods later).
