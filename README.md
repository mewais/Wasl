# Wasl

Agent-to-agent orchestration on top of [Wasit](https://github.com/mewais/Wasit): coding-agent
sessions (Claude Code, Codex, OpenCode, Kilo Code) delegate work to each other across machines,
asynchronously, with human approval on handoffs. The authoritative design is §5 of the Wasit
architecture document (`ARCHITECTURE.md` in the Wasit repo); [ARCHITECTURE.md](ARCHITECTURE.md)
here describes how this repo implements it.

## Crates

| Crate | Role |
|---|---|
| `wasl-proto` | Wire types and `wasl.*` method/topic names: agents, peers, topology (incl. `paused`), tasks, results, handoff decisions. `ts` feature → TypeScript (ts-rs). |
| `wasl-daemon` | The machine daemon core: layout, instance lock and lifecycle, the session runtime and Wasl node behind one endpoint, admission, and the `DaemonPart` seam that a product's build adds its parts through. A binary runs it with `run(DaemonBuild)`. |
| `wasl-node` | The embeddable node (one per host daemon): live topology, durable task engine, handoff gates, spawn requests (through a supervisor's `SpawnAuthority`), delivery, relay routing, safety limits, events. Serves `wasl.*` as a `wasit_control::Service`. |
| `wasl-mcp` | The stdio MCP server an agent CLI launches (`list_peers`, `delegate`, `task_status`, `task_wait`, `task_cancel`, `consult`, `message`, `spawn_agent`, `dismiss_agent`); a thin client of the local daemon. `mcp_server_config()` produces the `AgentConfig` item that injects it. |
| `wasl-audit` | Audit trail (JSON lines). |
| `wasl` | Standalone binary: the `wasl-daemon` core with no parts. Commands: `serve`, `bridge`, `stop`, `identity`, `mcp`, `shim`, and the standalone ones (`pair`, `peer`, `connect`, `session`, `gates`, `reload`). |

## Standalone Wasl (without Marsad)

One daemon per machine; every command below starts it when none runs (`--root <dir>` and
`--run-dir <dir>` choose another layout: `--root` is the data root, default `~/.wasl`, with the
machine's files under `<root>/machines/<key>/`; `--run-dir` the machine-local directory for
sockets and locks).

### 1. Pair the hosts

```sh
wasl pair me@b.example            # on A: one ssh login to B (it may ask for a password)
```

`pair` logs in once with your own ssh setup, runs `wasl peer authorize --from A` on B, and
exchanges one JSON line each way: B's host id, A's new per-pair key (B adds it to its
`authorized_keys`, restricted to the Wasl peer bridge for A), B's ssh host keys (A pins them).
Then it adds `[peers.B]` to A's `wasl.toml` (if the file has no block for B; comments and the
rest of the file are kept) and reloads, and test-dials the link. Options: `--port`,
`--identity`, `--option K=V` (repeatable) for the login, `--program P` (Wasl's name on B,
default `wasl`), `--remote-flag W` (repeatable; appended to B's command, e.g. its `--root`).
Pair each direction that delegates. A host that needs a second factor or a password on every
login: `wasl connect B` signs in on your terminal (a shared ssh connection) and the waiting link
rides it.

### 2. Describe the work in `wasl.toml`

`~/.wasl/wasl.toml` (or `<root>/wasl.toml`); it must be readable by you only (`chmod 600`).
Unknown keys are errors, reported as `<file>:<line>: <message>`.

```toml
host_id = "A"                 # names this node on its first start only

[peers.B]                     # how A reaches B (written by `wasl pair`)
address = "b.example"
user = "me"
program = "wasl"
# command = ["ssh", "-J", "gw", "b"]   # or your own connection (instead of address)

[launch.worker]               # workers other hosts may ask THIS host to start
driver = "claude"
cwd = "~/src/project"
allow_from = ["B"]            # which hosts may use it

[[workstream]]
name = "review"               # id `file:review`
agents = { lead = "lead", rev = "B/abcdefghijkl" }  # local session name/id, external name, or host/session
edges = [{ from = "lead", to = "rev", policy = "ask" }]   # ask | always_allow | deny
spawn = { policy = "ask", hosts = ["B"] }                  # spawn workers here and on B
limits = { max_depth = 4, default_deadline_secs = 1800 }
```

Each host applies only its own file: **copy each `[[workstream]]` block to every host that has
one of its agents** (the receiving host checks the edge too, and its refusal names the
workstream). Workers spawned on another host need no copy. Nothing watches the file: run
`wasl reload` after editing it (it prints what changed; a file that does not read is refused,
exit 1, and nothing is applied). A connection set by hand with `wasl peer set-connection` is
kept across reloads.

### 3. Agents

* **Your own CLI as the lead** (an *external* agent): add the MCP server
  `wasl mcp --name lead` to it. It can list peers, delegate, message and spawn; nothing can
  prompt it, so nobody can delegate to it.
* **Managed workers**: `wasl session new --driver claude --name rev [--cwd …]`, or
  `wasl session adopt --resume <conversation id> --driver claude --name rev` to turn a
  conversation you started by hand into one. They work on what is delegated to them.

### 4. Approvals

`wasl gates` lists every pending handoff and spawn (`gate <n> <kind> <from> -> <to>: …
[choices]`) and takes answers as `<n> <choice> [text]`. Without it, approvals go to the
agent's MCP client: an elicitation prompt where the client supports it, else they are denied.
**Kilo** asks before each tool call instead; let that prompt be the approval:

```json
{
  "mcp": {
    "wasl": {
      "type": "local",
      "command": ["wasl", "mcp", "--name", "lead", "--approval", "tool-permission"]
    }
  },
  "permission": { "wasl_*": "ask" }
}
```

Other commands: `wasl peer status [B] [--watch]`, `wasl peer test B [-- <argv>]`,
`wasl peer set-connection B -- <argv…>` / `--clear`, `wasl stop`.

## Development

Wasit is a git dependency (branch `claude/awesome-euler-r7x45r`). To build against a sibling
checkout, create an untracked `.cargo/config.toml`:

```toml
[patch."https://github.com/mewais/Wasit"]
wasit-core = { path = "../Wasit/crates/wasit-core" }
wasit-control = { path = "../Wasit/crates/wasit-control" }
wasit-runtime = { path = "../Wasit/crates/wasit-runtime" }
wasit-shim = { path = "../Wasit/crates/wasit-shim" }
wasit-fake-cli = { path = "../Wasit/crates/wasit-fake-cli" }
wasit-claude = { path = "../Wasit/crates/wasit-claude" }
wasit-codex = { path = "../Wasit/crates/wasit-codex" }
wasit-opencode = { path = "../Wasit/crates/wasit-opencode" }
```

This works with cargo's `[patch]`-in-config support (cargo still fetches the git source once to
resolve). Optionally add `[build] target-dir = "../Wasit/target"` to share build artifacts.

```sh
cargo build --workspace --all-targets
cargo test --workspace            # real daemons + fake CLI, on all platforms
WASL_LIVE=1 cargo test -p wasl --test live -- --ignored --nocapture   # real CLIs
```
