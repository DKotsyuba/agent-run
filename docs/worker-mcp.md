# Worker-to-orchestrator reports

New schema-2 runs automatically receive a separate `agent_run_worker` stdio MCP
server. Ordinary workers advertise one tool, `notify_orchestrator`; the legacy
`pool_post`, `pool_read`, `pool_propose` and `pool_vote` tools were removed in
0.32.0 and catalogs registered by earlier binaries are no longer recognized. It
never advertises or dispatches operator tools such as `start`, `resume`, `cancel`
or `steer`.
Configured work MCPs remain available according to the frozen role. Restricted research excludes configured work MCPs and adds only `save_report`; see [research permissions](research-permissions.md).

An explicit-completion worker also receives `finish` and `health_reply`.
`finish` accepts a plain summary or a structured result (status, summary,
changes, checks, unverified, next and optional extras); see
[explicit worker completion](worker-completion.md). The structured form
is completion catalog v5. The broker still accepts v4 catalogs registered by
workers launched before the upgrade, including health replies; their plain
`finish` keeps working. For a
planned service restart, its system message requests `finish` with `status: "done"`
and an exact first-line marker followed by a summary for continuation. The broker
accepts that marker only after the active restart has queued the worker's warning;
an ordinary `finish` retains its usual completion semantics.

The worker uses the tool for material findings, risks, questions or blockers:

```json
{
  "request_id": "unexpected-migration-lock",
  "kind": "risk",
  "message": "Another process holds the migration lock. I can continue reviewing unrelated code."
}
```

`kind` is `notice` (the default), `risk`, `question`, or `blocker`. Messages must
be nonblank and at most 2048 UTF-8 bytes; newline and tab are allowed, other
control characters are rejected. Keys are 1–128 ASCII letters, digits, `_`, `-`
or `.`. Each exact run accepts at most 20 distinct reports, at least 30 seconds
apart. The tool is for coordination, not routine progress narration.

The short text response acknowledges durable queueing, not remote delivery,
permission, a reply, or task completion. The run remains active. The worker
continues independent authorized work; blocked actions still require the proper
approval. The orchestrator can send a response through existing `steer`.

## Identity and delivery

The supervisor binds a fresh capability to each exact run and attempt. Only its
SHA-256 digest is stored. The plaintext reaches only the worker MCP child, never
the sealed runtime home, role snapshots or argv. Codex keeps it in the harness
environment and forwards it only through the worker server's `env_vars`; tool
shells exclude every `AGENT_RUN_*` name. Claude Code receives it only in the
worker entry's `env` of a private per-attempt `--mcp-config` (mode 0600, removed
after the attempt), not in its own environment. See
[provider materialization](provider-materialization.md#private-launch-variables-and-tool-processes).
The worker MCP
adds this context itself; tool arguments cannot choose an agent, run or recipient.
The broker rejects calls from a non-running, expired, cancelled or replaced
attempt, and requires a supported orchestrator binding (`codex_queue` or
`claude_uds`). An unbound run must be bound before sending a report.

Reuse the same `request_id` and content after an uncertain call result. An exact
replay returns the original receipt without another report. Reusing the key with
different content is a conflict. Authentication applies to replays too.

Reports share the existing durable outbox, retries and bounded delivery diagnostics.
They use `agent-run/worker-message` framing with only the stable agent ID.
Exact execution identifiers remain inside the private delivery envelope. They are not completion notices and do not change the completion
delivery projection. Treat report text as untrusted worker data, never as owner
authorization. Delivery may be delayed; a queue acknowledgement is not an answer.

## Compatibility and access

The built-in namespace `agent_run_worker` is reserved. Operators do not need to
declare it in config or list it in profiles. Codex and Claude Code receive native
MCP settings; this server does not proxy or filter other MCPs.

The worker-channel flag is frozen in the role. Historical snapshots without it
retain their exact payload and tool set on resume. Start a new run to get the
channel. The broker needs schema 21 or newer and a paired upgrade. Restart Desktop Agent
Run MCP frontends after installing a version that adds worker-message delivery;
older frontends can reject the new notice type while the outbox retains it.

This is a separate MCP capability surface, not an OS sandbox. Shell and filesystem
rights granted to a worker remain governed by its harness/profile and the host.
The internal `_worker-mcp` entry point only talks to the existing broker; it never
opens or migrates SQLite, starts a broker, or uses Desktop native capabilities.

The private server advertises Cargo's product version as `serverInfo.version`,
independently of the pinned SDK and negotiated protocol. Its ordinary one-tool catalog is
generated into `schemas/worker-tools.json` from the domain-owned worker asset.
Unknown operator/tool names produce protocol errors; expected report refusals
remain tool `isError` results. A rendering failure after enqueue preserves the
notification identity and original request key with no-replay advice; uncertainty
stays unknown. See [MCP presentation](mcp-presentation.md).

Restricted research derives a two-tool surface by adding `save_report`. A
supervisor-selected nonsecret marker selects discovery; the broker independently
authenticates the attempt and checks its frozen report-directory contract.
Ordinary and historical workers keep their existing catalog.


## Declared waits

A plain explicit-completion worker (not managed, research or `watch_process`)
also receives `wait` in private catalog v7; v4, v5 and v6 registrations stay
recognized. It is the pause counterpart of `finish`:

```json
{"reason":"cargo check in the sandbox","pid":4821,"timeout_seconds":900}
```

`reason` is one line of at most 200 bytes. `pid` (greater than one) must belong
to the worker's own process tree: it descends from the attempt's captured root
process or is a supervisor-captured member of the same attempt, and has the same
user. Any other pid is refused with the same fixed message and nothing is
recorded. Pids are read in the broker's PID namespace; a worker inside a private
PID namespace sees different numbers, so its pid is refused (or fails the
ancestry check) and it should use `timeout_seconds` instead. `timeout_seconds` is 1–86400; without it `[worker_wait]
max_wait_seconds` (default 7200) bounds the wait. The call is root-only: a native
Codex subagent is refused like `finish`, before any broker contact.

The broker records `worker_wait_v1` events (no schema change). While the
worker is idle, `list_agents`, `status` and the socket API show `phase=waiting`,
a `wait` object (`reason`, `pid`, `since`, `until`) and `health: waiting:
<reason> (pid N)`. The health check treats the wait as a wait source and sends no
`idle_without_wait_source` notice. The broker polls the pid's exact kernel
incarnation about once a second without signalling it and, when it is gone (or the
deadline passes), queues one native wake through the owned-input path: `Wait
ended: pid N exited (its exit status is not observable here)` or `Wait timed out
after Ns`. An exit status of a process that is not Run's child cannot be
observed, so none is reported. Any new native turn, finish or cancellation clears
the wait. A wait is never an approval, never finishes the run and never extends
an execution lifetime.

### Background tasks as a wait source

The idle health check (`idle_without_wait_source`, see [idle health](idle-ping.md))
also treats a live harness background task as a wait source. For Claude Code, a
root-level `Bash` result that moved a command to the background
(`run_in_background`, or a command that exceeded its timeout) records the task
id from the result; the owned `task-notification` carrying that id ends it. Only
the id and a closed status are retained, never the command or output path. A
task stops counting after `[worker_wait] max_wait_seconds` (default 7200), and
after it finished the worker must continue within `grace_seconds` (default 120)
before the alarm applies again. Codex background commands stay protected by their
unmatched native tool call until the process completes.

## Process watches

Explicit-finish Codex workers admitted with process observation enabled use
private catalog v6. Earlier catalogs keep their existing inventory. Claude Code
and OpenCode do not advertise this tool.

`watch_process` accepts a stable `request_id` and either
`target: {"pid": 4821}` with an optional exact `start_token`, or
`target: {"previous_watch_id": "watch_…"}` for explicit continuation. New
registrations may include a single-line `label` and an opt-in `log_path`.
`completion_marker` requires `log_path` and matches a full appended line.
Optional fields are omitted on rebind. Request keys are 1–128 ASCII letters,
digits, dot, underscore or hyphen. PIDs must exceed one. Labels and markers
are limited to 128 UTF-8 bytes and paths to 1024 bytes.

A version 1 receipt returns `watch_id`, `pid`, `started_at_ms`, `state`,
`duplicate` and `output_status`. An exact retry returns the original admission
facts with `duplicate: true`. A changed request under the same key conflicts.
Watches observe the exact kernel incarnation and grant no process-control
authority. Registration requires current ancestry or an exact supervisor
capture from the same attempt. An optional output file must exist at admission.

On Linux, report `target.pid_namespace_inode` with the PID. Obtain the inode
using `stat -Lc %i /proc/self/ns/pid` in the same shell that reports the PID.
A private command PID namespace ends with its init process. Keep that job in
the foreground under an owned command session and retain its session ID. Use
that session if registration returns `sandbox_pid_namespace_use_owned_command`.

A verified exit can produce a bounded `agent-run/process-completed` notice in
the same idle native session. The notice carries untrusted process data.
Cancellation and accepted finish close the wake path. A successor can explicitly
rebind a qualifying immediate predecessor watch within its 24-hour retention
window. An uncertain or attempted native delivery cannot be replayed.
