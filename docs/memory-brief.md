# Project memory brief

Run gives each Codex and Claude Code worker a compact project memory brief
produced by `agent-memory brief`, so a fresh, resumed or compacted session
starts from the project's recorded facts, decisions and gotchas.

`[memory_brief] delivery` selects who delivers it:

- `bridge`: Agent Bridge delivers it; see [Bridge delivery](#bridge-delivery).
- `run` (default, **legacy**): Run appends the brief to the worker's input, as
  described under [Source](#source) and
  [Triggers and delivery](#triggers-and-delivery). **No new run uses it**: a new
  execution needs `delivery.bridge.worker_input = "bridge"`, and configuration
  with that setting and a Run-delivered brief is refused. A lineage launched with
  `run` cannot be continued; the refusal asks for a new run that references the
  previous agent id. Only an execution already on a direct route still gets it.

So every new run needs `delivery = "bridge"` or `enabled = false`; see
[Instructions through Bridge](architecture.md#instructions-through-bridge).

## Source

This section and the next describe the legacy `run` path.

```text
<binary> brief --cwd <worker workdir> --budget <budget_bytes>
```

The output is plain text whose first line contains `digest <16 hex>`; empty
output with exit 0 means there is no workspace or no notes. The supervisor
runs the tool as its own service user (for a system route that is the worker's
user), with a cleared environment (`HOME`, `USER`, `LOGNAME`, `PATH`, `LANG`,
`LC_ALL`, `XDG_*` directories and `AGENT_MEMORY_*` are passed through), null
stdin/stderr, its own process group and the configured timeout. The child is
spawned through the supervisor's registered spawn path; on timeout the group
is killed. Output over twice the budget plus 1 KiB, non-UTF-8 output or a
missing digest is refused. None of this can fail the run.

## Triggers and delivery

| Trigger | When | Delivery |
|---|---|---|
| `start` | fresh native session | appended to the initial input |
| `resume` | explicit resume or automatic continuation | appended to the initial input |
| `compaction` | Claude Code `system/compact_boundary` (main session); Codex `item/completed` with a `contextCompaction` item or `thread/compacted` for the worker's thread | appended to the next steering or wake turn Run sends to that session |

The block is

```text
--- Project memory brief (from agent-memory) ---
<brief>
--- End of project memory brief ---
```

separated from the preceding text by a blank line. The initial brief is
fetched before the engine is spawned. The Claude initial-turn proof still
validates the admitted task first and then hashes the exact single text block
sent; the Codex proof already hashes the exact `turn/start` text.

A compaction only marks the brief pending: it never starts a turn, so an idle
worker is not woken for it. The next Run-sent turn (an operator steer, a
native completion wake, a `wait` wake or a process-watch notice) carries it.
Several boundaries before that turn inject once. Inputs from an external
native owner (owner v1/v2 calls) are forwarded unchanged, because their bytes
belong to the owner's authenticated payload; the brief stays pending for the
next Run-owned turn. Journaled user messages keep the original steering text.

Within an attempt the same digest is not resent, except after a compaction,
because the model lost the earlier copy. A new attempt starts with fresh state.

## Bridge delivery

`delivery = "bridge"` hands the brief to Agent Bridge. The Bridge
`SessionStart` hook of the worker pulls it from the Agent Memory producer,
and Bridge returns it as hook context. Run renders the hook, records the
delegation and does nothing else: it never runs the brief tool, never appends
a brief to any input and has no fallback when Bridge, its hook or Memory
fails. `budget_bytes`, `binary` and `timeout_ms` do not apply; Bridge and the
producer own the limits.

Run appends `--pull-gen <pull_generation>` to the harness's `SessionStart`
Bridge hook and to no other hook. Every configured Codex and Claude Code
harness must have exactly one `SessionStart` hook of this form, without a
matcher:

```toml
[[harnesses.codex.hooks]]
event = "SessionStart"
command = ["/opt/agent-bridge/current/bin/bridge-hook", "<channel socket>", "codex"]
```

Before each start or resume of a Bridge lineage the supervisor checks that the
hook binary supports `--pull-gen` (Agent Bridge 0.11.0 or newer). An older
hook silently ignores the option, so the launch is refused with a clear error
instead of running without a brief.

Both harnesses fire `SessionStart` for a start, a resume and a compaction and
put its context before the next model request. After a compaction in the middle
of a turn the brief is therefore back in that same turn, earlier than on the
Run path.

### Switching

1. **Shadow.** Keep `delivery = "run"`, set `pull_generation` to a generation
   Bridge lists as shadow and restart the broker. Run still delivers; the
   Bridge plan only records item digests to compare with the `digest` and
   `bytes` of Run's events. Run does not check hook support in this mode.
2. **Deliver.** Activate a **new** generation as deliver in Bridge first, then
   set `delivery = "bridge"` with that generation.

Shadow mode needs runs under `delivery = "run"`, which no longer start, so a
new deployment activates a deliver generation directly.

Never move a generation from shadow to deliver: lineages started in shadow
keep its number and Run's own delivery, so they would get two briefs. Run
cannot see which list a generation is on; a generation Bridge does not know, or
knows only as shadow, delivers nothing.

The delivery choice, the generation and the rendered hook are frozen with the
lineage's provider configuration and native home. Resumes and automatic
continuations keep them after the current configuration changes. A lineage from
before the switch is not resumed: start a new run.
Releases up to 0.40.0 know neither `delivery` nor `pull_generation`. Admission
therefore keeps both out of the stored launch identity, in one
`memory_brief_setting` event, so those releases still read such executions. They
refuse a configuration file that contains either key, and they refuse to start a
continuation of a lineage launched with either (`provider configuration changed
since admission`): its sealed home names a configuration they cannot express.

### Managed Pool and research launches

Managed Pool launches and research roles drop the operator's harness hooks.
Whenever a generation is configured, shadow or deliver, their homes keep one
exception: this `SessionStart` Bridge hook. Nothing else changes for them: no
other hook, plugin or tool. A managed launch requires the hook binary to match
`bridge_hook_sha256`; a Codex research launch also requires the native
`hooks/list` to show no other active hook before its thread starts (see
[research permissions](research-permissions.md#supported-harness-and-native-enforcement)).

The hook registers the session with Bridge, and Bridge may answer with items
of every Pull producer configured for that generation, not only Memory. The
session gets no Bridge tool and no hook that proves a caller, so it cannot
send messages. A research session has no inbound message route either: Claude
Code opens no inbox under `--restricted`, and a Linux Codex research home has
no socket or owner Bridge could use. On other platforms Bridge can queue
messages into a registered Codex thread, so there Codex research homes never
carry the hook: a shadow generation is left out, and `bridge` delivery refuses
the launch.

A launch that would get no brief because it lacks a usable hook is refused
before its engine starts. `enabled = false` turns the brief off for every
launch. OpenCode workers receive no brief on either path.

Managed homes render this hook with a 10 second timeout, so that a hanging
hook ends inside the 30 second managed preflight, MCP servers included. Other
hooks, and this hook in ordinary and research homes, keep 600 seconds.

### A hook that does not run

A hook that is rendered but does not do its part is recorded as a
`memory_brief_v1` event with outcome `failed`; the worker continues and the
brief is not delivered another way. Two cases are detected:

- `hook_failed`, managed Claude launches: the `SessionStart` hook exited
  non-zero or reported an outcome other than `success`, sent no hook frame, or
  started without a response. A response that follows `system/init` decides
  the outcome; one still missing when the run ends is a failure. The event is
  also recorded when the launch is refused while the hook is unanswered. Before
  `system/init`, a second hook or a response that does not match the started
  one refuses the launch. Later hooks, such as the one after a compaction, are
  expected: a failed response is recorded with trigger `compaction` (or the
  launch's own trigger), and one that never responds is not detected.
- `hooks_disabled`, ordinary Codex workers: the effective native configuration,
  for example the checkout's `.codex/config.toml`, turns `features.hooks` off.
  Every ordinary home that carries the hook is checked, with or without
  plugins.

`delivery` in the event names who delivers the brief. Under `run` delivery
(shadow) Run still appends it, and the event only says that Bridge's shadow
plan did not get its hook. Other launch kinds do not report a failed hook.

## Events and configuration

Each decision is a `memory_brief_v1` event:

```json
{"version":1,"delivery":"run","trigger":"compaction","outcome":"delivered","digest":"0011223344556677","bytes":812}
{"version":1,"delivery":"run","trigger":"start","outcome":"skipped","bytes":0,"reason":"timeout"}
{"version":1,"delivery":"run","trigger":"compaction","outcome":"pending","bytes":0}
{"version":1,"delivery":"bridge","trigger":"resume","outcome":"delegated","bytes":0,"pull_generation":8}
{"version":1,"delivery":"bridge","trigger":"start","outcome":"failed","bytes":0,"reason":"hook_failed","pull_generation":8}
```

`delivery` names the frozen path and `pull_generation` appears when one is
rendered. `delegated` says that Run left the brief to Bridge, not that Bridge
delivered it; the delivery evidence is Bridge's `pull_result` log.

Skip reasons are `disabled`, `empty`, `timeout`, `unavailable`, `failed`,
`malformed` and `duplicate`. The brief text is never stored. Configuration is
the `[memory_brief]` section of [provider configuration](provider-config-v2.md#project-memory-brief);
it is omitted from snapshots at its defaults. Legacy schema-1 launches and
OpenCode workers receive no brief.
