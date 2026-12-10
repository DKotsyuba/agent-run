# Project memory brief

Run gives each Codex and Claude Code worker a compact project memory brief
produced by `agent-memory brief`, so a fresh, resumed or compacted session
starts from the project's recorded facts, decisions and gotchas.

## Source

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

## Why Run's own native input and not Bridge inject

Run already owns every worker's native input: Claude Code stream-json stdin
and the Codex app-server `turn/start`/`turn/steer` exchange, with correlation,
deadlines and the explicit-finish fence. Run's Bridge integration is
delivery-only toward the caller's (orchestrator's) native session: it
addresses `host/transport/namespace/<caller session>` from the completion
binding and has no registration of worker sessions. Bridge-originated input
for a worker (native owner calls of managed Pool bindings) itself ends in Run's same stdin/`turn/start`
writer. Routing the brief through Bridge would therefore add a socket round
trip, credentials and a second ordering domain only to come back to the
writer Run already holds. Appending to input Run already sends also satisfies
"no wake for the brief alone" by construction.

## Events and configuration

Each decision is a `memory_brief_v1` event:

```json
{"version":1,"trigger":"compaction","outcome":"delivered","digest":"0011223344556677","bytes":812}
{"version":1,"trigger":"start","outcome":"skipped","bytes":0,"reason":"timeout"}
{"version":1,"trigger":"compaction","outcome":"pending"}
```

Skip reasons are `disabled`, `empty`, `timeout`, `unavailable`, `failed`,
`malformed` and `duplicate`. The brief text is never stored. Configuration is
the `[memory_brief]` section of [provider configuration](provider-config-v2.md#project-memory-brief);
it is omitted from snapshots at its defaults. Legacy schema-1 launches and
OpenCode workers receive no brief.
