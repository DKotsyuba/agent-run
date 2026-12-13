# Subagents and context usage

Run records the native subagents an agent spawns, together with each
thread's context-window use. Tracking is available for Codex (`codex_v1`)
and for Claude Code roles that opt in to native subagents (`claude_v1`).
Other Claude executions report root context only.

## Claude Code opt-in

Claude Code workers get the native `Agent` tool only when their canonical
role declares `subagents = true` in its front matter (default off):

```toml
+++
revision = "3"
write = true
network = false
allow_external_read_roots = true
skills = []
mcp = []
required_constraints = []
subagents = true
+++
```

The flag is frozen into the resolved role, so a running or resumed agent
keeps the grant it started with, and a resume is refused when the current
role no longer opts in. Research roles refuse the flag, managed Pool roles
keep denying `Agent`, and OpenCode launches ignore it. Each spawn
multiplies token use and quota consumption.

Claude Code runs a root `Agent` call in the background by default: the root
gets an "async agent launched" result at once and a task notification when
the child ends. The child's streamed messages are journaled as its
transcript. Grandchildren (spawned by a child) are not streamed by the
harness: their rows carry status, task, final report and the harness's
reported token total, with `transcript_complete=false`. A live root-level
background child counts as a wait source for the idle health check.

MCP calls from a Claude subagent carry no subagent identity, so the worker
MCP cannot tell them from the root. A subagent's `finish` is still refused:
its own row is running, and the broker refuses `finish` while any spawned
subagent runs.

## What is recorded

Each spawned Codex child thread or Claude `Agent` call gets one row
(`sa-…` id) per execution attempt. A child of a child links to its parent, so the rows form a tree of
up to 16 levels and 256 rows. A row stores:

- label, role, model and effort;
- `history`: `forked` or `fresh` (Codex), `unknown` (Claude);
- `background` (Claude: the child runs in the background);
- status: `pending`, `running`, `idle`, `completed`, `errored`,
  `interrupted`, `shutdown`, `orphaned` or `unknown`, with an optional
  reason (`not_found` and `closed` come from Codex);
- start and finish times, active seconds and turn count;
- the spawn task and the final answer, each up to 64 KiB, with a `complete`
  flag;
- cumulative tokens;
- context samples.

Attribution is closed-world. A thread is counted only when its parent chain
reaches the root thread through rows Run already knows. Unknown or foreign
threads stay anonymous diagnostics and never create rows. Internal `review`
and `compact` threads are recorded as hidden kinds. They are not part of the
default tree or of `subagents.total`.

When the root attempt ends, every row that is still open is closed with
status `orphaned`. The reason says why:

- `root_finished`: the root called `finish`.
- `root_exited`: the root process ended.
- `cancelled`: the run was cancelled.
- `supervisor_lost`: the supervisor was lost.

## Root finish waits for subagents

An explicit-finish root cannot call `finish` while spawned subagents are
still pending or running. The refusal lists them by label and id. It tells
the root to wait for them (or to close or interrupt them when its agent
tools allow it) and then call `finish` again. Nothing is recorded by a
refused finish. Hidden internal threads never block `finish`. A root
process exit or a cancellation still closes the attempt and orphans the
open rows.

## Reading

- `list_agents` / `status`: each execution row adds three objects:
  - `subagents`: total, active, orphaned, max depth, truncated flag and
    combined child usage;
  - `context`: the root's current window use (used, window, percent, free,
    compaction limit, compaction count);
  - `usage_root`: root-only token counts.

  `subagents` is omitted for executions without tracking.
- `subagents <agent_id>` (CLI, MCP and socket): the tree of one execution,
  the latest one unless `--sequence` is given.
  - Items come depth-first, with task, final answer, usage, context and
    transcript row counts.
  - `--include-history` adds context history: up to 512 points per thread,
    with compactions always kept.
  - `--include-hidden` adds review/compact threads.
  - `tracking` is `codex_v1`, `claude_v1` or `unavailable`. With
    `unavailable`, an empty tree does not mean that no subagents were
    spawned.
- `transcript --subagent <id>`: one subagent's journal. `--subagent '*'`
  returns every row, each tagged with `subagent_id`. Without the option only
  root rows are returned. Claude rows nested under a tool call are root
  detail and are excluded too. `transcript_exact` takes the same optional
  `subagent_id`.
- `answer` stays root-only. A subagent never touches the sealed answer.

## Usage totals

Subagent tokens are included in `usage`, `run_stats`, cumulative usage and
quota-facing numbers. `usage_root` keeps the root-only split.
`subagents.usage.complete` is false when any child row has no usage.

- Codex child usage is the native cumulative `tokenUsage.total` of its
  thread.
- Claude child usage sums the input, cache-write, cache-read and output
  tokens of each streamed child message (output counts are those reported
  on the streamed message). A grandchild that is not streamed reports only
  the harness's `total_tokens`. Claude's root `result.usage` excludes
  subagents, so adding them does not double count.

## Context samples

The root and every tracked child record one sample per completed turn and
one per compaction.

- Codex samples use the native last-turn token usage and model window. The
  compaction limit comes from `model_auto_compact_token_limit` when the
  profile config sets it.
- Claude samples count the last top-level assistant message: input, cache
  creation, cache read and output tokens. The window is taken from the
  terminal `result`. A compaction sample takes the pre-compaction size and
  the trigger from `compact_boundary`. A streamed Claude child records one
  sample when it ends, from its last message; its window is unknown.

## Limits and failure

Tracking never fails a run. At the row or depth limit Run records
`subagent_tracking_truncated_v1` and stops adding rows. A Codex child
transcript over 8 MiB or 20 000 rows stops journaling and marks the row
incomplete. Claude child rows are the nested rows Claude Code already
journaled (uncapped, like the root).
If the store refuses a tracking write, tracking is switched off for the rest
of the attempt and `subagent_tracking_disabled_v1` is recorded.

## Retention

Rows, child transcripts and samples belong to the execution. They expire
with it under the normal history retention and are deleted before the
attempt rows. Store schema 49 adds the `subagents` and `context_samples`
tables and `messages.subagent_id`.
