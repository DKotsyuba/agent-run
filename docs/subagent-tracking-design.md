# Subagent tracking and context-window usage

Status: phases P1, P2 and P3 (Claude opt-in) ship in 0.39.6 (schema 49;
the unreleased 0.39.1 branch was rebased onto 0.39.5 and its writer ops
renumbered to 143/144 because 141/142 belong to the `wait` tool). P4 (Hub tab)
and P5 are open; the Hub read contract is in `docs/api.md` ("Hub read
contract"). Deviations from the text below:

- Root `finish` is refused while spawned subagents are pending or running
  (owner answer to Q1; this replaces D7's accept-and-orphan for `finish`).
- Subagent tokens are counted in `usage`/`run_stats` (owner answer to Q2),
  and `usage_root` keeps the root-only split.
- Rows are closed by SQL triggers on `attempts.finished_at` and on the
  terminal agent status, not by a `subagent_close_open` writer op.
- P3: the opt-in is the canonical role field `subagents = true`, frozen into
  the resolved role payload (omitted when false). Tracking turns on when the
  session's `system/init` tool list offers `Agent`/`Task` (`claude_v1`).
- P3: no `_meta` finish refusal for Claude. The §10.2 probe showed subagent
  MCP calls carry only `claudecode/toolUseId` (no `claudecode/agentId`), so
  root and subagent calls are indistinguishable there. A subagent's `finish`
  is refused anyway because its own row is `running`.
- P3: Codex `thread/turns/list` backfill is not implemented.

§10.2 probe result (Claude Code 2.1.322, 2026-12-11, haiku, ≈$0.004; fixture
`crates/agent-run-core/tests/fixtures/claude_subagents_probe.ndjson`): the
init tool list names `Agent` as `Task`; a root `Agent` call runs in the
background (`tool_result` is an async-launch notice, `tool_use_result.isAsync`)
and ends with `system/task_notification {task_id, tool_use_id, status,
summary, usage.total_tokens}`; `system/task_started` carries `tool_use_id`,
`is_backgrounded`, `spawn_depth`, `parent_task_id` and `prompt`; child frames
carry `parent_tool_use_id` and `agent_id`; grandchild frames are not streamed
(system frames only, synchronous hand-back in the child's `tool_result`);
`result.usage` is root-only while `modelUsage`/`total_cost_usd` are
session-wide; the root got a new turn (second `result` with
`origin.kind=task-notification`) when the background child finished.

The Codex notification shapes come from source knowledge and fixtures. The
§10.1 live probe stays owner-excluded. This document originally proposed the
design on 2026-12-10 against 0.38.7 (schema 48).

## 1. Goals and decisions at a glance

| # | Decision |
|---|---|
| D1 | A new `subagents` table holds one row per native subagent, keyed by **(attempt_id, native_ref)**. `native_ref` is the Codex `threadId`, Claude `tool_use_id` or OpenCode child session id. `parent_subagent_id` (NULL means the root agent) gives a tree of any depth. |
| D2 | Attribution is closed-world. An event becomes subagent evidence only when its native parent chain reaches the attempt's root thread through already registered rows. Anything else stays on today's sanitized `record_native_event` path, so unknown or foreign threads cannot create rows. |
| D3 | Subagent transcripts go into the existing `messages` journal, with the same redaction, under a new `messages.subagent_id` column. Default `transcript` output and task metrics exclude these rows. There is no second transcript store. |
| D4 | A new public read tool `subagents` sits in the shared dispatcher table (CLI/MCP/socket parity). `list_agents`/`status` gain additive `subagents` (summary) and `context` (current window use) objects. `transcript`/`transcript_exact` gain an optional `subagent_id` selector. `answer` is unchanged, so a subagent never touches the sealed answer proof. |
| D5 | A new `context_samples` table records context-window history: one row per completed turn plus one per compaction, for the root and for each subagent. |
| D6 | Retention follows the owning execution. Subagent rows, their messages and their samples expire with the execution's agent row under the existing 14-day / 100-session rules and are deleted before `attempts`/`agents`. |
| D7 | Root `finish` is **not** blocked by running subagents. When the attempt closes, any non-terminal subagent is marked `orphaned` (reason `root_finished`, `root_exited`, `cancelled` or `supervisor_lost`) and the completion notice says how many. 0.38.7's refusal of subagent `finish` stays, and each refusal is now attributed to the calling subagent row. |
| D8 | Claude Code lacks Agent/Task **because of Run's policy, not the harness**. Run passes a closed `--tools` allowlist (`crates/agent-run-core/src/stream.rs:104`) that never includes `Agent`, and the managed role also denies it explicitly (`CLAUDE_DISALLOWED_TOOLS = "Bash,Agent,Task,Skill"`, `crates/agent-run-adapters/src/managed_role.rs:829`). Enabling it becomes a per-profile opt-in (`subagents = true`), gated on the probe in §10.2. |
| D9 | Codex `review`/`compact` internal threads are recorded with `kind` but hidden from the default Hub tree. Only `spawn` children count toward `subagents.total`. |

## 2. Current state (0.38.7)

- **Codex** (`crates/agent-run-core/src/codex.rs:1874`): every notification whose
  `threadId` differs from the root `tid` goes to `record_native_event`. That
  writes a sanitized `events` row with text, arguments and command fields
  replaced by `<omitted>`. Subagent thread starts, items, turns and token usage
  are therefore stored as anonymous diagnostics: there are no rows, no tree,
  no transcript and no usage. `thread/tokenUsage/updated` is read only for
  the root thread, and only `tokenUsage.total` is kept (`codex.rs:2220`), so
  `last` and `modelContextWindow` are discarded. `tool_name` already maps
  `collabAgentToolCall` to its tool name, so spawn calls show up in tool
  counts.
- **Worker MCP** (`crates/agent-run/src/transport/worker_mcp.rs:436`): `finish`
  from a thread whose `_meta["x-codex-turn-metadata"]` carries
  `parent_thread_id` or `subagent_kind` is refused before any broker write.
  Other worker tools called from subagent threads (`notify_orchestrator`,
  `watch_process`) are attributed to the root.
- **Claude Code** (`stream.rs:1608`): frames with a non-null
  `parent_tool_use_id` are already journaled with `messages.parent_tool_ref`
  (schema 47), and task metrics exclude them. With today's tool policy such
  frames never occur. The adapter whitelists the `SubagentStart`/`SubagentStop`
  hook names but installs no Run-owned hooks. Only the terminal `result` usage
  is kept (`runtime_result_usage`). Per-message `usage` and
  `compact_boundary` frames are not interpreted.
- **OpenCode**: role permissions start from `{"action":"*","effect":"deny"}`
  and never allow `task`, so subagents cannot occur.
- **Usage**: `run_stats` holds one latest cumulative row per execution, for
  the root thread only. Subagent tokens are currently **missing** from Codex
  execution totals.

## 3. Native facts used

Codex app-server v2, verified against the `rust-v0.167.1` source
(`codex-rs/app-server-protocol/src/protocol/v2`):

| Fact | Source |
|---|---|
| `thread/started {thread}`: `Thread.parentThreadId` (subagents only), `forkedFromId` (history was forked), `model`, `reasoningEffort`, `agentNickname`, `agentRole`, `source` (`SessionSource`, which includes the sub-agent kinds), `createdAt`, `path` (rollout, unstable) | `thread_data.rs` `Thread` |
| `item/*` `collabAgentToolCall {id, tool: spawnAgent\|sendInput\|resumeAgent\|wait\|closeAgent\|sendMessage\|followupTask\|interruptAgent\|listAgents, status, senderThreadId, receiverThreadIds, prompt, model, reasoningEffort, agentsStates{threadId:{status,message}}}` | `item.rs:437` |
| `subAgentActivity {kind: started\|interacted\|interrupted\|completed, agentThreadId, agentPath, model, reasoningEffort}` (resolved model/effort at creation) | `item.rs:460` |
| `CollabAgentStatus`: `pendingInit, running, interrupted, completed, errored, shutdown, notFound` | `item.rs:1351` |
| `thread/tokenUsage/updated {threadId, turnId, tokenUsage{total, last, modelContextWindow?}}` | `thread.rs:2005,2045` |
| `thread/compacted {threadId, turnId}` and the `contextCompaction` item | `common.rs:2089`, `item.rs:493` |
| `config/read` → `modelContextWindow`, `modelAutoCompactTokenLimit` | `config.rs:285` |
| `thread/read` / `thread/turns/list` (history backfill) | `common.rs:880,891` |

Gaps:

- `fork_turns` (`all|none|N`) is a tool argument and appears in no
  notification. The `fork_turns` column below is therefore only populated
  from raw spawn arguments **if** Codex ever exposes them. Otherwise it stays
  NULL, and `history` is `forked` when `forkedFromId` is present and `fresh`
  when it is absent. **[PROBE]** Whether `fork_turns=all` sets `forkedFromId`
  and `none` leaves it null.
- **[PROBE]** Whether the app-server forwards *all* subagent-thread item
  notifications to the root's connection. The owner observed `threadId`-tagged
  `item/started`, `thread/started`, `turn/completed` and `tokenUsage`. Item
  deltas and `item/completed` for agent messages must be confirmed.
- **[PROBE]** Whether a parent idle at a child's completion gets a native
  `turn/started` on the root thread. If it does, today's wake path
  (`codex.rs:1959`) already admits it.

Claude Code (all **[PROBE]**, using the version installed for Run): the tool
name is `Agent` (with the legacy alias `Task`) and its input is
`{description, prompt, subagent_type, model?}`. Subagent assistant and user
frames carry `parent_tool_use_id = <Agent tool_use id>`. The final
`tool_result` carries the subagent's answer and a usage summary
(`totalTokens`, `totalDurationMs`, `totalToolUseCount`, `agentId`). Newer
versions emit `system` `task_started`/`task_progress`/`task_notification`
frames for background agents. MCP `tools/call` from a subagent carries
`_meta["claudecode/agentId"]` (and `claudecode/toolUseId`). Root assistant
messages carry `usage{input_tokens, cache_creation_input_tokens,
cache_read_input_tokens, output_tokens}`. The `result` frame's
`modelUsage[model].contextWindow` gives the window. `system/compact_boundary`
carries `compact_metadata{trigger, pre_tokens}`.

## 4. Data model — migration `049_subagents.sql`

Schema 48 → 49. This needs the current-schema update, the
`STORE_SCHEMA_VERSION` bump, a version bump and a historical migration test
(AGENTS.md invariant). The migration is additive, and historical executions
read as "tracking unavailable".

```sql
CREATE TABLE subagents (
  id TEXT PRIMARY KEY,                         -- opaque 'sa-<uuid>', public handle
  agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,   -- execution
  attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  harness TEXT NOT NULL CHECK (harness IN ('codex','claude','opencode')),
  native_ref TEXT NOT NULL CHECK (length(native_ref) BETWEEN 1 AND 128),
  parent_subagent_id TEXT REFERENCES subagents(id) ON DELETE CASCADE, -- NULL = root
  depth INTEGER NOT NULL CHECK (depth BETWEEN 1 AND 16),
  kind TEXT NOT NULL CHECK (kind IN ('spawn','review','compact','other')),
  spawn_ref TEXT,                 -- parent's native tool-call id (collab item / tool_use id)
  label TEXT CHECK (label IS NULL OR length(label) <= 128),  -- nickname / subagent_type / description
  role TEXT CHECK (role IS NULL OR length(role) <= 128),
  model TEXT, effort TEXT,
  history TEXT NOT NULL DEFAULT 'unknown' CHECK (history IN ('fresh','forked','unknown')),
  fork_turns TEXT CHECK (fork_turns IS NULL OR length(fork_turns) <= 16),
  background INTEGER CHECK (background IN (0,1)),       -- Claude run_in_background
  task TEXT CHECK (task IS NULL OR length(CAST(task AS BLOB)) <= 65536), -- redacted
  task_complete INTEGER CHECK (task_complete IN (0,1)),
  status TEXT NOT NULL CHECK (status IN
    ('pending','running','idle','completed','errored','interrupted','shutdown','orphaned','unknown')),
  status_reason TEXT CHECK (status_reason IS NULL OR status_reason IN
    ('root_finished','root_exited','cancelled','supervisor_lost','not_found','closed')),
  terminal INTEGER NOT NULL DEFAULT 0 CHECK (terminal IN (0,1)),
  started_at REAL NOT NULL,
  last_activity_at REAL NOT NULL,
  finished_at REAL,
  active_seconds REAL,            -- sum of observed turn durations
  turn_count INTEGER NOT NULL DEFAULT 0,
  final_answer TEXT CHECK (final_answer IS NULL OR length(CAST(final_answer AS BLOB)) <= 65536),
  final_answer_complete INTEGER CHECK (final_answer_complete IN (0,1)),
  input_tokens INTEGER, output_tokens INTEGER, cache_read_tokens INTEGER,
  cache_write_tokens INTEGER, reasoning_tokens INTEGER, total_tokens INTEGER,
  usage_source TEXT NOT NULL DEFAULT 'none'
    CHECK (usage_source IN ('token_usage_updated','claude_tool_result','none')),
  transcript_complete INTEGER CHECK (transcript_complete IN (0,1)),
  updated_at REAL NOT NULL,
  UNIQUE (attempt_id, native_ref),
  CHECK ((terminal = 1) = (finished_at IS NOT NULL))
);
CREATE INDEX subagents_agent ON subagents(agent_id, started_at);
CREATE INDEX subagents_open ON subagents(attempt_id) WHERE terminal = 0;

CREATE TABLE context_samples (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  subagent_id TEXT REFERENCES subagents(id) ON DELETE CASCADE,  -- NULL = root thread
  at REAL NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('turn','compaction')),
  used_tokens INTEGER CHECK (used_tokens >= 0),
  window_tokens INTEGER CHECK (window_tokens > 0),
  compact_limit_tokens INTEGER,
  pre_compaction_tokens INTEGER,
  trigger TEXT CHECK (trigger IS NULL OR trigger IN ('auto','manual')),
  source TEXT NOT NULL CHECK (source IN
    ('codex_token_usage','codex_compacted','claude_message_usage','claude_compact_boundary'))
);
CREATE INDEX context_samples_thread ON context_samples(attempt_id, subagent_id, seq);

ALTER TABLE messages ADD COLUMN subagent_id TEXT;   -- no FK; see retention order
CREATE INDEX messages_subagent ON messages(subagent_id, seq) WHERE subagent_id IS NOT NULL;
```

Notes:

- `agent_id` is the **execution** row, following existing practice. A resume
  is a new execution and attempt, so subagents never span executions. When a
  resumed Codex root resumes an old child (`resumeAgent`), the result is a
  new row (new attempt, same `native_ref`). The read API links the two
  rows with `continues_subagent_id`, computed by matching `native_ref` within
  the lineage, so native ids are never exposed.
- Status is not monotone for Codex. A `completed` child can be re-tasked
  (`sendInput`/`followupTask`) and return to `running`. `terminal=1` only
  for `shutdown`, `errored`, `orphaned` or `unknown` at attempt close.
  `completed` means "its last turn completed". The tree shows it as done,
  but the row stays open until the attempt closes.
- The context window's **current** value is the newest `context_samples` row
  for (attempt, subagent). No denormalized copy exists, and the index keeps
  the lookup O(log n).
- Writes go through new typed writer operations on the sole writer
  (`subagent_upsert`, `subagent_close_open`, `context_sample`), with new wire
  ids and receipts per the sqlite-contention contract. Only the supervisor's
  authenticated producer lane may submit them. There is no SQL or closure
  input.

## 5. Ingestion per harness

### 5.1 Codex (`agent-run-core::codex`, new `codex/subagents.rs`)

A `SubagentTracker` owned by the event loop runs **before** the foreign-thread
branch at `codex.rs:1874`:

```text
known: map native threadId -> (subagent_id, depth)   // root tid = depth 0
thread/started  t.parentThreadId ∈ known  && depth+1 ≤ 16 && count < 256
                -> register row (kind from source, model/effort/nickname/role,
                   history = forkedFromId ? forked : fresh, status running)
                t.parentThreadId ∉ known -> unattributed (today's path), count diag
item/started|completed collabAgentToolCall(spawnAgent) from known sender
                -> remember spawn_ref, prompt (task), requested model/effort
                   keyed by receiverThreadIds (may arrive before or after thread/started;
                   pending map bounded to 256 entries, dropped at attempt close)
item/*  subAgentActivity -> resolved model/effort; interrupted/completed status hints
item/completed agentsStates{tid:{status,message}} -> status; message = final answer candidate
events with threadId ∈ known (≠ root):
   item/agentMessage/delta, item/completed(agentMessage|commandExecution|mcpToolCall|…)
                -> journal into messages with subagent_id (same redaction & tool_name)
   turn/started  -> status running, turn start time
   turn/completed-> status completed|errored|interrupted, turn_count++, active_seconds,
                    final_answer = last agentMessage text of that turn
   thread/tokenUsage/updated -> usage totals from tokenUsage.total;
                    pending context sample from tokenUsage.last + modelContextWindow
   thread/compacted -> context sample kind=compaction
   thread/status/changed, thread/closed -> idle/shutdown
```

The **root** thread also gains context tracking. The existing
`thread/tokenUsage/updated` arm keeps `total` for `run_stats` as today and
additionally keeps `last` and `modelContextWindow`. Each `turn/completed` of a
thread writes exactly one `context_samples` row from that thread's last
observed usage. Intermediate `tokenUsage` updates are held in memory, so the
row count is about the number of turns. `compact_limit_tokens` is read from
the `config/read` response Run already performs where available.

`used_tokens = last.inputTokens + last.outputTokens`, which equals
`last.totalTokens` when present. Codex's `inputTokens` already includes
cached input. Codex's TUI subtracts a fixed baseline when it shows "% left";
Run reports raw values, and Hub labels them "used of window".
**[PROBE]** Confirm that `last.totalTokens` matches what Codex uses for
auto-compaction.

The worker MCP's existing `_meta` parse is extended to return the calling
`thread_id`. A refused subagent `finish` writes a fixed
`subagent_finish_refused` event with the resolved `subagent_id` (no payload).
Other worker tools attach `subagent_id` to their receipts when it resolves.

### 5.2 Claude Code (`agent-run-core::stream`)

This applies only after D8's opt-in.

- Root `assistant` frames (`parent_tool_use_id == null`) feed a context
  sample at each terminal `result`: `used_tokens = input + cache_creation +
  cache_read + output` of the **last** root assistant message. The window
  comes from `result.modelUsage[model].contextWindow`, falling back to a
  per-model table in `agent-run-adapters` and then NULL. A
  `system/compact_boundary` frame writes a compaction sample with
  `pre_compaction_tokens`.
- A root `tool_use` named `Agent`/`Task` registers a row: `native_ref = tool_use id`,
  `label = subagent_type` (or `description`), `task = prompt`, `model` from
  input or inherited, `background` from `run_in_background`. Frames with
  `parent_tool_use_id = id` are journaled with both `parent_tool_ref`
  (existing) and `subagent_id`. Their `usage` feeds the subagent's context
  samples. The matching `tool_result` sets `final_answer`, status
  `completed`/`errored`, and usage from the result's usage summary
  (`usage_source = claude_tool_result`).
- Nesting: if a subagent frame contains an `Agent` tool_use, the child gets
  `parent_subagent_id` = that subagent. **[PROBE]** Whether nested spawning
  is possible; the model supports it either way.
- Background agents: `task_*` system frames update status. Their
  notifications already pass the owned-session replay contract
  (`stream.rs:395`). Tracking adds no task authority.
- Finish refusal: `native_subagent()` additionally treats a non-empty
  `_meta["claudecode/agentId"]` as a subagent call **only if** the probe shows
  that root calls carry no agentId (or a distinguishable one). Otherwise the
  opt-in stays disabled for explicit-finish runs.

### 5.3 OpenCode

There is no tracking in phase 1–4, because the `task` permission is denied.
Later work: allow `task` per profile opt-in and track child sessions
(`parentID`) through the Bridge native-context store. The same table applies
with `harness='opencode'`.

### 5.4 Limits (fail-safe, never fail the run)

Per attempt: at most 256 subagent rows and depth ≤ 16. Each subagent's
journal is capped at 8 MiB of content or 20,000 rows; at the cap,
`transcript_complete=0` and further deltas are dropped (counts kept). Task
and final answer are capped at 64 KiB each, truncated on a UTF-8 boundary
with `*_complete=0`. Over the row limit, `subagents.truncated=true` and
events fall back to the sanitized diagnostic path. A tracking error (for
example, a writer refusal) logs a fixed reason and disables tracking for that
attempt. It never fails native execution or blocks the root's finish.

## 6. Transcript storage, retention and archive

- **Storage**: live journal in `messages` (D3). Messages, events and
  answers keep their existing `process.redact` / stream-redactor pass. The
  native Codex rollout files of child threads stay inside the generated
  runtime home, which already holds the root's rollout, and are sealed
  with native history as today. No extra copy is made.
- **Backfill (phase 3)**: when a subagent completes with
  `transcript_complete=0` because of missing notifications (not the cap), the
  supervisor may call `thread/turns/list {threadId}` once, bounded to 1000
  turns and 5 s, while the app-server is still alive. Items not yet seen
  (by item id) are appended. It never runs during the post-finish closing
  grace if that would extend it.
- **Retention**: the history-retention expiry batch deletes, per expired
  execution, `messages` (including subagent rows; the large-journal 2,000-row
  batching applies), then `context_samples`, then `subagents`, before
  `attempts`/`agents`. Active attempts and protected lineages protect their
  subagents implicitly. Subagents count for nothing in the 100-session cap.
- **Archive into agent-memory**: Run has no agent-memory exporter in this
  repository. The proposed contract is that whatever archives a Run agent
  reads it through `transcript_exact` and `subagents`. Both become complete
  for subagents with D3/D4, so the archiver iterates `subagents` and fetches
  `transcript_exact {subagent_id}`. Archival must finish before expiry; the
  14-day window is unchanged. See open question Q4.

## 7. API surface

All additions are additive optional fields or new tools. Domain `views.rs`
types use `deny_unknown_fields`, so new fields ship with the version bump, and
Hub ignores unknown fields (task-records §contract).

### 7.1 `list_agents` / `status` (per execution row)

```json
"subagents": {"total": 3, "active": 1, "orphaned": 0, "max_depth": 2,
              "truncated": false, "tracking": "codex_v1",
              "usage": {"input_tokens": 120345, "output_tokens": 8812,
                        "total_tokens": 129157, "complete": true}},
"context": {"used_tokens": 84213, "window_tokens": 272000, "used_pct": 30.96,
            "free_tokens": 187787, "compact_limit_tokens": 244800,
            "compactions": 1, "source": "codex_token_usage", "observed_at": 1765330000.1}
```

`tracking` is `"unavailable"` for historical executions and for harnesses or
profiles without tracking, so Hub can tell "none spawned" from "unknown".
`subagents.usage.complete=false` when any row has no usage. `usage` keeps
its root-only meaning; see open question Q2 on aggregation.

### 7.2 New public read tool `subagents`

The tool goes in the dispatcher table, so CLI (`agent-run subagents <agent_id>`),
MCP and socket get it together, with parity tests updated and `assets/tools.json`
documented.

Request: `{agent_id, sequence?, include_history?: bool, include_hidden?: bool, limit?: 1..256 (default 256)}`.
Without `sequence`, the latest execution is used.

Response:

```json
{"version":1,"agent_id":"…","sequence":2,"tracking":"codex_v1","truncated":false,
 "root":{"context":{…ContextView},"context_history":[{"at":…,"kind":"turn","used_tokens":…,"window_tokens":…}]},
 "items":[{"subagent_id":"sa-…","parent_subagent_id":null,"depth":1,"kind":"spawn",
   "label":"reviewer","role":null,"model":"gpt-5.5","effort":"high","history":"forked",
   "fork_turns":null,"background":null,"status":"completed","status_reason":null,
   "started_at":…,"finished_at":null,"duration_seconds":412.3,"active_seconds":388.0,
   "turn_count":2,"task":"…","task_complete":true,"final_answer":"…",
   "final_answer_complete":true,"usage":{…UsageView subset},"context":{…},
   "context_history":[…],"transcript_rows":143,"transcript_complete":true,
   "continues_subagent_id":null}]}
```

Items are ordered depth-first by `started_at`, so parent links are enough to
draw the tree. `context_history` appears only with `include_history`, capped
at 512 points per thread, with compactions always kept and evenly thinned
otherwise. Hidden kinds (`review`, `compact`) need `include_hidden`. Errors
are the existing typed `NotFound`/`ValidationError`.

### 7.3 `transcript` / `transcript_exact`

Optional `subagent_id`: absent returns root rows only. That is today's output
apart from Claude `parent_tool_ref` rows, which are already excluded from
metrics and now also from the default view. An id returns that subagent's
rows. `"*"` returns all rows, each tagged with `subagent_id`. Pagination and
the exact contract are unchanged.

### 7.4 Unchanged on purpose

`answer`, `answer_chunk` and the sealed answer proof stay root-only. Task
records v1 are unchanged until Q3 is decided.

## 8. Hub contract

- **Discovery**: `capabilities.subagents = {version:1, harnesses:["codex"(,"claude")], limits:{max_rows:256, max_depth:16, history_points:512}}`.
  Hub shows the tab only when the capability is present on the same
  connection, with reconnect invalidation as for `agent_processes`.
- **Reads**: the `run.subagents` resource maps to the `subagents` socket
  method. Hub resends `expected_store_id` and the execution reference from
  `status` and rejects mismatches as stale, the same fences as
  `agent_processes`. Transcript viewing uses `transcript {subagent_id}`.
- **Agent page**: tab **«Субагенты»** next to **«Фоновые процессы»**.
  - Tree with indentation by `parent_subagent_id`. Each row shows label/kind,
    model · effort, a history badge (`fresh`/`forked`), a status badge
    (running pulses; orphaned is warning-coloured with its reason), a start
    time, duration (live elapsed while non-terminal), total tokens, and a
    context bar (`used/window`, %).
  - Row expansion shows the task (collapsible), the final answer, a
    "Transcript" link to a viewer filtered by `subagent_id`, and a context
    sparkline with compaction markers.
  - Empty states are distinct: tracking unavailable, harness unsupported,
    none spawned, truncated (N more not tracked).
- **Context (#45)**: the agent header and each subagent row show a
  used/free bar (green < 60 %, amber < 85 %, red ≥ 85 %, or relative to
  `compact_limit_tokens` when known), the compaction count, and a
  growth sparkline from `context_history`. An unknown window shows tokens
  only, never a guessed percentage.
- **Polling**: every 5 s while the tab is visible and the execution or any
  subagent is non-terminal. Polling stops when the tab is hidden or the
  execution is terminal, and backs off on errors.

## 9. Privacy and safety

- Task prompts, final answers and transcripts get the same treatment as root
  transcript data: redacted with the attempt's redactor, owner-only reads,
  and never in delivery diagnostics, events, `task_records` or logs.
- Native thread ids, session ids, rollout paths and `agentId` values are
  stored only in `subagents.native_ref`/internal state. They are never
  public; the public handle is the opaque `subagent_id`.
- Labels, nicknames and roles are single-line and ≤ 128 bytes, with control
  characters stripped.
- Closed-world attribution (D2) means a model cannot fabricate a subagent
  row by text. Rows come only from harness-authored protocol frames on the
  owned process and session.
- Tracking never grants authority. Subagents get no finish, no steering
  target and no separate capability. Process ownership and cleanup are
  unchanged because subagents run inside the same owned app-server or CLI
  process.

## 10. Live probes (before phases 1 and 3)

Both probes need provider credentials. They run in scratch homes under the
probe owner's TMPDIR, never touch the installed Run, and need owner approval
for the account used (cost: a few cents).

### 10.1 Codex (installed CLI, scratch `CODEX_HOME`)

Drive `codex app-server` directly: `initialize`, `thread/start` with
`agents.enabled=true`, and one turn asking the model to spawn two
subagents, (a) `fork_turns:"all"` and (b) `fork_turns:"none"` with an
explicit model/effort, where (b) spawns a grandchild. Then `wait`, then
reply. Capture all notifications as NDJSON.

Check:

- which notifications are delivered per child thread
- `parentThreadId`/`forkedFromId`/`source` values
- `agentsStates` on `wait`
- child `tokenUsage.last`/`modelContextWindow`
- whether the root gets a native `turn/started` when a child completes while
  the root is idle
- `thread/compacted` (force it with a small `model_auto_compact_token_limit`)

The captures become redacted test fixtures in
`crates/agent-run-core/tests/fixtures/codex_subagents_*.ndjson`.

### 10.2 Claude Code (installed CLI, scratch home)

Run `claude --print --output-format stream-json --input-format stream-json
--verbose --include-partial-messages --setting-sources "" --strict-mcp-config
--tools Read,Agent --allowedTools Read,Agent,mcp__probe__echo
--mcp-config probe.json`. `probe.json` points at a 30-line stdio MCP server
that appends every `tools/call` `params._meta` to a log. The prompt asks the
model to call `echo` itself, then use `Agent` (general-purpose) to call
`echo` and read a file, then try a nested `Agent`, then a background
`Agent`.

Check:

- `_meta` keys on root vs subagent calls (this decides finish refusal)
- `parent_tool_use_id` framing and partial-message events for subagents
- `tool_result` usage shape
- nested spawn availability
- `task_*` frames and the replay contract
- `result.modelUsage[*].contextWindow`
- `compact_boundary` (force with a long input)
- whether `result.usage` / `total_cost_usd` includes subagent tokens

## 11. Failure modes

| Case | Behaviour |
|---|---|
| Root `finish` while subagents are running | Finish is accepted (D7). In the closing grace, the tracker records the last observed state. At cleanup, `subagent_close_open(attempt, reason='root_finished')` marks every non-terminal row `orphaned`. The completion notice adds `subagents: N orphaned`. Native children die with the owned app-server/CLI process group; that is the existing cleanup. |
| Root turn ends (idle) while a child runs | Run stays `phase=idle` and the child keeps running in the owned process. A child event arriving while the root is idle is journaled under the child (no root turn starts). If Codex natively starts a root turn on child completion, the existing wake path admits it **[PROBE]**. No new wake source is invented. |
| Subagent calls `finish` | Refused as in 0.38.7, and attributed in an event. The run continues. |
| Subagent outlives the root (native exit without finish, cancel, crash) | Same closure with `root_exited`/`cancelled`. A supervisor dying leaves rows open, and recovery's terminalization closes them with `supervisor_lost`. Run never infers `completed`. |
| Events for an unknown thread, or one whose parent is unknown | Today's sanitized diagnostic path, plus the counter `unattributed_threads`. No row is created. |
| A child's `thread/started` arrives after its first item | The item is buffered (≤ 64 items per pending thread, ≤ 256 pending threads), then flushed or dropped at attempt close with `transcript_complete=0`. |
| Writer refusal or backpressure | Tracking for the attempt is disabled with a fixed diagnostic. The root is unaffected. |
| Over the limits | `truncated`, `transcript_complete=0` and `*_complete=0`. Never an error. |
| Resume | A new execution; old rows stay with the old execution. Children resumed by the root become new rows linked via `continues_subagent_id`. |
| Window missing (older harness, unknown model) | `window_tokens` and `used_pct` are null. Tokens are still shown. |

## 12. Test plan

- **Store**: migration 048→049 on historical fixture databases (row
  preservation, the `messages.subagent_id` default of NULL), current-schema
  equality, writer-op receipts (idempotent retry, conflicting payload), and
  CHECK constraints (terminal/finished, depth, sizes). Retention deletes
  subagents/samples/messages in order with foreign keys on, including large
  journals across batches.
- **Codex tracker** (unit, fixture-driven from §10.1): registration, recursion
  depth 2, out-of-order start/item, unknown parent → unattributed, foreign
  `threadId` → no row, depth and count caps, non-monotone status
  (completed → running), final answer selection, usage totals, one context
  sample per turn, compaction sample, closure reasons.
- **Codex integration** (`crates/agent-run-core/tests/codex_app_server.rs`
  fake app-server): the existing root behaviour is byte-identical, root
  `run_stats` is unchanged, root finish with an active child → orphaned plus
  the notice line, subagent finish refusal attributed, and an idle root with
  child traffic stays idle.
- **Claude stream** (fixtures from §10.2): Agent tool_use registration,
  `parent_tool_use_id` journaling with both columns, tool_result answer and
  usage, the compact_boundary sample, root context math, and the nested case.
  The managed role keeps denying `Agent` (existing assertion). A profile
  without the opt-in still never passes `Agent`.
- **API**: dispatcher parity tests for `subagents`, CLI/MCP/socket smoke,
  `transcript` default excluding subagent rows, the selector, `"*"`, typed
  errors, `list_agents` additive fields, and the historical `tracking:"unavailable"`.
- **Worker MCP**: `_meta` thread-id extraction for Codex (object and
  string) and Claude `claudecode/agentId` (per the probe result).
- **Gate**: `cargo xtask check`, `agent-run doctor` clean, plus one
  real-engine run per harness (an isolated home) with spawn, recorded as
  qualification evidence per AGENTS.md.

## 13. Phased plan

Estimates are focused agent-days, including tests and docs.

| Phase | Scope | Est. |
|---|---|---|
| P0 | Probes §10.1 and §10.2; redacted fixtures; update the **[PROBE]** defaults in this doc | 0.5–1 d |
| P1 | Migration 049; writer ops; Codex `SubagentTracker` (rows, status, task, final answer, usage, transcript journal); closure reasons and finish interplay; `subagents` tool; `list_agents.subagents`; `transcript` selector; retention; operator doc page | 4–5 d |
| P2 | Context usage (#45): root and Codex subagents (`last`, window, compact limit, compactions); Claude root context (message usage, `compact_boundary`, `modelUsage`); `context` view, `context_history` | 2–3 d |
| P3 | Claude enablement: profile opt-in `subagents`, adding `Agent` to `--tools`/`--allowedTools`; Claude tracker; finish refusal via `claudecode/agentId`; Codex `thread/turns/list` backfill | 3–4 d |
| P4 | Hub (separate repo): capability, `run.subagents` resource, «Субагенты» tab, context bars and sparklines | 2–3 d |
| P5 | agent-memory archival of subagent transcripts; task-record extension (if Q3 says yes, with Stats); OpenCode `task` tracking | 2–4 d |

P1 and P2 can ship together as one release (one schema bump). P3 depends on
the §10.2 result. P4 can start against P1's contract and fixtures.

## 14. Open questions for the owner

Owner answers (2026-12-09): Q5 — block the root's `finish` while spawned subagents are running (refusal with a clear message; D7 accept-and-orphan applies only when the root process exits or is cancelled). Q2 — subagent tokens count in the combined totals everywhere, including `run_stats`, `usage_cumulative` and quota-facing numbers. Orchestrator decisions: Q4 — agent-memory pulls Run data through its Run source (`agent-memory-source-run`), so the `subagents` + `transcript_exact {subagent_id}` pull contract stands; Q6 — track Codex review/compact threads, hidden by default; Q7 — 8 MiB / 20,000 rows per subagent accepted; Q3 — add subagent fields to task records in v1.1 with Stats. Owner (2026-12-09): Q1 — Claude subagents are a per-profile opt-in; live probes — Claude only (Codex stays owner-excluded; Codex tracking is built from source and fixtures).

1. **Q1 — Claude opt-in default.** Should enabling `Agent` be a per-profile
   opt-in (proposed, default off), or on for all write profiles? Subagents
   inherit the parent's tool restrictions, but they multiply token use and
   quota consumption.
2. **Q2 — usage aggregation.** Codex execution `usage`/`run_stats` today
   excludes subagent tokens, so billing is understated. Proposed: keep
   `usage` root-only and expose `subagents.usage` plus a combined
   `usage_with_subagents` in views. Should `run_stats` (and therefore
   `usage_cumulative` and quota-facing numbers) switch to combined totals
   instead?
3. **Q3 — task records.** Add `subagents: {count, max_depth, tokens}` to the
   task record? That is a v1 schema change coordinated with Agent Stats.
   Proposed: defer to v1.1.
4. **Q4 — agent-memory archive.** Which component archives Run agents into
   agent-memory today (it is not in this repository)? It decides whether D4's
   `subagents` + `transcript_exact {subagent_id}` is the right pull contract
   or whether Run should push.
5. **Q5 — finish with active subagents.** Is accept-and-orphan (D7) acceptable,
   or should the worker MCP refuse the root's *first* `finish` while spawned
   subagents are `running`, with a retry allowed? That nudges the model to
   wait but adds a model-visible refusal.
6. **Q6 — hidden kinds.** Track Codex `review`/`compact` internal threads at
   all (proposed: yes, hidden by default), or drop them?
7. **Q7 — transcript cap.** Is 8 MiB / 20,000 rows per subagent acceptable,
   given the root has no cap today?
