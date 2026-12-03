# Task records: Run implementation notes

[task-records.md](task-records.md) is the normative contract between Run,
Stats and Hub. This page records how Run 0.38.0 implements steps 5.1–5.3,
which `[FIXTURE]` items Run's own fixtures confirm, and where the
implementation had to choose an interpretation.

## Storage (migration 047)

| Object | Purpose |
| --- | --- |
| `agents.resume_reason` | `rework`, `follow_up` or `next_step`; NULL exports as `unknown` for `sequence > 1` |
| `agents.replaces_agent_id` | public id named by `start.replaces`; unique while not NULL |
| `agents.rate_reminded_at` | once-only mark of the UserPromptSubmit reminder |
| `agents.turn_ref_journal` | 1 for executions admitted by a Run that journals `turn_ref`; turn metrics are measured only then |
| `messages.turn_ref` | Claude `message.id`, OpenCode message id (`<id>#<step>` when the message has `step-start` parts) |
| `messages.parent_tool_ref` | Claude subagent rows (`parent_tool_use_id`); excluded from every metric |
| `agent_verdicts` | latest verdict per execution |
| `task_records` | `revision`, exact `record_json`, `exported_revision`, `export_error` and the producer that saw it |
| `task_record_queue` | executions to re-project; SQL triggers enqueue on the terminal update, the next admission, a replacement, a verdict, a late `run_stats` row and a late worker finish |

Records, verdicts and queue rows expire with their execution under history
retention.

## Projection

A reader projects queued and missing records off the writer; the writer
stores a record as revision 1, keeps it when the bytes are equal, and
otherwise stores revision + 1. Each queue row carries a generation, so a
projection read before a newer fact never clears the newer request.

Sources: `provider` is `identity_json.authority.provider` of provider-v2
executions (NULL for legacy rows); `effort` is the request's `effort`;
`account` is the final attempt's `selected_account_id`; `finish_status` is the
final attempt's `worker_lifecycle.finish_json.status`; tokens come from
`run_stats` (Codex input is `inputTokens − cachedInputTokens`). An execution
whose `agent_id`, `model`, `profile` or `producer` is not a label, or whose
harness is unknown, gets no record.

## Fixture confirmations

| # | Outcome |
| --- | --- |
| F1 | Unconfirmed beyond `read`: Run's OpenCode fixtures only use `read`. OpenCode 2.x permission actions are `read`, `glob`, `grep`, `edit` and `shell`, so `shell` classifies as shell next to `bash`. |
| F2 | Run's OpenCode projection never sees `step-start` parts in its fixtures; the message id is used, step-qualified only when such parts exist. |
| F3 | Codex `turn_ref` stays NULL: Run sees turn and item ids only. |
| F4 | Unconfirmed: Run journals `commandExecution.command` verbatim; the classifier unwraps `bash -lc` either way. |
| F5 | Run's `run_stats` keeps Codex `inputTokens` as reported; the projection subtracts `cachedInputTokens`. Not confirmed against a live fixture. |
| F6 | Confirmed from Run's adapters: OpenCode worker tools are `agent_run_worker_<tool>`; Codex MCP calls are `<server>/<tool>`. |
| F7 | Confirmed: Run journals Claude subagent frames. 5.1 records `parent_tool_ref` and 5.2 excludes those rows. |
| F8 | Confirmed: Codex `write_stdin` polling is not journaled as a tool; `polls` counts shell polls only. |
| F9 | Run splits tool rows into 16 KiB chunks with `content_complete = 1`; Codex command output is capped at 256 KiB; an OpenCode item above 32 KiB is spooled with `content_complete = 0`. The metrics join consecutive chunks of one call before measuring. |
| F10 | All six model-attributable kinds exist in Run. Not in the list: `worker_partial` (a `partial` finish ends `failed` with this kind), `worker_blocked`, `empty_result`, `nonzero_exit`, `ambiguous_result`, `interrupted`, `uncertain_input`, `cancelled_before_spawn`, `preparation_rejected`, `prepare_runtime_failed`, `snapshot_integrity_failed`, `supervisor_failed`. |
| F11 | Both `harness_turns` and `model_calls` are exported; the recorded GLM fixture has five distinct ids. |

## Interpretations

- A redirection to a scratch path (`2>/dev/null`, `> /tmp/log`) is not an
  edit target, so `cargo test > /tmp/log` stays a test run and
  `rg x 2>/dev/null` a search. Scratch edits never count anyway.
- `?` targets count as read events but are not a path for `rereads` and
  `max_same_file_reads`.
- `cargo nextest --version` counts as a test run: section 6.3 matches the
  command word sequence only.
- A call key with only `tool_result` rows is not a call.
- The exporter treats an unknown Stats error code as retryable, so a Stats
  build without `record_task` holds exports instead of marking records
  failed. A permanent refusal is retried after a Run upgrade
  (`export_error_producer` differs from the current producer).
- The exporter does not read `status.task_record_versions`; it sends version 1.

## Not verified here

The parity check against the fixed `glm_overhead.py` on three reference
Claude transcripts (section 7.4) needs the script and the transcripts; Run's
recorded GLM fixture covers the batching shape only.
