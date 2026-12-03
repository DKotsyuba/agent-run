# Task records v1: the contract between Run, Stats and Hub

Status: normative contract for OWNER-FIXES items 5–6 (steps 5.1–5.6; 5.8 is
dropped). Contract version 1, dated 2026-12-03.

| Role | Product | Steps |
| --- | --- | --- |
| Producer: computes one record per terminal execution and pushes it | Agent Run | 5.1–5.3 |
| Store and aggregator: validates, keeps, folds and serves records | Agent Stats | 5.4–5.5 |
| Reader: renders task statistics | Agent Hub | 5.6 |

The machine-readable record schema is
[`schemas/task-record.v1.json`](../schemas/task-record.v1.json). This text
states the intent and the schema enforces the shape. If they disagree, fix both
in the same change.

**[FIXTURE]** marks a fact that must be confirmed from a recorded fixture of
the live harness before 5.2 merges. The default stated next to the marker
applies until then. All markers are listed again in
[§15](#15-open-confirmations).

## 1. Invariants

- Each terminal Run execution produces exactly one task record. A record is
  revised (§2) and never deleted by Run.
- An unknown value is `null`, never `0`. Every key of the record and of its
  `work` object is always present, so a missing key is a schema error.
- Records carry no task text, prompt, answer, file path, shell command, tool
  input or output, note text, or orchestrator identity. They carry only
  labels, enums, counts and durations.
- Every label (`agent_id`, `model`, `provider`, `effort`, `profile`,
  `account`, quota keys, `producer`) uses the Stats label syntax: 1–128 bytes
  of `[A-Za-z0-9._:/\[\]-]`. `failure_kind` uses Run's syntax: 1–128 bytes of
  `[A-Za-z0-9_.-]`.
- Timestamps are Unix nanoseconds as decimal strings in fields named
  `*_unix_ns`, as in the existing Stats protocol. Run stores REAL epoch
  seconds and converts with `ns = round(seconds × 10^9)`.
- Durations are milliseconds as JSON numbers, fractional allowed, ≥ 0.
- Token and count fields are integers from 0 to 2^53−1.

## 2. Identity and revisions

- `agent_id` is Run's public, stable agent id, which resume does not change.
  For a historical row whose root id is empty, it is the execution's own id
  when `sequence = 1`. Internal execution ids are never exported.
- `sequence` is the 1-based position in the lineage (`agents.sequence`).
  `(agent_id, sequence)` identifies one execution and its one record.
- A record exists once the execution's status is terminal: `succeeded`,
  `failed`, `timed_out`, `cancelled` or `lost`.
- `revision` is 1 at the first projection. When a later fact changes the
  record, Run recomputes it, compares it with the stored `record_json`, and
  increases `revision` by exactly 1 only if anything differs. One
  `(agent_id, sequence, revision)` always means byte-for-byte the same
  record.
- These events trigger a re-projection:
  1. terminal commit, which creates revision 1;
  2. admission of the next execution of the same agent, which sets
     `next_resume_reason` and `next_resume_unix_ns`;
  3. `rate` on this execution, which sets or changes the verdict fields;
  4. a `start` whose `replaces` names this agent, when this execution is the
     agent's latest; it sets `replaced_by_agent_id`;
  5. a usage or finish fact that arrives after the terminal commit;
  6. a Run upgrade that changes `metrics_version`, for executions Run still
     retains. This trigger is optional.

## 3. Enums

| Enum | Values | Meaning |
| --- | --- | --- |
| `harness` | `claude-code`, `codex`, `opencode` | Run runtimes `claude` and `glm` map to `claude-code`; `codex` to `codex`; `opencode` to `opencode`. These are the harness names Stats already uses for samples. |
| `status` | `succeeded`, `failed`, `timed_out`, `cancelled`, `lost` | Run's terminal `agents.status`. |
| `finish_status` | `done`, `partial`, `blocked`, `failed` | `status` of the worker finish payload (`worker_lifecycle.finish_json`). `null` means the worker never called finish. |
| `resume_reason` | `rework`, `follow_up`, `next_step`, `unknown` | Why this execution was started by `resume`. `null` only when `sequence = 1`. |
| `verdict` | `accept`, `reject` | The orchestrator's decision through Run's `rate`. |
| `verdict_reason` | `wrong_solution`, `incomplete`, `missing_access`, `broke_other`, `environment`, `other` | Same set as the Stats `Reason` enum. |
| `usage_source` | `runtime_result`, `token_usage_updated`, `none` | Same set as Run's `run_stats.usage_source`. |
| `tier` | `S`, `A`, `B`, `C`, `D`, `E`, `F` | `S` is hardest, `F` easiest. |
| `outcome` (derived by Stats, §9) | `accepted_first_pass`, `accepted_after_rework`, `reworked`, `rejected`, `replaced`, `failed`, `implicit_ok`, `pending`, `no_signal` | |

Resume reasons:

- `rework`: the previous result was not acceptable as is, and this execution
  fixes it. It is a fix round and stays in the same task unit.
- `follow_up`: the previous result stood. This execution is additional work on
  the same topic and starts a new unit.
- `next_step`: the previous result stood. This execution is the next planned
  step and starts a new unit.
- `unknown`: the resume gave no reason. It starts a new unit and carries no
  quality signal. It is never counted as a failure.

Run accepts only the first three values as input. `unknown` exists only in
exported records.

**Model-attributable failure kinds** (outcome rules v1): `worker_failed`,
`max_turns`, `cut_off`, `no_answer`, `ended_without_finish`,
`finish_secret_refused`.

- Stats owns this list and applies it at read time, so it can change without
  re-export. A change bumps `outcome_rules` (§12).
- Every other `failure_kind` is not model-attributable. Examples:
  `auth_failed`, `provider_error`, `provider_overloaded`, `quota_exhausted`,
  `runtime_failed`, `engine_error`, `worker_blocked`, `uncorrelated_result`,
  `prepare_failed`, `supervisor_*`.
- `lost` and `cancelled` executions are never model-attributable. A
  `timed_out` execution is attributable only through its `failure_kind`.
- 5.2 checks the list against live Run's failure-kind catalog (Run 0.37.x)
  and reports any kind that is missing or new.

## 4. Task record v1

Example record:

```json
{
  "record_version": 1, "agent_id": "ag-20261203-105322-cdd7329fb6", "sequence": 2,
  "revision": 3, "metrics_version": 1, "producer": "agent-run/0.38.0",
  "harness": "claude-code", "provider": "zai", "model": "glm-5.4", "effort": "low",
  "profile": "glm-5.4-low", "tier": "C", "account": "zai-main", "quota_keys": ["zai-main::coding"],
  "status": "succeeded", "failure_kind": null, "finish_status": "done", "attempts": 1,
  "resume_reason": "rework", "next_resume_reason": null, "next_resume_unix_ns": null,
  "replaces_agent_id": null, "replaced_by_agent_id": null,
  "verdict": "accept", "verdict_reason": "incomplete", "verdict_unix_ns": "1796315000000000000",
  "started_unix_ns": "1796311000000000000", "finished_unix_ns": "1796312800000000000",
  "wall_ms": 1800000.0, "model_ms": 1210000.0, "tool_ms": 590000.0, "idle_ms": 0.0,
  "api_ms": 1150000.0, "first_edit_ms": 240000.0,
  "usage_source": "runtime_result", "input_tokens": 41000, "output_tokens": 38000,
  "reasoning_tokens": 12000, "cache_read_tokens": 2900000, "cache_write_tokens": 160000,
  "model_calls": 88, "harness_turns": 90, "harness_cost_usd": null,
  "work": {
    "tool_calls": 96, "failed_tool_calls": 4, "turns_with_tools": 70, "batched_turns": 21,
    "seq_single_reads": 9, "reads": 31, "ranged_reads": 6, "short_ranged_reads": 2,
    "median_range_lines": 400.0, "rereads": 3, "max_same_file_reads": 4, "edits": 18,
    "shell_calls": 22, "shell_reads": 1, "shell_log_reads": 0, "shell_searches": 2,
    "shell_edits": 0, "shell_unparsed": 0, "test_runs": 6, "test_reruns_without_edit": 0,
    "polls": 0, "huge_outputs": 1
  }
}
```

Record fields:

| Field | Type | Unit | `null` means | Source in Run |
| --- | --- | --- | --- | --- |
| `record_version` | int, always `1` | | never null | constant |
| `agent_id` | label | | never null | public agent id (§2) |
| `sequence` | int ≥ 1 | | never null | `agents.sequence` |
| `revision` | int ≥ 1 | | never null | `task_records.revision` |
| `metrics_version` | int ≥ 1 | | never null | constant `1`: definitions in §5–§7 |
| `producer` | label | | never null | `agent-run/<package version>` |
| `harness` | enum | | never null | runtime mapping (§3) |
| `provider` | label | | the execution has no provider binding (legacy) | the provider name of the execution's binding, as recorded at admission. 5.2 names the exact column and adds a fixture. |
| `model` | label | | never null | `agents.model` |
| `effort` | label | | effort unspecified | requested effort, as Run views show it |
| `profile` | label | | never null | `agents.profile` |
| `tier` | enum | | no `Tier:` line, after inheritance (§5.1) | parsed from `agents.task` |
| `account` | label | | no managed account was selected | `attempts.selected_account_id` of the final attempt (Run's config label) |
| `quota_keys` | array of 0–16 unique labels, sorted | | never null (may be empty) | union of `attempt_quota_keys.quota_key` over the execution's attempts (`<account>::<lane>`) |
| `status` | enum | | never null | `agents.status` |
| `failure_kind` | string | | no failure kind | `agents.failure_kind` |
| `finish_status` | enum | | the worker never called finish | finish payload `status` of the final attempt. **[FIXTURE]** how live Run maps `partial` to `status` |
| `attempts` | int ≥ 0 | | never null | count of `attempts` rows |
| `resume_reason` | enum | | `sequence = 1` | `agents.resume_reason`; stored NULL with `sequence > 1` exports as `unknown` |
| `next_resume_reason` | enum | | no later execution admitted yet | `resume_reason` of execution `sequence + 1`, with the same NULL → `unknown` rule |
| `next_resume_unix_ns` | ns string | | exactly when `next_resume_reason` is null | `created_at` of execution `sequence + 1` |
| `replaces_agent_id` | label | | not a replacement | `agents.replaces_agent_id`; only when `sequence = 1` |
| `replaced_by_agent_id` | label | | not replaced | the agent whose `start.replaces` named this agent, set on this agent's latest execution at that time |
| `verdict` | enum | | not rated | `agent_verdicts` row of this execution |
| `verdict_reason` | enum | | no verdict, or none given | `agent_verdicts.reason` |
| `verdict_unix_ns` | ns string | | no verdict | `agent_verdicts.at` |
| `started_unix_ns` | ns string | | the execution never started (for example, cancelled before spawn) | `agents.started_at` |
| `finished_unix_ns` | ns string | | never null | `agents.finished_at` |
| `wall_ms` | number | ms | `started_unix_ns` is null | §5.2 |
| `model_ms` | number | ms | any input is null | §5.2 |
| `tool_ms` | number | ms | `work` is null, or the execution never started | §5.2 |
| `idle_ms` | number | ms | the execution never started | §5.2 |
| `api_ms` | number | ms | the harness does not report it | Claude `runtime_result.duration_api_ms` (`run_stats.api_duration_ms`) |
| `first_edit_ms` | number | ms | no edit event, `work` is null, or never started | §5.2 |
| `usage_source` | enum | | never null | `run_stats.usage_source` |
| `input_tokens` | int | tokens | not reported | §4.1; uncached input only |
| `output_tokens` | int | tokens | not reported | §4.1; includes reasoning |
| `reasoning_tokens` | int | tokens | not reported | §4.1; part of `output_tokens`, never add it again |
| `cache_read_tokens` | int | tokens | not reported | §4.1 |
| `cache_write_tokens` | int | tokens | not reported | §4.1 |
| `model_calls` | int | calls | not measurable (§7.1) | count of distinct `turn_ref` |
| `harness_turns` | int | | not reported | Claude `runtime_result.num_turns`, kept raw to cross-check `model_calls` |
| `harness_cost_usd` | number | USD | not reported | `run_stats.cost_usd`, the harness's own figure; not used for `cost_usd` (§10) |
| `work` | object (§7) or null | | Run could not read or parse the execution's journal | §7 |

Cross-field rules. Stats rejects a record that breaks one of them with
`invalid_consistency`:

1. `sequence = 1` if and only if `resume_reason` is null.
2. A non-null `replaces_agent_id` requires `sequence = 1` and must differ from
   `agent_id`.
3. `next_resume_reason` is null if and only if `next_resume_unix_ns` is null.
4. `verdict` is null if and only if `verdict_unix_ns` is null. A null
   `verdict` also requires a null `verdict_reason`.
5. `status = succeeded` requires a null `failure_kind`.
6. A null `started_unix_ns` requires null `wall_ms`, `model_ms`, `tool_ms`,
   `idle_ms` and `first_edit_ms`.
7. `started_unix_ns ≤ finished_unix_ns`.
8. Each non-null `model_ms`, `tool_ms`, `idle_ms` and `first_edit_ms` is at
   most `wall_ms + 1`.

### 4.1 Token normalization

| Field | `claude-code` (`runtime_result`) | `codex` (`token_usage_updated`, per-execution delta as `run_stats` computes it) | `opencode` (`runtime_result`, normalized by Run) |
| --- | --- | --- | --- |
| `input_tokens` | `usage.input_tokens` (excludes cache) | `inputTokens − cachedInputTokens`; null if either is null or the result is < 0. **[FIXTURE]** confirm that `inputTokens` includes cached tokens (OpenAI convention) | `tokens.input` delta |
| `output_tokens` | `usage.output_tokens` | `outputTokens`. **[FIXTURE]** confirm it includes `reasoningOutputTokens` | visible output + reasoning (Run already sums them) |
| `reasoning_tokens` | `usage.output_tokens_details.thinking_tokens` | `reasoningOutputTokens` | `tokens.reasoning` delta |
| `cache_read_tokens` | `usage.cache_read_input_tokens` | `cachedInputTokens` | `tokens.cache.read` delta |
| `cache_write_tokens` | `usage.cache_creation_input_tokens` | `cacheWriteInputTokens` (usually null) | `tokens.cache.write` delta |
| `api_ms` | `duration_api_ms` | null | null |
| `harness_turns` | `num_turns` | null | null |
| `harness_cost_usd` | `total_cost_usd` | null | `cost` delta |

## 5. Derivations in Run

### 5.1 Tier

- Apply `(?m)^\s*Tier:\s*([SABCDEF])\s*;` to the first 512 Unicode scalar
  values of the execution's own `agents.task`. The first match wins and the
  match is case-sensitive.
- When there is no match and `sequence > 1`, the execution inherits the tier
  of execution `sequence − 1` (recursively). Otherwise the tier is null.
- The task text never leaves Run.

### 5.2 Timing

All values cover every attempt of the execution.

- **wall** = `finished_at − started_at`.
- **tool** = the length of the union of the tool intervals of all non-excluded
  tool calls (§6.1). Overlapping intervals of parallel calls count once.
  - A call's interval is `[call_at, result_at]`.
  - A call with no result row ends at the earliest of: the `at` of the next
    journal row of any role in the same attempt after its last call row, and
    `finished_at`.
  - If the execution has no tool calls, tool is 0.
- **idle** = the sum of `worker_lifecycle.idle_seconds` over the execution's
  attempts, including an idle phase still open at `finished_at`, × 1000. It is
  0 when the execution has no `worker_lifecycle` row, because a non-worker
  execution has no idle phase.
- **model** = `max(0, wall − tool − idle)`. It is the time the execution spent
  neither inside a tool nor idle, so it also includes harness start-up, API
  queueing and retries.
- **api** = the harness-reported API time, for Claude only. It is the
  cross-check for model. 5.2 reports `model_ms / api_ms` on the three
  reference Claude transcripts. There is no hard bound in v1, and `task_stats`
  returns both distributions.
- **first edit** = `call_at` of the first edit event (§7.3) minus
  `started_at`.

## 6. Tool calls and classes

### 6.1 Normalized tool calls

- The input is the execution's `messages` rows with role `tool_call` or
  `tool_result`, across all attempts.
- **Call key.** `(attempt_id, raw_ref)` when `raw_ref` is non-empty, otherwise
  the row itself. Claude can journal one call twice: once at
  `content_block_start` with empty content, and again with the full assistant
  block. Both rows share the native tool id, so they are one call.
- **Per call:**
  - `name` is the last non-null name.
  - `input` is the last non-empty content.
  - `order` is the minimum `seq` over its rows.
  - `call_at` is the maximum `at` over its `tool_call` rows, which is when the
    input was complete.
  - `turn_ref` is the last non-null `turn_ref` (§8.4).
- **Result.** The first `tool_result` row with the same key gives `result_at`,
  `error` (column `error = 1`), the content length in bytes, and
  `content_complete`.
- **Excluded calls.** Run's own worker-protocol tools are removed before every
  computation in §5.2 and §7:
  - Claude: `mcp__agent_run_worker__*`;
  - Codex: `agent_run_worker/*`;
  - OpenCode: `agent_run_worker_*` **[FIXTURE]**.
- **Subagent calls.** **[FIXTURE]** Check whether Run journals Claude subagent
  (`Task`/`Agent`) inner calls. If it does, 5.1 also records the parent marker
  and 5.2 excludes them. Until confirmed, journaled calls count.

### 6.2 Tool classes

| Class | `claude-code` | `opencode` **[FIXTURE]** | `codex` (Run journal names) |
| --- | --- | --- | --- |
| `read` | `Read`, `NotebookRead` | `read` | none |
| `search` | `Grep` | `grep` | none |
| `list` | `Glob`, `LS` | `glob`, `list` | none |
| `edit` | `Edit`, `MultiEdit`, `Write`, `NotebookEdit` | `edit`, `write`, `patch`, `multiedit` | `file_change` |
| `shell` | `Bash` | `bash` | `command` |
| `poll_output` | `BashOutput`, `TaskOutput` | none | none **[FIXTURE]**: check whether unified-exec polling (`write_stdin`) is journaled |
| `other` | everything else, including `mcp__*`, `WebFetch`, `WebSearch`, `Task`, `Agent`, `TodoWrite`, `Skill`, `KillShell` | everything else | `web_search`, `image_view`, `image_generation`, `<server>/<tool>`, dynamic tools |

Input fields used by the metrics:

- **Paths of read and edit tools.**
  - Claude: `file_path` (`notebook_path` for notebooks); read range from
    `offset` and `limit`.
  - OpenCode: `filePath`; read range from `offset` and `limit`
    **[FIXTURE: 0- or 1-based offset]**.
  - OpenCode `patch`: the targets are the paths on its `*** Add File:`,
    `*** Update File:` and `*** Delete File:` lines.
  - Codex `file_change`: the `path` of each entry in Run's journaled
    projection.
- **Default read length** when only `offset` is given: 2000 lines for Claude
  and for OpenCode **[FIXTURE]**.
- **Shell command:** Claude and OpenCode use `command`. For Codex it is the
  journaled `command` string, unwrapped by §6.3 step 1. **[FIXTURE]** Check
  whether that string is the joined argv (`/bin/bash -lc '…'`) or the bare
  script; the unwrap rule handles both.
- **Poll-output id:** `bash_id`, or `task_id`/`shell_id` **[FIXTURE]**.

### 6.3 Shell command classification

A shell call's command is classified segment by segment.

1. **Unwrap.** If the first token is `bash`, `sh`, `zsh` or `dash` (with any
   path) followed by an option cluster that contains `c` (`-c`, `-lc`), parse
   the next token as the script. Repeat while the condition holds.
2. **Tokenize** with POSIX quoting (single and double quotes, backslash).
   - A heredoc body (`<<EOF`, `<<'EOF'`, `<<-EOF`) is removed from the token
     stream and attached as stdin text to the segment that declares it.
   - The text inside `$( … )`, backticks, `( … )` and `{ …; }` is classified
     recursively, as additional segments in source order.
   - If quoting or a heredoc is unbalanced, the call is **unparsed**. It counts
     in `shell_unparsed` and in `shell_calls`, and in nothing else.
3. **Split** on unquoted `&&`, `||`, `;`, `|`, `|&`, `&` and newlines. A
   segment that follows `|` or `|&` *receives a pipe*.
4. **Strip prefixes, repeatedly:**
   - `NAME=value` assignments;
   - `env` with its options and assignments;
   - `sudo` with its options;
   - `timeout` with its options and duration;
   - `nice` and its `-n N`;
   - `time`, `command`, `exec`, `nohup`;
   - `stdbuf` with its options;
   - the shell keywords `if`, `then`, `else`, `elif`, `fi`, `do`, `done`,
     `while`, `until`, `!`;
   - `for NAME in …`, which is dropped up to its `;` or newline.

   The command word is the basename of the first remaining token.
5. **Working directory.** A `cd DIR` or `pushd DIR` segment sets the base
   directory for later segments of the same call, lexically. It is classified
   as nothing.
6. **Redirections.**
   - `>`, `>>`, `>|`, `&>` and `&>>` followed by a path give that path as an
     **edit target** of the segment, whatever the command.
   - fd duplications such as `2>&1` and `>&2` are not paths.
   - `< path` gives a **file operand** of the segment.
7. **Classify each segment**, first match wins:

| Class | Rule | Targets |
| --- | --- | --- |
| `apply_patch` | command word `apply_patch` or `applypatch` | the paths on the patch's `*** Add/Update/Delete File:` lines. This is the sanctioned Codex edit path: it is an edit event but not a shell edit. |
| `edit` | Any one of: <br>• `sed` with an option cluster containing `i` or `--in-place`; <br>• `perl` or `ruby` with an option cluster containing `i`; <br>• `awk`/`gawk` with `-i inplace`; <br>• `tee` with a file operand; <br>• `patch`, `git apply`, `truncate`, or `dd` with `of=`; <br>• `python`, `python3`, `perl`, `node`, `ruby` or `php` code (from `-c`/`-e`, a heredoc or stdin) containing a write pattern: `open(` with a mode containing `w`, `a`, `x` or `+`, `.write_text(`, `.write_bytes(`, `writeFile`, `writeFileSync`, `appendFile`, `File.write`, `shutil.copy`, `os.replace` or `os.rename`; <br>• any segment with an edit-target redirection. | file operands, the `tee` operands and redirection targets. If the targets cannot be determined (interpreter code, `patch`, `git apply`), the target is `?`. |
| `read` | Command word in `cat`, `head`, `tail` (without `-f`, `-F` or `--follow`), `sed`, `awk`, `gawk`, `nl`, `less`, `more`, `wc`, `bat` or `tac`, with at least one file operand. Also interpreter code with a read pattern (`open(` without a write mode, `read_text`, `readFile`, `readFileSync`, `File.read`) and no write pattern. | file operands; `?` for interpreter code |
| `search` | Any one of: <br>• `find`, `fd`, `ls`, `tree`, `locate`, `git grep`, `git ls-files`: always; <br>• `rg`, `ag`, `ack`: with a path operand, or when the segment does not receive a pipe (it then searches the working directory); <br>• `grep`, `egrep`, `fgrep`: with a path operand, or with `-r`, `-R` or `--recursive`. | path operands; the working directory when there are none |
| `test` | The command word sequence starts with one of: <br>• `cargo test`, `cargo nextest`, `cargo xtask check`, `cargo xtask test`; <br>• `pytest`, `python -m pytest`, `python3 -m pytest`, `uv run pytest`, `tox`, `nox`; <br>• `go test`; <br>• `npm test`, `npm run test…`, `pnpm test`, `pnpm run test…`, `yarn test`, `bun test`, `deno test`, `npx vitest`, `npx jest`, `npx playwright test`, `vitest`, `jest`; <br>• `make test…`, `make check`, `just test…`; <br>• `mvn test`, `gradle test`, `./gradlew test`; <br>• `ctest`, `bats`. | none |
| `poll` | `sleep` (any argument), `watch`, or `tail` with `-f`, `-F` or `--follow` | none |
| `other` | everything else, including `cp`, `mv`, `rm`, `mkdir` and `git` subcommands not listed above | none |

Operand rules:

- **Option values.** Option tokens and their values are not operands:
  `-n N`, `-c N`, `-A N`, `-B N`, `-C N`, `-e EXPR`, `-f FILE`,
  `--name=value` and `--name value` for the options of the listed commands.
- **`sed` and `awk` scripts.** For `sed` and `awk`, the first non-option
  token is the script, unless the script came from `-e` or `-f`.
- **`grep` and `rg` patterns.** For `grep` and `rg`, the first non-option
  token is the pattern, unless it came from `-e` or `-f`.
- **Read class without operands.** A `read` command with no file operand
  (including one that receives a pipe) is a filter and is classified `other`.
  An example is `cargo test 2>&1 | head -40`.
- **Pipeline ranges.** In a pipeline whose first segment is `cat` or `nl` with
  exactly one file operand, a downstream `sed -n`, `head` or `tail` filter
  turns the read into one ranged read of that file. `nl -ba f | sed -n
  '120,260p'` is the Codex idiom for this.
- **Ranges:**

  | Command | Range | Length |
  | --- | --- | --- |
  | `sed -n 'A,Bp'` | [A, B] | B−A+1 |
  | `sed -n 'Ap'` | [A, A] | 1 |
  | `sed -n 'A,$p'` | ranged | unknown |
  | `head -n N`, `head -N` | [1, N] | N |
  | `tail -n N` | last N lines | N |
  | `cat`, `nl`, `less`, `more`, `bat`, `tac`, `wc`, `awk`, interpreter reads | whole file, not ranged | |

### 6.4 Paths

- **Normalization.** Each target is resolved against the base directory: the
  execution's working directory, changed by `cd` within the call. Resolution
  is lexical: collapse `.` and `..`, keep `~`, globs and `$VAR` literally, and
  never touch the filesystem.
- **Scratch paths.** A normalized path is *scratch* when any of these holds:
  - it lies under the execution's TMPDIR, `/tmp/`, `/var/tmp/`, `/dev/` or
    `/proc/`;
  - one of its components is `.scratch`.
- **Unknown targets.** The unknown target `?` is never scratch.

## 7. Work metrics v1

`work` is an object with every key below. A metric that cannot be measured
for the harness (§7.4) is null. Otherwise it is a number, and 0 means
"measured, none". Every metric counts only non-excluded calls (§6.1).

### 7.1 Calls and turns

| Metric | Definition |
| --- | --- |
| `tool_calls` | number of normalized tool calls |
| `failed_tool_calls` | calls whose result has `error = 1` (a missing error flag counts as not failed) |
| `turns_with_tools` | number of distinct `turn_ref` values over the calls (one turn = one model response) |
| `batched_turns` | turns with ≥ 2 calls. Stats derives the batched-turn share as `batched_turns / turns_with_tools`. |
| `seq_single_reads` | Order the turns by their minimum call `order`. Count each turn i ≥ 2 where turn i−1 and turn i each contain exactly one call, and both calls are read-like. A read-like call is a `read`, `search` or `list` tool call, or a shell call whose classified segments are all `read` or `search`. |

`turns_with_tools`, `batched_turns`, `seq_single_reads` and the record's
`model_calls` are null unless the execution is **turn-ref-journaled**. That
holds when the execution started after 5.1's migration was applied, on a
harness whose `turn_ref` 5.1 populates (§8.4). For such an execution,
`model_calls` is the number of distinct non-null `turn_ref` over its
assistant and `tool_call` rows.

### 7.2 Reads

A **read event** is one of:

- a `read` tool call on a non-scratch path;
- each non-scratch target of a shell `read` segment, including `?` and
  including Codex shell reads.

Events are ordered by call `order`, then by segment order within the call.

| Metric | Definition |
| --- | --- |
| `reads` | number of read events |
| `ranged_reads` | read events with an explicit range: tool `offset` or `limit`, or a ranged shell form (§6.3) |
| `short_ranged_reads` | ranged reads whose known length is < 400 lines |
| `median_range_lines` | median of the known range lengths of ranged reads (the mean of the two middle values when the count is even); null when there are none |
| `rereads` | read events of a path P that has an earlier read event with no edit event targeting P or `?` between the two. This is "the same path again with no Edit/Write in between"; the range is ignored. |
| `max_same_file_reads` | maximum number of read events of one path, ignoring edits; 0 when there are no reads |

### 7.3 Edits, shell use and overhead

An **edit event** is one of:

- an `edit` tool call with at least one non-scratch target;
- a shell `edit` segment with at least one non-scratch or `?` target;
- an `apply_patch` segment with at least one non-scratch target.

| Metric | Definition |
| --- | --- |
| `edits` | number of edit events |
| `shell_calls` | number of `shell` tool calls |
| `shell_reads` | `read` segments with at least one non-scratch or `?` target |
| `shell_log_reads` | `read` or `search` segments whose targets are all scratch |
| `shell_searches` | `search` segments with at least one non-scratch target or no explicit target |
| `shell_edits` | shell `edit` segments with at least one non-scratch or `?` target (excludes `apply_patch`) |
| `shell_unparsed` | shell calls that could not be tokenized (§6.3 step 2) |
| `test_runs` | shell calls with at least one `test` segment. The call's **test key** is its first test segment's tokens after prefix stripping, joined by single spaces. |
| `test_reruns_without_edit` | test runs whose test key equals that of an earlier test run, with no edit event between the latest such earlier run and this one |
| `polls` | shell calls with at least one `poll` segment, plus `poll_output` calls whose output id was already queried earlier in the execution |
| `huge_outputs` | calls whose result content is ≥ 20,000 bytes, or whose result has `content_complete = 0` (truncated by Run's journal). **[FIXTURE]** confirm that Run's journal content cap is ≥ 20,000 bytes. |

### 7.4 Availability by harness

| Metric | `claude-code` | `opencode` | `codex` |
| --- | --- | --- | --- |
| `tool_calls`, `failed_tool_calls`, `edits`, `shell_calls`, `shell_edits`, `shell_unparsed`, `test_runs`, `test_reruns_without_edit`, `polls`, `huge_outputs` | measured | measured | measured. Only `command` and MCP calls carry error flags. `polls` counts shell polls only until `poll_output` is confirmed. |
| `reads`, `ranged_reads`, `short_ranged_reads`, `median_range_lines`, `rereads`, `max_same_file_reads` | measured | measured | measured from shell `read` segments (Codex has no read tool) |
| `shell_reads`, `shell_log_reads`, `shell_searches` | measured | measured | **null**: shell is Codex's normal read and search path |
| `turns_with_tools`, `batched_turns`, `seq_single_reads`, and record `model_calls` | measured (Claude `message.id`) | measured **[FIXTURE]** (§8.4) | **null**: Run sees no per-response id. If a fixture shows one, 5.1 may populate `turn_ref` and these become measured. |

Parity check (5.2): on the three reference Claude transcripts, Run's work
metrics equal those of the fixed `glm_overhead.py` (step 3a). Any difference
is resolved by aligning both with this section.

## 8. Run changes (5.1–5.3)

### 8.1 Migration (047 or the next free number), additive

- New columns on `agents`:
  - `resume_reason TEXT CHECK (resume_reason IN ('rework','follow_up','next_step'))`;
  - `replaces_agent_id TEXT`;
  - `rate_reminded_at REAL`.
- `agent_verdicts(execution_id PRIMARY KEY, verdict CHECK IN ('accept','reject'), reason, note, at)`.
  It holds the latest verdict per execution.
- `task_records(execution_id PRIMARY KEY, agent_id, sequence, revision, record_json, exported_revision, export_error, updated_at)`.
- `messages.turn_ref TEXT` on `assistant` and `tool_call` rows (§8.4).
- `task_records` rows expire with their execution under Run's history
  retention.

### 8.2 Tool changes (CLI, MCP and socket parity)

**`resume.reason`**

- Optional, one of `rework`, `follow_up`, `next_step`. The CLI flag is
  `--reason`.
- It is stored on the new execution.
- The replay hash includes `reason` only when it is present, so hashes of
  existing replays without a reason do not change. An exact replay with a
  different reason is an intent mismatch, like any other changed field.

**`start.replaces`**

- Optional: the `agent_id` this new agent replaces (escalation to another
  model, or a retry). It is accepted on `start` and on each `start-batch`
  job. The CLI flag is `--replaces`.
- Validation:
  - the named agent exists;
  - the caller could `resume` it;
  - its latest execution is terminal;
  - it has not already been replaced.
- Errors: unknown agent, `replaces_not_terminal`, `already_replaced`.
- The replay hash includes `replaces` only when it is present.
- Effect: the new execution stores `replaces_agent_id`, and the replaced
  agent's latest execution record is re-projected with
  `replaced_by_agent_id`.

**`rate`** (new)

```json
{"agent_id": "ag-20261203-105322-cdd7329fb6", "verdict": "reject", "reason": "wrong_solution", "note": "≤200 chars", "sequence": 2}
```

| Argument | Meaning |
| --- | --- |
| `agent_id` (required) | public agent id; an old execution alias is also accepted |
| `verdict` (required) | `accept` or `reject` |
| `reason` | `verdict_reason` enum, allowed with either verdict |
| `note` | at most 200 characters, no control characters. It stays in Run and is never exported. |
| `sequence` | the execution to rate. The default is the agent's latest execution, which must be terminal. |

- CLI: `agent-run rate <AGENT_ID> <accept|reject> [--reason R] [--note TEXT] [--sequence N]`.
- Authorization is the same as `resume` for that agent.
- Errors: unknown agent, `sequence_not_found`, `not_terminal`, `invalid_reason`,
  `invalid_note`.
- Result: `{agent_id, sequence, verdict, reason, replaced, rated_at}`, where
  `replaced` is true when an earlier, different verdict was overwritten.
- `rate` is an idempotent upsert with no request id. Repeating the same
  verdict, reason and note changes nothing and does not bump the revision. A
  different value replaces the verdict and bumps the revision.
- Rework is not a verdict. Fix rounds are `resume reason=rework`.

### 8.3 Projection and exporter

**Projection.** Run projects a record at the terminal commit and on the
triggers in §2, reading its own tables the way `run_stats::project` does.

**Configuration.** `[stats] socket = "/run/agent-stats/read.sock"` and
`export = false` by default. `export = true` enables the exporter.

**Exporter.** It runs in Run's maintenance loop, at most every 15 s, and
sends one `record_task` per connection, sequentially:

- **Selection.** Up to 20 rows per pass where `exported_revision < revision`
  and `export_error` is null, oldest `updated_at` first.
- **Success.** The results `inserted`, `updated`, `unchanged`, `stale` and
  `expired` (§11) set `exported_revision` to the revision sent. A row revised
  in the meantime stays pending.
- **Retryable errors.** `busy`, `write_timeout`, `write_failed`, socket
  connect, read or timeout failures, and an unreachable Stats: back off
  exponentially from 5 s to 5 min, then resend the same revision. An effect
  that is unknown after `write_timeout` is safe, because the resend returns
  `unchanged`.
- **Permanent errors.** `not_permitted`, `unsupported_version`,
  `unsupported_record_version`, `invalid_record`, `invalid_time`,
  `invalid_consistency` and `revision_conflict` set `export_error` to the
  code and count it. The row is retried only after a new revision or a Run
  upgrade.
- **Backfill.** On first enable, Run projects revision 1 for every retained
  terminal execution that has no record. Those records have null turn
  metrics (§7.1).
- **Recovery.** An operator command resets `exported_revision = 0` for
  retained rows since a date, to repopulate a Stats database that was lost.
- **Coverage target.** A terminal execution reaches Stats within 2 minutes.
  Revisions that arrive after Run's history expiry (14 days or 100 lineages)
  are lost; this is accepted.

### 8.4 `turn_ref`

`turn_ref` is set on `assistant` and `tool_call` rows. It must identify one
model response, which is one API call, and never a user turn.

| Harness | `turn_ref` |
| --- | --- |
| `claude-code` | the native `message.id`. The batched lines 20–26 of the GLM reference transcript share one id. |
| `opencode` | the assistant message id of the tool part. **[FIXTURE]** If one assistant message spans several model steps (`step-start` and `step-finish` parts), use `<messageID>#<step index>`. |
| `codex` | null in v1. The turn id is a user turn and item ids are per item. **[FIXTURE]** Look for a per-response id. |

### 8.5 UserPromptSubmit reminder

At most one line is added to the orchestrator session's UserPromptSubmit
context. The context keeps its changed-only rule.

```text
Unrated: ag-20261203-105322-cdd7329fb6 (glm-5.4, C), ag-20261203-111502-0a1b2c3d4e (claude-sonnet-5-5, -) — agent-run rate <id> accept|reject
```

- An entry is `<agent_id> (<model>, <tier letter or ->)`. Entries are joined
  by `, `, and the line ends with ` — agent-run rate <id> accept|reject`.
- **Candidates** are agents whose latest execution meets all of these:
  - it belongs to this orchestrator session;
  - `status = succeeded`;
  - it has no verdict, no later execution and no replacement;
  - `finished_at` lies in [now − 48 h, now − 10 min];
  - `rate_reminded_at` is null.
- At most 3 entries are shown, oldest `finished_at` first, with ties broken by
  `agent_id`. Run sets `rate_reminded_at` on each named execution when it
  emits the line, so each execution is named at most once.
- The line is at most 512 bytes. Trailing entries are dropped until it fits,
  but at least one entry is kept. With no candidates there is no line.

## 9. Task units and outcomes (Stats, read time)

**Units.**

- For one `agent_id`, order the stored records by `sequence`. A record whose
  `resume_reason` is null, `follow_up`, `next_step` or `unknown` starts a
  unit. A record whose `resume_reason = rework` belongs to the unit of record
  `sequence − 1`.
- The unit is the contiguous chain of stored records from its start. The
  unit's **start** S is its first record and its **last** L is its final
  record. The rework count is `R = (number of records in the unit) − 1`.
- A unit whose start record is absent (expired or never exported) is not
  counted at all. This includes a rework record whose predecessor is
  missing.
- The unit's group key (harness, provider, model, effort, tier) and its
  window membership both come from S: a unit is in a window when
  S.`finished_unix_ns` is.

**Outcome.** The first matching rule wins:

| # | Condition | Outcome | Score |
| --- | --- | --- | --- |
| 1 | L.`next_resume_reason = rework`: a fix round was admitted but its record is not stored yet. Any verdict on L is already superseded. | `pending` | — |
| 2 | L.`verdict = accept`, R = 0 | `accepted_first_pass` | 1 |
| 2 | L.`verdict = accept`, R ≥ 1 | `accepted_after_rework` | 0.5 |
| 2 | L.`verdict = reject` | `rejected` | 0 |
| 3 | L.`replaced_by_agent_id` is non-null | `replaced` | 0 |
| 4 | R ≥ 1 and L.`status = succeeded` | `reworked` | 0.5 |
| 5 | L.`status` is `failed` or `timed_out` and L.`failure_kind` is model-attributable (§3) | `failed` | 0 |
| 6 | L.`status = succeeded`, R = 0, and now − L.`finished` ≥ 72 h | `implicit_ok` | — |
| 7 | L.`status = succeeded`, R = 0, and now − L.`finished` < 72 h | `pending` | — |
| 8 | otherwise: non-model failures, `cancelled`, `lost` | `no_signal` | — |

- A verdict on a record other than L is superseded by the rework that
  followed it and is ignored.
- **Rated** outcomes are `accepted_first_pass`, `accepted_after_rework`,
  `reworked`, `rejected`, `replaced` and `failed`. They enter `mean_score`.
- **Unrated** outcomes are `implicit_ok`, `pending` and `no_signal`. They are
  excluded from rates and from `mean_score`.
- `implicit_ok` is reported on its own and is never counted as accepted.
- A unit started by `unknown` is treated like any other unit start, and
  `unknown` itself never makes an outcome negative.

**Derived ratings (compatibility with `model_stats.ratings` and `ratings`).**

- The `ratings` table gets a new column `source`: `explicit` for the existing
  `rate_result` path, `run` for rows derived from task records.
- After each stored record, Stats recomputes the agent's latest unit that has
  an L verdict. It upserts the `ratings` row keyed by `agent_id`, but never
  over a row whose `source` is `explicit`:
  - `accept` with R = 0 becomes `accepted` (no reason);
  - `accept` with R ≥ 1 becomes `accepted_after_fixes` with `rounds = R`;
  - `reject` becomes `rejected` with `rounds = R`.
- `reason` is taken from `verdict_reason`. Model, provider, effort and tier
  come from S. `note` and `checks` are null.
- `rate_result` always overwrites the row and sets `source = explicit`.
- Outcomes without a Run verdict (`replaced`, `reworked`, `failed`,
  `implicit_ok`) are not written to `ratings`.

## 10. Cost per task (Stats, read time)

`prices_file` (Stats config) defaults to `/etc/agent-stats/prices.toml`. The
file is optional. The numbers below are illustrative, not real prices:

```toml
# Owner-maintained API list prices, USD per 1,000,000 tokens.
version = 1

[[model]]
model = "claude-opus-5-5"      # exact record `model`
input = 5.00
output = 25.00
cache_read = 0.50
cache_write = 6.25

[[model]]
model = "glm-5.4"
provider = "zai"               # optional; an entry with the record's provider wins over a provider-less entry
input = 1.00
output = 3.20
cache_read = 0.20              # cache_write omitted: unpriced
```

**Validation.**

- `version = 1`.
- In each entry, `model` is a label and `provider` is an optional label.
- `input` and `output` are required finite numbers ≥ 0. `cache_read` and
  `cache_write` are optional finite numbers ≥ 0.
- Duplicate `(model, provider)` pairs and unknown keys are rejected, and so is
  a file over 64 KiB.

**Loading.**

- The file is read at start.
- Before a read, Stats re-reads it when its size or mtime changed, checking at
  most once per 10 s.
- An invalid file keeps the previous valid table, or no prices at start, and
  increments the `prices_invalid` counter.
- `status` reports `prices_loaded` (bool) and `prices_entries`.

**Computation.**

```text
cost_usd = (input_tokens × input + output_tokens × output
          + cache_read_tokens × cache_read + cache_write_tokens × cache_write) / 10^6
```

- Lookup: the entry for `(model, provider)` if one exists, otherwise the
  entry for `(model)`, otherwise the record is unpriced.
- `cost_usd` is null when:
  - the record is unpriced;
  - `input_tokens` or `output_tokens` is null;
  - a token kind with a count > 0 has no price.
- A null `cache_read_tokens` or `cache_write_tokens` contributes 0.
- `reasoning_tokens` are never added, because `output_tokens` already
  includes them.
- `priced` is the number of records with a non-null `cost_usd`.
- Prices apply retroactively to every record still stored, which covers 30
  days. Folded daily aggregates keep the cost computed at fold time (§13).
- Long-context price tiers are not modeled in v1.
- `harness_cost_usd` is reported separately and never substitutes for
  `cost_usd`.

## 11. Stats write op `record_task`

**Request.**

```json
{"version":1,"op":"record_task","record":{ /* task record v1 */ }}
```

**Authorization.**

- New config `task_writer_uids = [<uid>, …]`, empty by default.
- Only exactly these peer UIDs may call `record_task`. The service user is not
  implicit, and an empty list disables the op.
- A UID that appears only in this list is admitted to the socket (like
  `rating_uids`) and may call `record_task` and nothing else. Any other op
  from it returns `not_permitted`.
- Other peers get `not_permitted`, and the `denied_task_writes` counter
  increments.

**Frame.** Authorization uses the kernel peer UID before any byte is read. For
a peer in `task_writer_uids` the request frame limit is 65,536 bytes
including LF. For every other peer it stays 4096.

**Processing.**

1. Validate before queueing, in order:
   - `version` must be 1;
   - `record.record_version` must be a known version;
   - the schema (`schemas/task-record.v1.json`): required keys, no unknown
     keys, types, enums, label patterns, bounds;
   - times: parseable ns, not more than 300 s in the future, rule 7 of §4;
   - the cross-field rules of §4.
2. If `finished_unix_ns < now − 30 d`, reply `expired` and store nothing.
3. Queue the record to the single writer. A full queue returns `busy` with no
   effect. In one transaction, keyed by `(agent_id, sequence)`:
   - no row: insert, result `inserted`;
   - stored revision < sent: replace, result `updated`;
   - same revision and an equal parsed JSON value: result `unchanged`, no
     write;
   - same revision and a different value: error `revision_conflict`, no
     write;
   - stored revision > sent: result `stale`, no write.

   `inserted` and `updated` also refresh the derived rating (§9) in the same
   transaction.
4. Reply after the commit. A missing confirmation within 2 s returns
   `write_timeout`, whose effect is unknown, so the sender resends the same
   revision.

**Success reply.**

```json
{"version":1,"ok":true,"data":{"agent_id":"ag-…","sequence":2,"revision":3,"result":"updated","stored_revision":3}}
```

**Errors** use the existing envelope `{"version":1,"ok":false,"error":"<code>"}`:

| Code | Meaning | Effect |
| --- | --- | --- |
| `invalid_request` | bad frame or JSON, missing `record` | none |
| `unsupported_version` | envelope `version` is not 1 | none |
| `not_permitted` | peer not in `task_writer_uids` | none |
| `unsupported_record_version` | Stats does not know `record_version` | none |
| `invalid_record` | schema violation | none |
| `invalid_time` | unparseable, future or inverted times | none |
| `invalid_consistency` | a cross-field rule of §4 failed | none |
| `revision_conflict` | same revision, different content | none |
| `busy` | writer queue full | none |
| `write_timeout` | no commit confirmation in 2 s | unknown |
| `write_failed` | storage error, including disk full | none |

**Storage.** Stats stores the validated record as canonical JSON (sorted
keys) plus whatever indexed columns 5.4 needs, at least `finished_ns`,
`agent_id`, `model` and `received_ns`. Reads return the stored values
unchanged.

**Status counters.** `tasks_inserted`, `tasks_updated`, `tasks_unchanged`,
`tasks_stale`, `tasks_expired`, `tasks_invalid`, `denied_task_writes`,
`tasks_folded`, `ratings_folded`, `prices_invalid`. `status` also returns
`task_record_versions: [1]`.

## 12. Read ops `task_stats` and `task_list`

Both are socket reads, authorized like `model_stats` (service user and
`allowed_uids`).

### 12.1 `task_stats`

```json
{"version":1,"op":"task_stats","window":"30d","group_by":"model+tier","model":"glm-5.4","tier":"C"}
```

**Parameters.**

- `window`: `24h`, `7d`, `30d`, `90d` or `365d`.
- `group_by`: `model`, `model+tier`, `model+effort`, `provider+model` or
  `harness+model`.
- `model`: optional exact filter.
- `tier`: optional, a tier letter or `"none"` for untiered records.

**Window membership.** A record is in the window when `finished_unix_ns ∈
[start, now]`. A unit is in it when its start record is (§9).

| Window | `start` | Data | `percentile_method` |
| --- | --- | --- | --- |
| ≤ 30d | now − W | stored records only | `exact`: linear interpolation at rank (n−1)p, as in `model_stats` today |
| 90d, 365d | the first UTC day boundary ≥ now − W | stored records plus daily aggregates of days with day start ≥ `start` | `log_buckets_1pct`: stored values are folded into the same histograms, so one method covers the response |

The fold-and-delete pass is one transaction, so each record is counted
exactly once, either as a row or in an aggregate.

**Response.**

```json
{"version":1,"ok":true,"data":{
  "window":"30d","group_by":"model+tier","window_start_unix_ns":"1793720000000000000",
  "percentile_method":"exact","outcome_rules":1,"metrics_versions":[1],
  "groups":[{
    "key":{"model":"glm-5.4","tier":"C"},
    "count":41,
    "status":{"succeeded":35,"failed":4,"timed_out":0,"cancelled":1,"lost":1},
    "finish_status":{"done":33,"partial":2,"blocked":1,"failed":2,"none":3},
    "success_rate":0.875,
    "dist":{
      "wall_s":{"count":40,"mean":512.3,"p10":120.0,"p50":410.2,"p90":1190.5},
      "model_s":{}, "tool_s":{}, "idle_s":{}, "api_s":{},
      "input_tokens":{}, "output_tokens":{}, "reasoning_tokens":{}, "cache_read_tokens":{},
      "model_calls":{}, "tool_calls":{}, "cost_usd":{}
    },
    "priced":39, "cost_usd_total":12.31,
    "quota_pct":{"5h":{"tasks":30,"mean":1.9,"p10":0.4,"p50":1.2,"p90":4.8,"basis":"model_calls",
                       "cycles_min":6,"validation_n":11,"median_rel_error":0.31,"upper_bound":false}},
    "outcome":{"units":33,"rated":21,"accepted_first_pass":12,"accepted_after_rework":2,"reworked":3,
               "rejected":2,"replaced":1,"failed":1,"implicit_ok":7,"pending":3,"no_signal":2,
               "mean_score":0.69,"mean_rework_rounds":0.42},
    "work":{"tool_calls":{"n":40,"sum":3100,"mean":77.5,"p50":71.0},
            "batched_turn_share":{"n":38,"pooled":0.27,"p50":0.25}}
  }]
}}
```

Group fields:

- **`key`** holds `model` and the requested dimension, with null for a
  missing tier, effort or provider. Groups are sorted by key.
- **`count`** is the number of records (executions). `status` and
  `finish_status` count records, and `finish_status.none` counts null finish
  statuses.
- **`success_rate`** = `succeeded / (count − cancelled)`, or null when the
  denominator is 0.
- **`dist`** objects are per record and use `{count, mean, p10, p50, p90}`,
  all null when `count = 0`.
  - Times are in seconds: record ms / 1000.
  - `cost_usd` is computed by §10. `cost_usd_total` is the sum over priced
    records.
  - Null values are excluded, so each distribution has its own `count`.
- **`quota_pct`** is keyed by period label (§13.2). A label is present only
  when at least one task in the group has an estimate. It always uses records
  from the last min(W, 30 d).
- **`outcome`**:
  - it counts the units of §9;
  - `rated` is the sum of the six rated outcomes;
  - `mean_score` is taken over rated units, null when `rated = 0`;
  - `mean_rework_rounds` is the mean R over all counted units.
- **`work`** has an entry for each §7 metric: `{n, sum, mean, p50}`, where `n`
  counts non-null values. `p50` is exact for windows ≤ 30d and null for
  longer windows. `batched_turn_share` is derived:
  - `pooled` = Σ`batched_turns` / Σ`turns_with_tools`;
  - `p50` is the median of the per-record shares, null beyond 30d;
  - `n` counts records with `turns_with_tools > 0`.

**Errors.**

- `invalid_window`, `invalid_group_by`, `invalid_model`, `invalid_tier`.
- `query_too_large` when the request touches more than 100,000 stored
  records, more than 1024 groups, or a response of 1 MiB or more.

### 12.2 `task_list`

```json
{"version":1,"op":"task_list","limit":20,"cursor":"1796312800000000000:2:ag-…","model":"glm-5.4","agent_id":null,"tier":"C"}
```

**Parameters.**

- `limit` is 1–100, default 20.
- `model`, `agent_id` and `tier` are optional exact filters.
- `cursor` is `<finished_unix_ns>:<sequence>:<agent_id>`, split on the first
  two `:` because `agent_id` may contain `:`.

**Behavior.**

- Records are returned newest first, ordered by `(finished_ns, sequence,
  agent_id)` descending.
- Only stored records (the last 30 days) are listed.
- Response: `{"tasks":[…],"next_cursor":"…"|null}`. Each item is the stored
  record plus:
  - `received_unix_ns`;
  - `cost_usd`, computed at read time;
  - `unit`: `{start_sequence, outcome, score}`, where `score` is null for
    unrated outcomes; `unit` is null when the unit start is absent.

**Errors:** `invalid_limit`, `invalid_cursor`, `invalid_model`,
`invalid_agent_id`, `invalid_tier`.

### 12.3 `quota_calibration`

```json
{"version":1,"op":"quota_calibration"}
```

This op returns `{"keys":[…]}`. Each entry has:

- `quota_key`, `period_label`, `period_seconds`;
- `driver` (`usd` or `model_calls`), `k` (pp per USD or per model call),
  `cycles`, `k_cv`;
- `validation_n`, `median_rel_error`, `p90_rel_error`;
- `upper_bound`, `last_reset_unix_ns`.

## 13. Retention, folding and quota estimates

### 13.1 Retention and folding (owner decision 2)

**Task records.**

- Records are kept in full for 30 days by `finished_ns`, with an inclusive
  boundary. Reads enforce the window whatever the state of the expiry pass.
- The expiry pass handles up to 512 records per pass. In one transaction it
  folds each expiring record into its daily aggregate and deletes it.

**Daily aggregates** (`task_day`).

- Key: UTC `day_ns` of `finished_ns`, `harness`, `provider`, `model`, `tier`,
  `effort`. `''` stands for null in key columns.
  - This adds harness and provider to the owner's model×tier×effort key. Both
    have low cardinality, and they keep the `provider+model` and
    `harness+model` groupings working beyond 30 days.
- Kept 400 days.
- Contents:
  - `count`, the `status` and `finish_status` counts, and `priced`;
  - for each `dist` metric of §12.1: `n`, `n_zero`, `sum`, and a histogram of
    the positive values;
    - histograms use step 1a's 1%-relative log-bucket encoding, shared code
      (γ = (1+0.01)/(1−0.01), index ⌈log_γ v⌉);
    - the encoding must represent values below 1, for example USD and
      seconds;
    - quantiles are read at rank (n−1)p over `n_zero` zeros followed by the
      histogram;
  - `cost_usd`'s histogram and sum, priced at fold time;
  - outcome counts and `score_sum` for units whose start record is the record
    being folded. The rest of the unit is still stored, so the outcome is
    final, except that a still-`pending` unit folds as `no_signal`;
  - `rework_rounds_sum`;
  - for each work metric, `n` and `sum` only, so medians are not kept beyond
    30 days.
- Quota estimates are not folded, because `quota_pct` covers 30 days at most.

**Ratings.**

- `ratings` rows are kept in full for 30 days by `updated_ns`. This replaces
  the current 90 days.
- At expiry they fold into `rating_day`, kept 400 days. Its key is `day_ns`,
  `provider`, `model`, `tier`, `effort`, `source`, and it holds the
  `accepted`, `accepted_after_fixes` and `rejected` counts, `rounds_sum`, and
  `reasons` as a JSON map of reason to count.
- `model_stats.ratings` reads the rows. If `model_stats` gains windows longer
  than 30 days, it also adds the `rating_day` days inside the window.

### 13.2 Quota % per task (5.5, an estimate)

**Polling.**

- Every 5 minutes Stats reads Quota `pace_snapshot` through a new config key,
  `quota_socket`, which is off when absent. For each window with a quota key
  it records `remaining %` and `reset_at` in `quota_polls`, kept 30 days.
- Window period labels:
  - `5h` for a period of 18,000 s (Codex `min300` included);
  - `7d` for 604,800 s (`min10080` included);
  - `<n>s` for any other period.
- **[5.5]** confirm that the key equals Run's `attempt_quota_keys` format
  (`<account>::<lane>`) and that the account label matches Run's `account`.

**Cycles** (`quota_cycles`, kept 400 days).

- A cycle is one `(quota_key, window, reset_at)`.
- It is finalized 2 h after `reset_at`, so that records of tasks spanning the
  reset can arrive. Finalization stores:
  - `consumed_pp` = first observed remaining − last observed remaining;
  - `coverage` = observed span / period;
  - `max_rise`, the largest increase between consecutive polls;
  - the drivers summed over the observed span:
    - `D_usd`, cost at the prices current at finalization;
    - `D_calls`, `model_calls`.
- A task contributes to D when `quota_keys` contains the cycle's key. A task
  that overlaps the span partially contributes `driver × overlap / wall`.
- A cycle is **well covered** when all of these hold:
  - `coverage ≥ 0.8`;
  - `consumed_pp ≥ 2`;
  - D > 0;
  - `max_rise ≤ 1` pp;
  - no overlapping task has a null driver.

  Its `k = consumed_pp / D` is computed per driver.

**Calibration** per `(quota_key, period_label, driver)`:

- `k` = the median of the last 8 well-covered cycles. At least 3 are
  required; otherwise there is no estimate.
- `k_cv` = MAD / median over those cycles.

**Driver choice** per `(quota_key, period_label)`:

- Use the driver with the lower `k_cv`. A tie, or `model_calls` being
  unavailable (Codex), selects `usd`.
- This generalizes the plan's GLM rule: GLM keys are where `model_calls`
  is expected to win.

**Estimate.**

- `quota_pct(task, label)` = driver(task) × current k.
- When several of the task's keys share a label (for example a shared 7d
  window and a model-scoped 7d window), the largest value is used.
- The current k is applied to old tasks, so plan or limit changes show up
  only after calibration catches up.

**Validation.**

- A solo interval is the span from the poll before a task's start to the poll
  after its finish, when:
  - no other task record with the same quota key overlaps it;
  - remaining % dropped by ≥ 2 pp.
- The prediction uses k from cycles strictly before the interval's cycle
  (leave-one-out).
- `rel_error = |predicted − observed| / observed`. Stats keeps the median and
  p90 per `(quota_key, label)`.

**Reporting.**

- `basis` is the driver of the contributing keys, or `mixed`.
- `cycles_min` is the minimum `cycles` over contributing keys.
- `validation_n` is the sum over distinct contributing keys.
- `median_rel_error` is the median, over the group's estimated tasks, of
  their key's median error; null without validation.
- `upper_bound` is true when any contributing account is shared with the
  owner (`owner_reserve = true` in Quota). The owner's own use inflates k.
  **[5.5]** confirm where Quota exposes `owner_reserve`.
- Hub labels `quota_pct` as an estimate and shows `median_rel_error` next to
  it.

## 14. Versioning and compatibility

**Protocol.** The socket protocol stays at version 1. `record_task`,
`task_stats`, `task_list` and `quota_calibration` are additive ops. Older
clients ignore them, and Hub already ignores unknown response fields.

**Record versions.**

- `record_version` changes for any change to the record's keys or types.
- Stats accepts every version listed in `status.task_record_versions`.
- Run sends the newest version that Stats lists, and holds exports while
  Stats reports none.
- Adding a key requires a new version, because unknown keys are rejected.

**Definition versions.**

- `metrics_version` changes when a §5–§7 definition changes. Stats does not
  split groups by it and reports the versions seen in `metrics_versions`.
- `outcome_rules` (Stats) changes when §3's failure list or §9 changes.

**Release order.** Stats with tasks first (idle until Run exports), then Run
with `export = false`, then enable export, then Hub. Hub 5.6 starts from
fixtures shaped like §12.

**Steps and checks.**

| Step | Must show |
| --- | --- |
| 5.1 | Run parity for the new fields on CLI, MCP and socket; the replay hash is unchanged for requests without `reason` or `replaces`; `turn_ref` on Claude fixtures, including the batched lines 20–26; all [FIXTURE] items resolved |
| 5.2 | Records validate against the schema; all §4 cross-field rules hold; the parity check of §7.4; null availability per §7.4; a fixture for each harness |
| 5.3 | Exporter result handling and backoff; resend after `write_timeout` returns `unchanged`; backfill; reminder selection, cap and once-only rule |
| 5.4 | Every `record_task` result and error code; idempotency under replay and reordering; fold-and-delete atomicity and no double count across the 30-day edge; derived ratings never overwrite `explicit`; `prices.toml` validation and lookup precedence |
| 5.5 | Cycle finalization, the well-covered filter, driver choice, leave-one-out validation, `upper_bound` |
| 5.6 | Rendering of nulls, `percentile_method`, `implicit_ok` shown apart from accepted, `quota_pct` labeled as an estimate |

## 15. Open confirmations

| # | Item | Owner | Default until confirmed |
| --- | --- | --- | --- |
| F1 | OpenCode tool names and input fields (§6.2), read `offset` base, default read length | 5.2 | the table as written |
| F2 | OpenCode `turn_ref`: message id versus step granularity (§8.4) | 5.1 | message id |
| F3 | Codex per-response id for `turn_ref` | 5.1 | none: turn metrics and `model_calls` are null |
| F4 | Codex journaled `command` string form (§6.3 step 1) | 5.2 | the unwrap rule handles both |
| F5 | Codex `inputTokens` includes cached tokens; `outputTokens` includes reasoning (§4.1) | 5.2 | yes, the OpenAI convention |
| F6 | Codex and OpenCode worker-protocol tool names (§6.1) | 5.2 | `agent_run_worker/*`, `agent_run_worker_*` |
| F7 | Whether Claude subagent inner calls are journaled (§6.1) | 5.1 | counted |
| F8 | Codex output polling (`write_stdin`) is visible (§6.2) | 5.2 | shell polls only |
| F9 | Run journal content cap ≥ 20,000 bytes (§7.3) | 5.2 | `content_complete = 0` also counts as huge |
| F10 | Live failure-kind catalog versus the model-attributable list, and the `partial` → `status` mapping (§3, §4) | 5.2 | the list as written |
| F11 | Whether Claude `num_turns` equals the count of distinct `message.id` | 5.2 | both are reported |
| F12 | Quota key and account label match; source of `owner_reserve` (§13.2) | 5.5 | key equality is assumed |

## 16. Owner decisions applied (2026-12-03)

1. Stats stores the Run account label: the record's `account` and
   `quota_keys`.
2. Retention: task records and ratings are kept in full for 30 days, then
   folded into daily aggregates kept 400 days (§13.1). Aggregates use step
   1a's histogram.
3. A resume without a reason is `unknown` and is never a failure (§3, §9).
4. `implicit_ok` is reported separately and is not counted as accepted (§9,
   §12.1).
5. There is no diff-to-main signal; 5.8 is dropped.
6. There is no GLM enforcement hook in this contract.
