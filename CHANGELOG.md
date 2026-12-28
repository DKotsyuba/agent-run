# Changelog

All notable changes are documented here. Versions follow Semantic Versioning.

## Unreleased

## 0.44.5

- Finished runs of Claude Code workers keep their token usage and cost. After an accepted finish Run waited 2 seconds for Claude's final result, the only place that reports usage; Opus and Sonnet usually need longer to write their closing reply, so most of their runs, and DeepSeek runs through Claude Code, were recorded without usage. Run now waits up to 15 seconds and still ends the run as soon as the result arrives. Runs already recorded without usage stay that way.
- Rust 1.101.0 builds and checks the project. New dependency releases are resolved
  only after they are a week old. Unused dependencies fail the lint check. Release
  binaries no longer contain build machine paths.

## 0.44.4

- Finished Claude runs can be resumed again when Claude Code repaired a tool call's input before recording it, for example `path` to `file_path` or a trimmed trailing space. The history check took the repair for a changed call and recorded no seal. It no longer compares the input of repeated calls; the name, the other fields and the seal digest are still checked. Runs that already finished without a seal stay unresumable.
- A resume refused because the parent has no history seal now names the recorded cause.

## 0.44.3

- An idle broker no longer scans the whole process table many times a second. After a launch lost before its process was recorded, every one-second pass looked again for the MCP discovery processes of that launch, although they were already confirmed gone. On a server with about 650 processes one such launch cost about a quarter of a CPU core, permanently. The first cleanup is unchanged, and a discovery process recorded later is still cleaned up.

## 0.44.2

- `agent-run answer` returns the answer of a failed run again, for example one a worker finished as `partial`. It stopped with `AnswerIntegrityError` ("broker returned invalid answer evidence") because the reply also says why the run failed. An answer of a failed run too large for one socket reply now keeps its metadata too, instead of ending as `response exceeds maximum size`.
- `cargo xtask check` refuses code that writes text into an agent session without Agent Bridge (`scripts/check-bridge-only.sh`); reviewed exceptions are listed in `bridge-only.allow`.

## 0.44.1

- A fresh start no longer waits for a disk flush after every file of its new home. On Linux the home is written first and flushed once, concurrently, before its identity is sealed; moving its skills into the shared store works the same way before the layout is committed. With 90 skills on a disk where one flush takes about 9 ms, both steps together take about 1 second instead of about 30. What survives a crash or power loss is unchanged, and so are the files on disk. The first start after a skill changes still publishes that skill to the shared store with a flush per object. macOS is unchanged.

## 0.44.0

- OpenCode launches with many skills start again: OpenCode 2.6.6 lists its skills in the background, after the managed agent, so Run now waits up to 30 seconds for every selected skill. It compared the first, incomplete list and ended the launch as `runtime_contract_rejected` ("OpenCode selected skill differs from its frozen asset"). A duplicate or foreign skill is still refused.
- Agent Run prints no text into an owner's chat itself; Agent Bridge is the only delivery path. `hook bind` now always prints `{}` and exits 0, with or without `--quiet`: it still binds and records a restart caller, and a failure goes to the Run log (`hook_bind_failed`). `hook context` is retired: it prints `{}`, exits 0 and reads no state, so an old hook file does not block a prompt. Configure `hook bridge-pull` as a Bridge producer to keep active-agent context and binding confirmations, see [Bridge pull hook and binding](docs/api.md#bridge-pull-hook-and-binding). `hook bridge-pull` and the explicit `context` command are unchanged.
- **Breaking: only Agent Bridge writes instructions into a live worker, so a new run needs Bridge.** `start`, batch and managed enrollment and `resume` refuse with `bridge_required` unless `[delivery.bridge]` has `observation_token_file`, each harness environment has `BRIDGE_NATIVE_OWNER_CHANNEL` and `BRIDGE_NATIVE_OWNER_DIRECTORY`, and the harness has its `bridge-hook` (OpenCode: the Bridge plugin). There is no fallback. A host without Agent Bridge can no longer start runs. `agent-run doctor` reports the missing setting, owner settings and hook as errors. See [Instructions through Bridge](docs/architecture.md#instructions-through-bridge).
- **Breaking: `delivery.bridge.worker_input = "direct"` and `[memory_brief] delivery = "run"` no longer load.** `"bridge"` is the only value of both and the default, so a configured Bridge needs no extra setting and existing `"bridge"` lines keep loading. Delete any `"direct"` or `"run"` line when upgrading. A worker receives the memory brief only while `[memory_brief] pull_generation` is set; a configuration without it now gets no brief, where earlier releases appended one by default. `budget_bytes`, `binary` and `timeout_ms` are accepted and have no effect.
- The code that wrote instructions and the memory brief into a worker itself is removed. Install this release while no agent is active: an execution still recorded `direct` or `direct_no_carrier`, or without a recorded route, receives no instruction, is refused with `bridge_required` if it is relaunched, and is never written to directly. Its answer, transcript and stored rows stay readable.
- Research-only roles and managed attempts are refused before the harness starts when Bridge does not register their supervised session (it is stopped, older, or refuses the account). No launch records `direct_no_carrier` any more.
- **A lineage launched with a Run-delivered memory brief can no longer be continued.** `resume` refuses before anything is stored or started and asks for a new run that references the previous agent id; its answer, transcript and workdir stay readable. A schema-1 run on a schema-1 home is refused likewise. Every other lineage continues on the Bridge route, also when its parent ran on `direct`. `agent-run restart` therefore cannot bring back a running worker of the two refused kinds.
- `install.sh` no longer keeps its scratch directory or holds its output open when its download watchdog is stopped at an unlucky moment.

## 0.43.0

- With `delivery.bridge.worker_input = "bridge"`, new research-only and managed launches of Codex and Claude Code receive Agent Run's instructions through Agent Bridge when Bridge offers supervised sessions. The supervisor binds an owner socket after the spawn and registers the session itself, so nothing enters the worker, and Bridge accepts only Agent Run's own events for it. The owner-v2 socket of a managed attempt is unchanged. Ordinary Bridge messages of other producers no longer reach a registered managed session and are refused as `recipient_restricted`; Agent Pool's messages are unaffected. With an earlier Bridge these launches record `direct_no_carrier` as before. The supervisor waits for the answer to a registration as long as Bridge may need, and a `worker_input_session_v1` event records why Bridge refuses one and when it takes it after all. See [Supervised sessions](docs/architecture.md#supervised-sessions).

## 0.42.0

- `hook bridge-pull` no longer answers `too_large` with nothing when a batch's binding confirmations or failures exceed the producer's byte limit: it keeps whole lines and counts the rest.
- Document the hook configuration that moves Run's chat context and binding feedback to Agent Bridge, what still happens while Bridge is stopped, and where the producer differs from the direct context hook.
- On the `bridge` route an instruction that was never published while Agent Bridge is down now waits as `bridge_unavailable`. It was reported as `waiting_for_session`, which points at a broken harness hook or plugin.
- Add `inject = { timeout_ms, pull_generation }` to `[delivery.bridge.opencode_plugin]`: new OpenCode launches render the Bridge plugin's `inject` option, so Agent Bridge can add queued messages and Pull producer items, such as agent-lsp diagnostics, to completed tool results. Absent by default, which renders the same homes and keeps snapshot digests. Set it only with the `bridge-hook` of Bridge 0.12.1 or later; an earlier hook holds every completed tool call for the whole timeout.
- With `delivery.bridge.worker_input = "bridge"`, new runs without an explicit finish receive `steer` and restart warnings through Agent Bridge instead of recording `direct_no_carrier`. Their owner socket takes only Agent Run's own instructions, `agent_integration` still reports `legacy_completion`, and the default `direct` setting gives them no socket. Such a run ends with its turn, so configure the `bridge-hook` for `UserPromptSubmit` too: Bridge delivers into a turn only after a prompt or tool hook reported it. Executions that recorded a route keep it. Harness environments without native owner settings stay direct.

## 0.41.2

- On the `bridge` route a Claude Code worker counts as idle only after it has read every instruction written during its last turn. Claude runs such an instruction as the next turn at once; Run called the worker idle in between, wrote a wait result into the running turn and could end the execution when its confirmation came too late. Without a confirmation the worker counts as idle after 5 seconds. The default `direct` route is unchanged.

## 0.41.1

- Codex workers start again when process watching is off: the check of the worker tools before the first turn expects the `wait` tool that such workers are served. Before, every explicit-finish Codex launch without `process_observation.watch_enabled` ended as `runtime_contract_rejected`.
- Qualify OpenCode 2.6.6 beside 2.3.0 and 2.0.28, including mapped providers and effort variants. Run refused 2.6.6 as unqualified before any model input. 2.6.6 loads its configuration in the background, so Run now waits up to 30 seconds for the managed agent. It also keeps tool calls and text in a new `session_part` table: the continuation seal covers those rows, refuses unsettled or misfiled ones, and refuses a session marked to be woken by the next server. Sessions written by 2.3.0 do not continue under 2.6.6. In 2.6.6 a foreground shell command that outlives its timeout keeps running in the background instead of being terminated.

## 0.41.0

- `steer` accepts an optional `request_id`. Repeating it with the same text returns the first command's current receipt, including its result once known; other text is refused as `RequestConflict`. The receipt now names the input `route`.
- Add `delivery.bridge.worker_input = "bridge"`: Agent Bridge delivers `steer`, restart warnings, wait results, process and native job notices and health pings into running Codex, Claude Code and OpenCode workers. The default stays `"direct"` and behaves as before. Every launch records its route in a `worker_input_route` event, and an execution keeps it. Launches without an explicit finish, research-only and IPC-isolated roles, managed attempts and harness environments without native owner settings stay direct (`direct_no_carrier`). `bridge` needs `observation_token_file`, a Bridge release that writes into a running turn and grants for urgent publication, delivery scopes and the `agent-run.*` kinds; `doctor` reports the gaps it can see.
- On the `bridge` route every instruction ends as delivered, not delivered or unknown (`accepted:null`), and an unknown one is never sent again. One event is written at most once, also across crashes of the supervisor or the service:
  - a write that the harness refused or that never left the supervisor goes back to Bridge; nothing is written when the start of a write cannot be recorded, and a write whose result cannot be recorded is never repeated;
  - a resumed execution first retires the earlier executions' instructions, waiting at most 5 seconds for Bridge;
  - a changed Bridge address or credential re-addresses an instruction only while Bridge does not hold it;
  - an instruction of an ended worker that Bridge cannot account for within 600 seconds ends as unknown, also after Bridge was removed from the configuration;
  - an unreadable stored instruction is reported once and skipped;
  - the terminal result lists `steer` instructions whose delivery is unconfirmed.
- `worker_input = "bridge"` is refused together with a Run-delivered memory brief, because Run adds its brief only to input it writes itself: use `[memory_brief] delivery = "bridge"` or `enabled = false`. A resumed lineage with a frozen Run-delivered brief stays direct.
- `restart` refuses to begin while workers on the `bridge` route run and Bridge does not answer. The new `restart --force` restarts anyway; those workers are interrupted without a warning and resume afterwards.
- Add `[memory_brief] delivery = "run" | "bridge"` and `pull_generation`. With `bridge`, Agent Bridge delivers the project memory brief of Codex and Claude Code workers through their `SessionStart` hook; Run renders `--pull-gen`, refuses a hook without Pull support and never fetches, appends or falls back. `run` with a generation supports a shadow comparison. The default stays `run`, renders the same homes and keeps snapshot digests; that direct path is legacy and will be removed after the cutover. The choice is frozen per lineage. OpenCode workers still receive no brief.
- Managed Pool and research homes keep the `SessionStart` Bridge hook, and no other operator hook, while a Pull generation is configured, so they do not lose the brief under `bridge`. Managed launches pin it with `bridge_hook_sha256`; Codex research launches verify through `hooks/list` that no other hook can run. Codex research outside Linux never carries the hook and refuses `bridge` delivery, because Bridge could queue messages into the registered session.
- `memory_brief_v1` events name the `delivery` path and the rendered `pull_generation`, and add the outcome `delegated`.
- Fix managed Codex launches being refused on codex-cli 0.177.1, 0.178.0 and 0.179.0. Run now writes the new default-on features `mcp_connection_sharing`, `mcp_lazy_stdio_startup` and `mcp_shared_repl_cwd` disabled for managed launches; features Run does not know are still refused while enabled.
- A brief hook that does not run is now visible: `memory_brief_v1` records outcome `failed` with reason `hook_failed` (managed Claude launches: non-zero or unsuccessful hook, no hook frame, or no response) or `hooks_disabled` (ordinary Codex whose checkout turns hooks off). The worker continues and the brief is not delivered another way. A managed Claude launch accepts exactly one brief hook start and its matching response before `system/init`, refuses a second hook there, and also records a failed hook after a compaction. Managed homes render the brief hook with a 10 s timeout so that a hanging hook does not fail the launch.
- Fix `agent-run hook bind --quiet` reporting failures into the host session through stderr and exit 2. It now always prints `{}` and exits 0 and records failures as `hook_bind_failed` in the Run log, or on stderr when the log drops the record. `hook bridge-pull` reports a restart wait that could not be recorded as a `run.bind_error` item instead of `unavailable`. `hook bind` without `--quiet` is unchanged.

## 0.40.0

- Add opt-in `agent-run hook bridge-pull [--transport codex_queue|claude_uds]`, a Bridge Pull v1 producer for root Codex and Claude Code sessions. It reads one request line and writes one reply line, answers the same way standalone or through the operator socket without falling back to legacy hook routes, uses an opaque session-bound cookie for changed-only context, and makes `shadow` read-only. OpenCode remains on the existing hook path.
- Add `agent-run hook bind --quiet`. It performs the same bindings and keeps failures and exit statuses, but prints `{}` instead of host context. Legacy `hook context` and `hook bind` behavior is unchanged.

## 0.39.10

- Configure a single harness without installing the others. Doctor checks executables only for harnesses referenced by providers.

## 0.39.9

- Avoid reporting a valid numeric Codex compaction limit as a plaintext secret in doctor.

## 0.39.8

- Fix offline rollback when the source and target stores have the same application rows. Rollback verifies the SQLite schema and can restore schema 49 from a verified 0.39.7 migration snapshot with its original applied record.
- Share the role projection between the model catalog and delegation guide. Guide recommendations use Quota pace and local eligibility, while admission reads Quota again when starting work.
- Remove retired provider-capacity and Codex version probes. Share the Linux peer environment and tracer checks between Run transports and cover owner-effect receipts with a fixture shared with Bridge.

## 0.39.7

- Root context observations are exposed through `list_agents`, `status` and `subagents` for Codex, Claude Code and OpenCode, independently of native child tracking. A completed Codex execution can use its retained root-thread token observation when a typed sample is unavailable. The context window and percentage stay unknown when the harness did not provide a matching limit.

### Upgrade

Schema 50 extends the context-sample source constraint for OpenCode and keeps existing samples and their ordering. Apply it with the offline paired `config migrate` procedure. To return to a schema-49 release, use `config rollback --snapshot <snapshot>` before switching to that release. Rollback restores the pre-upgrade store and config and refuses after subsequent writes have changed either.

## 0.39.6

### Added

- Subagent tracking (schema 49 adds the `subagents` and `context_samples` tables and `messages.subagent_id`). Each spawned native subagent becomes one `sa-…` row with label, role, model, effort, history, background flag, status, times, turn count, the spawn task, the final answer, usage and its transcript; children of children link to their parent (depth ≤ 16, ≤ 256 rows per attempt). Attribution is closed-world: unknown or foreign threads stay anonymous diagnostics. Rows still open when the attempt ends become `orphaned` with reason `root_finished`, `root_exited`, `cancelled` or `supervisor_lost`. Tracking never fails a run.
  - Codex (`codex_v1`): every child thread whose parent chain reaches the root thread; transcripts capped at 8 MiB or 20 000 rows per child.
  - Claude Code (`claude_v1`): a canonical role can set `subagents = true` to give its Claude Code workers the native `Agent` tool (default off). The flag is frozen into the resolved role (omitted when false, so existing role digests are unchanged); a resume is refused when the current role no longer opts in; research roles refuse it and managed Pool roles keep denying `Agent`. Rows come from `Agent` tool calls and the harness's `task_started`/`task_notification` frames; streamed child messages are the child's transcript and usage. Grandchildren are not streamed by Claude Code and carry status, task, report and the reported token total only. A root-level background child counts as an idle-health wait source.
- New read tool `subagents` (CLI `agent-run subagents <agent_id>`, MCP and socket): the depth-first tree of one execution, with task, final answer, usage, context and optional context history (`include_history`) and hidden review/compact threads (`include_hidden`). `docs/api.md` documents it as the Hub read contract.
- `transcript` and `transcript_exact` accept `subagent_id` (CLI `--subagent`). The id of one subagent selects its rows. `*` selects every row, each tagged with `subagent_id`. Without the selector only root rows are returned.
- Context-window usage. A sample is recorded per completed turn and per compaction, for the root and every tracked Codex child, and once per streamed Claude child at its end. `list_agents`/`status` rows gain `context` (current use), `subagents` (summary; omitted without tracking) and `usage_root`.
- Writer operations 143 `subagent_upsert` and 144 `record_context_sample` (supervisor lane).
- Operator guide topic `subagents`.

### Changed

- Subagent tokens now count in combined totals: `usage`, `run_stats`, cumulative usage and quota-facing numbers. `usage_root` keeps the root-only figures. Both harnesses report root usage without subagents, so nothing is double counted.
- An explicit-finish root cannot `finish` while spawned subagents are pending or running. The refusal names them (label and id) and tells the root to wait for them (or close or interrupt them when its tools allow) and then call `finish` again; nothing is recorded. The same refusal stops a Claude subagent's own `finish`, whose MCP call carries no subagent identity. A root process exit or a cancellation still closes the attempt and orphans the open rows.
- Default `transcript` output no longer includes Claude rows nested under a tool call (`parent_tool_ref`). Task metrics already excluded them.

### Upgrade

State schema 48 → 49 is additive. Like every schema bump it runs offline through the paired procedure: stop admission, let active agents finish, stop the broker and jobs, then run the new binary's `agent-run --home HOME config migrate --target-config <current config> --dry-run` and `--apply --from-release <resolved old release>`, and switch the release. Ordinary commands refuse a schema-48 home with `migration_required` until then. Historical executions read `tracking: unavailable`.

## 0.39.5

### Fixed

- OpenCode workers with a writing role can edit their workdir again. OpenCode 2.3.0 names an edited file inside the session (or detected project) directory by its path relative to the session directory, so the absolute `<workdir>/**` allow rule Run rendered never matched, and every edit failed with `Permission denied: edit`. Run now allows `edit` for every relative resource and denies absolute paths, `..` and `../*`. Edits inside the workdir succeed. Edits to an enclosing project directory, absolute paths (including granted read roots and skills) and secret files stay refused. A resume of an OpenCode session created by 0.39.4 or earlier with a writing role refuses because its frozen grants differ; start a new run instead.
- After a graceful `agent-run restart`, a resumed agent keeps the orchestrator binding of the agent it continues. A parent bound after its own admission (as host hooks bind workers) had no orchestrator in its frozen request, so its restart continuation started `not bound` and its completion never reached the original chat. The continuation now inherits the captured binding in its admission transaction, and its completion notice is queued to that chat.
- Offline state-migration snapshots under `<home>/migrations` (about 718 MiB each) no longer accumulate. The filesystem retention pass, which runs at broker startup and every hour, now keeps the two newest applied snapshots and removes older ones with their `.applied.json` records. It still also removes applied snapshots older than 14 days. A snapshot without an applied record is never removed, and nothing is removed while `migrations/in-progress.json` names an unfinished migration, recovery or rollback. Removal uses the existing checks: owner and `COMPLETE` verification, no link following, no mount crossing, and owner write restored only on the directory already judged removable.

### Added

- `[[providers.<id>.worker_instructions]]` entries with `file` and an optional `models` filter add further worker rule files on Claude Code and OpenCode providers, for example rules for one model only. Matching entries follow `worker_instructions_file` in declaration order and use the same validation, launch-time read and seal, so resumes keep the original text. A filter naming a model outside the provider refuses the configuration. Without entries, configuration snapshots are unchanged.

## 0.39.4

### Added

- `[harnesses.opencode]` accepts `plugins`. Each declared plugin directory must hold a regular `package.json` with a `name`, directory names must be unique, and links inside a plugin are refused. Run copies each plugin into the generated home as `opencode-plugins/<directory name>` (optionally limited by `plugin_snapshot_assets`) and lists the copy in the generated `opencode.json` after the Agent Bridge lifecycle plugin, so later changes to the source directory do not reach a sealed home and a tampered copy fails resume verification. Previously OpenCode refused every plugin.
- `plugin_options.<directory name>` on the OpenCode harness carries a TOML table that becomes the plugin entry's `options`; plugins without options are listed as a plain path. Options are refused on other harnesses, for undeclared names and for TOML datetimes, are capped at 64 KiB each, and enter configuration snapshots only as per-plugin digests (omitted when empty, so existing digests are unchanged). Managed attempt roles keep refusing plugins and plugin options.

## 0.39.3

### Fixed

- Run now cleans up the temporary files its workers leave in a workdir. Writable direct launches without an explicit `tmpdir` or `[worker_temp]` leaf no longer export the shared `<workdir>/.scratch` as `TMPDIR`; each agent gets its own leaf `<workdir>/.scratch/<agent_id>`, shared by its resumes and never by concurrent agents. Run records the leaf's identity in the agent's private directory, and the hourly filesystem retention pass removes it once every execution of the agent is terminal with released ownership and confirmed cleanup and one hour has passed since the last finish (so artifacts reported under `TMPDIR` stay readable). Removal reopens the leaf without following links, checks the recorded device, inode and owner, never crosses a mount, and leaves a substituted symlink or directory untouched; a preparing launch defers it through a lineage lock. A resume after removal recreates an empty leaf, and `.scratch` is removed only when the same agent's launch created it and it is empty. Previously these files (including harness-created `0700` directories such as `claude-<uid>`) stayed forever, could not be deleted by an orchestrator running under another UID, and made `git worktree remove` fail. Files already in a shared `.scratch` are not touched.
- `[worker_temp]` now applies to Claude Code: listing `claude-code` in `harnesses` gives writable Claude roles the external per-agent leaf as `TMPDIR`, `TMP` and `TEMP`, added to the session with `--add-dir`. Previously Claude launches warned and fell back to the workdir.
- The `broker_socket_names_a_surviving_lock_holder` test expects holder naming only on Linux; macOS has no `/proc` holder scan and reports the plain refusal.

## 0.39.2

### Added

- Project memory brief for workers. When a Codex or Claude Code worker session starts or resumes, Run runs `agent-memory brief --cwd <workdir> --budget <n>` (as the supervisor's service user, cleared environment, bounded by `timeout_ms`) and appends its output to the initial input as a block delimited by `--- Project memory brief (from agent-memory) ---`. When the harness compacts the session (Claude Code `system/compact_boundary`; Codex `contextCompaction` item or `thread/compacted`), the brief is fetched again and appended to the next steering or wake turn Run sends to that session, even if its digest is unchanged; a compaction never wakes an idle worker by itself, and several boundaries before the next turn inject once. Within an attempt the same digest is not resent otherwise. The initial-turn proof hashes the exact text sent; journaled user messages keep the original steering text.
- `[memory_brief]` configuration: `enabled` (default true), `budget_bytes` (default 1800, 128–16384), `binary` (default `/usr/local/bin/agent-memory`) and `timeout_ms` (default 2000, 100–10000). Omitted from snapshots at its defaults.
- `memory_brief_v1` events record the trigger (`start`, `resume`, `compaction`), the outcome (`delivered`, `skipped` or `pending`), the digest, the byte count and a skip reason (`disabled`, `empty`, `timeout`, `unavailable`, `failed`, `malformed`, `duplicate`); the brief text is never stored. A missing, failing, slow or malformed tool skips the brief without failing the run.

## 0.39.0

Combines 0.38.7 (subagent finish refusal, finish refusal texts), 0.38.8 (socket holder diagnostics), 0.38.9 (wait tool, background-task idle health) and the provider error map below.

## 0.38.9

### Added

- Explicit workers get a `wait` tool (private worker catalog v7, a sibling of `finish`) for a deliberate pause: a short `reason`, an optional `pid` of the worker's own process tree and an optional `timeout_seconds` (1–86400). The broker admits the pid only when it descends from the attempt's captured root process or is a supervisor-captured member of the same attempt, records the wait as attempt events, shows an idle worker as `phase=waiting` with `wait` and `health: waiting: <reason> (pid N)` in `list_agents`/`status`, watches the pid with `/proc` polling and wakes the worker through the existing native-wake queue with `Wait ended: pid N exited` or `Wait timed out after Ns`. A wait without a timeout ends after `[worker_wait] max_wait_seconds`. Any new native turn clears the wait. A native Codex subagent calling `wait` is refused exactly like `finish`. Codex workers that already have `watch_process` (catalog v6), managed and research workers keep their catalogs; earlier catalogs stay recognized.
- `[worker_wait]` configuration: `grace_seconds` (default 120) and `max_wait_seconds` (default 7200). Both are omitted from snapshots at their defaults.

### Fixed

- The idle health check no longer reports `idle_without_wait_source` while a Claude Code background task is live. A root-level background `Bash` result (explicit `run_in_background` or a command moved to the background after its timeout) starts a tracked task, and the owned `task-notification` ends it. The alarm applies again only if the worker stays idle for `grace_seconds` after the task finished without continuing, or when the task outlives `max_wait_seconds`. Codex background commands keep being protected by their unmatched native tool call. A declared `wait` suppresses the alarm the same way.

## 0.38.7

### Fixed

- Explicit finish: a native Codex subagent can no longer close the whole run. The worker MCP reads the caller identity Codex attaches to every MCP tool call (`_meta["x-codex-turn-metadata"]`); a `finish` from a thread carrying `parent_thread_id` or `subagent_kind` is refused before any broker contact with `You are a subagent: report to your parent thread; only the root agent may call finish.` Nothing is recorded and the lifecycle phase stays unchanged, so the root thread's own `finish` is still accepted. Calls without that metadata (Claude Code, OpenCode, older Codex) keep the previous behaviour.
- Explicit finish refusals name the exact missing or mistyped field (`checks`, `unverified`, a check `result`, an unknown field, …) without echoing values, and append a minimal valid example: `{"status":"done","summary":"One sentence.","changes":"none","checks":[],"unverified":[],"next":"none"}`. Empty lists remain valid for every list field. Finish errors are no longer shortened to 160 characters.

## 0.38.8

### Fixed

- A broker restarted after `SIGKILL` no longer reports an unexplained `API socket is already in use`. The bind refusals for the API, writer, shared and operator sockets now name the processes that still hold the bind lock or listener (`API socket is already in use (held by pid N (cmd))`, `another broker is listening (held by pid N (cmd))`, Linux), so a live broker is told apart from a survivor of the terminated one. Replacement of a stale socket with no listener and no lock holder, and refusal of a live listener or live lock holder, are unchanged and now covered by real-broker `SIGKILL` and live-broker regression tests, plus a test that a forked child inheriting the lock keeps it busy until it exits while exec'd children never inherit it.

## 0.39.0

### Added

- Provider error map. A data-driven map (`assets/provider_errors.json`) classifies provider failures from the HTTP status, provider error code (z.ai codes such as `1234`, `1302`, `1308`), harness-native error identifiers (Codex `codexErrorInfo`, Claude Code assistant `error`) and the failure text into `rate_limited`, `quota_exhausted`, `provider_server_error`, `overloaded`, `auth_expired`, `logged_out`, `context_too_long`, `content_rejected`, `network_timeout` or `unknown_provider_error`, each with persistence (`transient`/`persistent`) and a recommended action. A failed attempt's report is recorded as the `provider_failure` event.
- Completion notices, `answer` and `list_agents` state who failed (`failure_source`: `provider`, `run`, `harness` or `worker`) and, for provider failures, show the report, for example `Provider failure: glm (z.ai) provider_server_error HTTP 500 code 1234, 11 attempts 11:33–12:09 UTC (transient); Run itself is healthy.` with its recommendation. A resumed run that fails again with the same class notes that resuming replays the same native context. Existing fields are unchanged.
- Early stop on repeated provider server errors. Claude Code `system/api_retry` frames are recorded as `provider_api_retry` events; after `core.provider_error_early_stop` identical consecutive server errors (default 3, 0 disables) Run ends the attempt with `failure_kind` `provider_error` instead of waiting out the harness's retry loop. Rate limits and overload never stop early.
- Codex `error` notifications and failed turns feed the same provider evidence (attempt count and time window).

## 0.38.6

### Fixed

- Admission honours the owner's provider exclusion from Agent Quota. `start`, `start_batch`, `resume`, Pool starts and automatic account failover now refuse an excluded provider synchronously with the new typed error `owner_excluded` (`provider <id> is excluded by the owner in Agent Quota; choose another provider`), distinct from `quota_exhausted` and `no_eligible_account`. Paid Codex credits never override the exclusion, and running agents are not cancelled. The rule is read from Quota's pace snapshot at every admission, so removing or expiring it admits again without a Run restart. When Quota or its pace read is unavailable, older, or the evidence is expired, nothing is excluded and admission proceeds as for unknown quota. The `credit_backed` mark in the delegation guide also omits excluded providers.

## 0.38.5

### Added

- Storage: online eviction of rebuildable caches from cold run homes (6 h after the run ends, no live holder). A per-home maintenance fence (migration 048) keeps resume safe; resume waits up to 10 s and then gets a typed refusal. Native history, transcripts and answers are never evicted. `storage status` reports maintaining and evicted homes; offline `storage recover` releases stuck maintenance.

## 0.38.4

### Fixed

- New Codex homes without declared plugins disable native plugins and apps to avoid populating plugin caches. Launch and resume verify both switches through the native app server.

## 0.38.3

### Fixed

- Codex: explicit crash recovery can retry a recovery that failed before its first native turn. The retry resolves the original lost session from the fork admission and rechecks that both executions are quiescent.

## 0.38.2

### Fixed

- Codex: an explicit resume no longer fails with `native finish tool catalog differs from admission`. The runner now reads the frozen watch policy from the admitted record instead of the native projection, whose task carries the resume boundary and therefore fails the identity check. Catalog validation is unchanged.
- Resume: an execution that failed before its first native turn (as the resume failure above did) records no native session of its own and could never be resumed. When the latest terminal execution has no native session, resume now continues from the session that execution was itself resuming, or the newest earlier execution of the lineage that owns one. A lineage in which no execution ever reached a native session is still refused.

## 0.38.1

### Changed

- Agent names come from the shared `agent-mcp-names` crate (agent-mcp-libs, pinned by rev, tag names-v0.1.0) instead of a local copy; generated names are unchanged. An explicit display name is trimmed when shown.

## 0.38.0

### Added

- Task records v1 producer (docs/task-records.md, steps 5.1–5.3). Migration
  047 adds `agents.resume_reason`, `replaces_agent_id`, `rate_reminded_at`
  and `turn_ref_journal`, `messages.turn_ref` and `parent_tool_ref`, and the
  `agent_verdicts`, `task_records` and `task_record_queue` tables. Historical
  rows keep unknown values.
- `resume.reason` (`rework`, `follow_up`, `next_step`; CLI `--reason`),
  `start.replaces` (also per `start_batch` job; CLI `--replaces`) and the new
  `rate` tool (`agent-run rate AGENT_ID accept|reject`) with CLI, MCP and
  socket parity. Replay digests include the new fields only when present.
- Claude Code journals the native `message.id` as `turn_ref` on assistant and
  tool-call rows and marks subagent rows; OpenCode journals the assistant
  message id (step-qualified when the message has `step-start` parts).
- Terminal executions project one revisioned task record with tier, timing,
  tokens and work metrics v1 (per-harness tool maps and a shell-command
  classifier). Later facts re-project and bump the revision only on change.
- Opt-in `[stats] socket`/`export` pushes records to Agent Stats with
  `record_task` (20 per pass, exponential backoff, backfill on first enable)
  and enables a once-per-agent UserPromptSubmit reminder for unrated agents.
  `agent-run task-records reexport --since DATE` resends retained records.
  Everything stays off by default.

## 0.37.3

### Added

- Claude Code and OpenCode providers can set `worker_instructions_file` to
  append provider-wide Markdown rules to each worker's system prompt. Resumes
  reuse the rules captured at the original launch.

## 0.37.2

### Added

- Opt-in OpenCode 2.3.0 provider mappings for native providers such as Z.ai
  Coding Plan and built-in OpenAI-compatible and Messages gateways. Run
  verifies model effort variants and seals the mapping and credential
  references. The owner accepted that OpenCode exposes the selected key to
  native shell commands, local MCP servers and authenticated native provider
  API clients. Run stores only a reference in the generated config and
  redacts the key from captured diagnostics and transcript text.
- Codex crash recovery now updates both rollout header identities so the supervisor can verify pending handles and wake the recovered worker when an owned command exits.

- Linux process watches require the launching shell’s PID namespace inode and direct private-namespace callers to an owned command session.

## 0.37.1

### Fixed

- Codex explicit-finish starts no longer fail with "worker MCP declaration is not built in" when process watches are enabled.

## 0.37.0

### Added

- Add an opt-in Unix socket process view for owners, with exact execution
  fencing, bounded resource samples and screened tails from eligible files.
- Opt-in process watches for explicit-finish Codex workers. Watch receipts and
  completion bindings survive broker restarts, and a verified exit can wake the
  same worker session at its next idle boundary.
- `delegation_guide` shows, for each tier, the exact "use now" row and a
  one-line reason per row, ordered by Agent Quota's pace (burn, steady,
  conserve; exhausted, unknown and owner-blocked rows are labeled), with the
  configured skill-row order as the tie-break. Tier membership comes only from
  the published `| model | effort | Tier X, row N: ... |` rows of a model's
  `recommendations`. Rows respect the Claude 10% weekly owner reserve, the last-resort
  Fable rule, filters, aliases, cooldowns and ordered fallbacks. Run requests Quota's
  versioned `pace_snapshot` (schema 1, pace policy 1). An older Quota, an
  unsupported version or an outage leaves today's guide plus one notice and no
  "use now" claim. Existing quota reads and admission are unchanged.

### Fixed

- Preserve the sealed provider configuration of older lineages during resume
  when the Bridge notice lifetime uses its default.

## 0.36.8

### Fixed

- Keep filesystem retention moving past refused run trees and resume promptly
  after the sweep reaches its time budget. Maintenance logs include safe
  failure categories and identify skipped runs.

## 0.36.7

### Fixed

- Completion and worker-report notices expire in Bridge after seven days by
  default. Set `delivery.notice_ttl_seconds` to override the lifetime or to
  zero to disable expiry for newly prepared notices.
- Upgrade curve25519-dalek to 5.1.0 and ed25519-dalek to 3.0.0 to address
  RUSTSEC-2026-0620.

## 0.36.6

### Added

- Worker questions request urgent delivery through Agent Bridge 0.9.0 when
  the producer grant advertises it. Older Bridge daemons and grants without
  urgent publishing receive ordinary messages.

### Fixed

- History retention reclaims expired, unreferenced run directories under
  configured harness homes outside the default runtime layout.

## 0.36.5

### Fixed

- The PostToolUse bind hook binds admitted `start_batch` jobs when the host
  matcher includes `start_batch`. It attempts every admitted job and reports
  failures individually.

## 0.36.4

### Added

- Opt-in external temporary directories for Codex workers, including read-only
  roles with shell access. Run reuses each agent's directory on resume and
  reclaims it through history retention.

### Fixed

- Graceful service restarts retry transient account-selection refusals with
  bounded backoff before marking a continuation as failed.
- Codex worker temp directories select their permission profile as the session
  default, so Codex keeps it when it reloads session config for MCP inventory.
- Codex RPC rejections record the method, code and a capped, redacted message
  in the execution failure diagnostic.

## 0.36.3

- Worker instructions: English and purposeful agent-to-agent messaging, narrow reading, commit and TMPDIR rules tied to launch facts, steer as instruction versus peer messages as data.
- Explicit-finish instructions describe the structured finish as the terminal report; long detail goes to an artifact file or `report`.
- The delegation guide points to the model-tiers skill for rows and order and to Agent Pool for pool rules.

## 0.36.2

- Accept an optional structured worker `finish` result: `status` (adds
  `partial`, reported as `worker_partial`), a short summary, changes or
  commits, checks with optional workdir evidence, unverified items, `next`
  and optional baseline failures, blocker, questions, artifacts and report.
  Fields are bounded within the 64 KiB summary limit and screened for launch
  secrets. A plain summary keeps its historical payload and answer.
- Seal structured results as `answer.json` beside a rendered `answer.md`
  that names its digest. Completion notices add a compact worker-result line
  and use the result summary as the excerpt.
- Serve worker completion catalog v5 while keeping v4 catalogs of already
  running workers registrable and health-capable.

## 0.36.1

- Keep worker reports and ordinary reads available when many clients wait on
  the broker. Long polls (`wait`, `start --wait`, `list_agents` with
  `wait_seconds`) park in a separate wait pool (256 connections by default,
  fitted to the open-file limit) instead of holding an ordinary connection.
- Admit worker `finish`, `notify_orchestrator` and health replies
  (`worker/call`, `worker/notify`) on every connection class, including the
  reserved control slot, so parallel waiters can no longer block the workers
  they wait for. Token authentication and request lanes are unchanged.
- Raise the ordinary broker connection limit from 32 to 128.
- Name the cause and next step in the `-32001` connection refusal:
  `broker connection limit reached (N); retry shortly; worker calls and
  control requests are still admitted`. No state migration.

## 0.36.0

- Preflight worker directory, Git metadata and Unix socket requirements before
  provider start, resume and batch admission. Describe the effective launch
  scope and provide workspace scratch for direct writable launches and private
  temporary directories for shared workers.
- Report ambiguous native wakes as `native_owner_input_uncertain` with same-agent
  recovery guidance. Record bounded Claude wake diagnostics without input or
  session identifiers.
- Present pending steer receipts, per-job batch admission and completion binding,
  compact agent pages, and retained transcript results in MCP text.
- Include a bounded verified result excerpt and specific terminal recovery
  guidance in completion notices.
- Add an exact `agent_id` list filter and optional `expected_sequence` resume
  fence. A stale fence returns `sequence_mismatch` with the current status and sequence.
- Discover the operator MCP tool list from the broker and report frontend version
  skew with reconnection guidance and `version --check-frontend`.
- Release quota-exhaustion cooldowns when fresh Agent Quota evidence shows the
  requested model is usable again. Completion notices advise resuming the same
  agent after capacity returns.
- Add broker-backed `cooldowns list` and audited `cooldowns clear` for operators.
- Support opt-in Codex worker log export to a loopback Agent Stats receiver,
  with protected header files and user-prompt logging disabled.

## 0.34.1

- Admit native Codex accounts with reported paid credits after their plan
  windows are exhausted. Prefer accounts with window capacity and show the
  paid-credit fallback in the delegation guide.

## 0.34.0

- Allow explicit crash recovery of an unsealed lost Claude Code or Codex
  session. Recovery forks a cleaned copy on the same account and preserves
  the original transcript. A pre-spawn retry reuses the recovery copy.
- Document that active agents require `agent-run restart`. Direct systemd
  stop or restart can kill workers. Recover eligible lost runs with the
  explicit crash recovery flag.
- Show the agent's display name and profile beside its stable ID in notices,
  binding confirmations, and agent views. Generate a lineage-stable name when
  no display name is supplied.

## 0.33.4

- Route Bridge completion notices to the store configured for the orchestrator's
  verified Unix UID. Existing bindings without a UID use the configured fallback
  store, and doctor reports the per-UID mapping.

## 0.33.3

- Treat a listener that kept accepting until the probe deadline as a live
  broker instead of a timeout. Update `url` to 2.5.9 (RUSTSEC-2026-0592).
- Keep terminal agents visible in `list_agents` when the health-probe command
  referenced by their last ping state was removed by retention; previously the
  whole page failed with `StorageError`. Missing active-run receipts and
  malformed receipts still surface errors.

## 0.33.2

- Wait up to three seconds for a terminating predecessor's startup locks
  (API, operator and writer sockets, service lock) so an automatic restart
  after an abrupt broker exit no longer fails with "API socket is already in
  use"; a live broker is still refused. (#13)
- 0.33.1 was tagged but never published: its release verification failed on a
  timing-sensitive cleanup test, now widened for loaded runners. 0.33.2 carries
  all 0.33.1 changes.

## 0.33.1

- Resume Claude Code sessions when SessionStart hooks emit provisional session
  IDs before initialization. Conversation frames still enforce the saved session
  identity. (#43)
- Direct Pool chat workers without a bound orchestrator to `pool_notify_owner`
  when they call `notify_orchestrator`. (#44)

## 0.33.0

- Add Pool chat v1 for ordinary Agent Pool members. Run retains each seat
  across resumes and relays the seven chat tools using the worker credential.

## 0.32.0

### Breaking

- Quota presentation moved out of Run to Agent Quota. The orchestrator MCP
  tools `limits`, `capacity_order` and `models`, their socket methods and the
  CLI commands `agent-run limits`, `agent-run models` and
  `agent-run capacity order` are removed and return unknown-method errors.
  `delegation_guide` is now a configuration-only catalog: providers in
  configured order with models, admissible profiles, params, restrictions and
  recommendations, without quota standing, capacity order or a `limits`
  pointer. The UserPromptSubmit `_hook_context` carries only the active-agent
  block; its "Provider capacity order" block is gone (Agent Quota provides its
  own hook context). Admission keeps its minimal Quota read: one fresh
  snapshot per decision, account ranking with Run's configured multipliers
  and the `QuotaExhausted` refusal.
- The orchestrator MCP surface is now `start`, `start_batch`, `resume`,
  `cancel`, `steer`, `list_agents`, `answer`, `transcript`, `delegation_guide`
  and `doc`. The service integration methods `status`, `batch_receipt`,
  `capabilities`, `transcript_exact`, `initial_task`, `answer_chunk`,
  `agent_integration` and the history-pin methods are served only by the
  operator socket and CLI: MCP discovery omits them and MCP calls reject them as
  unknown tools. The socket `tools` method still lists them, marked
  `"surface":"socket"`, so Hub feature detection keeps working.
  `schemas/tools.json` now exports the orchestrator MCP discovery only. The MCP
  `answer` text points large-answer retrieval to the file or
  `agent-run answer-chunk`.
- `history_pins_list` lists pins. Public `history_pins_release` requires the
  batch bearer token (`release_token`) issued only by the original retained
  socket `start_batch` response. CLI admission can route it to a private
  file or inherited descriptor. CLI standard streams and MCP omit it.
  CLI release reads the token from a file or stdin. Read-only batch
  receipt lookup returns `found:false` for unused keys and mismatched intents.
  Agent Pool continues to release managed enrollment pins with
  `_managed_pin_release_v1` on its authenticated route. Legacy public pins
  and pins with a lost token require an explicit offline database-owner
  release. See the [Agent Pool migration note](docs/api.md#agent-pool-migration-for-history-pins).
- Legacy Run cooperative pools are removed (owner decision; Agent Pool owns
  groups, membership, messages and consensus). Gone: the orchestrator tools
  `start_pool`, `pool`, `pool_post`, `pool_replace` and `list_pools`; the worker
  tools `pool_post`, `pool_read`, `pool_propose` and `pool_vote`; the CLI
  commands `start-pool`, `pool-post`, `pool-replace`, `pool`, `pools`/`list-pools`
  and `bind --pool`; whole-pool hook binding; pool settlement, push commands,
  read guards, health wait evidence and the `agent-run.pool-completion` /
  `agent-run.pool-attention` notices. The socket answers removed methods as
  unknown (`-32601`). Nothing is migrated into Agent Pool.
- The `agent-run-tui` crate and binary are removed. Native releases seal the
  fixed `assets/tui-compat.sh` shim as `bin/agent-run-tui`, so an installed
  launcher reports the move to Agent Hub instead of failing silently.
- Worker catalogs no longer contain pool tools. Ordinary workers serve only
  `notify_orchestrator`; explicit-completion workers add `health_reply` and
  `finish` (research adds `save_report`). Catalog versions are unchanged, the
  managed catalog bytes are identical, and catalogs registered by earlier
  binaries (including the historical v2/v3 pool-capable digests) are no
  longer recognized.

### Changed

- A harness may now declare more hooks than the managed Pool Bridge hook, so
  an ordinary Agent Pool leader profile can carry its own `PreToolUse` hook
  (matcher `mcp__agent-pool-leader__.*`) beside the managed one on the
  `claude-code` harness. Managed role selection picks the single `PreToolUse`
  hook whose matcher is `mcp__<pool_server>__.*` and refuses the role when it
  is missing, duplicated or on another event; a managed home materializes
  exactly that hook, while ordinary launches receive every configured hook.
  A frozen managed role compares only its Pool-matcher hooks with the current
  configuration, so adding a leader hook does not refuse its next launch.
  Leaders are Claude Code only; Codex matcher rewriting is unchanged. See
  "Agent Pool leader profiles" in `docs/provider-config-v2.md`.

### Data

- No schema change and no DROP migration: legacy pool tables and the
  `pool_membership_ever` fence stay readable. Binary rollback keeps schema
  compatibility. Delivery rows already held, retired or expired keep those
  states after switching binaries. Ordinary retention may still release a
  whole expired legacy pool.
- Writer operations 4-7, 47-51 and 95 are removed and their wire ids are
  reserved (`ops::RESERVED_WIRE_IDS`); a frame naming one is refused as an
  unknown kind.
- A due delivery with native attempts and no Bridge intent ends `failed` with
  `legacy_delivery_held` and retained evidence. Other due legacy pool
  completion and enrollment attention notices end `failed` with
  `legacy_pool_retired`. Unbound terminal agent notices expire after one hour
  on a claim sweep, with legacy pool completion rows excluded. Queued legacy
  `pool` commands and tagged pool-loop or enrollment steers complete without
  native input. Stored health snapshots with old pool evidence still decode.
- An exact historical provider resume can replay through its durable legacy
  pool binding. For a new resume that relied on that shared destination,
  supply it explicitly. Pool membership no longer suppresses individual
  completion notices.
- Archival access is read-only SQL documented in `agent-run doc completion`.

## 0.31.8

### Fixed

- A per-agent supervisor no longer spends about a fifth of a CPU watching its
  engine. Every process inspection re-read `/proc/stat` and the boot ID, and the
  200 ms descendant refresh re-probed each parent once per child; boot facts
  are now read once per process and each parent at most once per refresh. On
  Linux the supervisor is the child subreaper of its engine tree: orphaned,
  double-forked or `setsid` descendants reparent to it, are captured at every
  termination point and killed by cleanup, and captured orphan zombies are
  reaped by exact PID. Every child is registered by exact PID and start token
  before its program runs (a child that cannot be registered never execs) and
  stays registered until its spawner collected the status, so the
  supervisor's own children are never adopted or reaped. A launch that fails
  after the engine started is no longer reported as never spawned: its root is
  recorded, its whole tree is cleaned through the ordinary ownership cleanup,
  and ownership is kept with a `cleanup unconfirmed` outcome unless the tree
  is proven gone and its recovery evidence was written. Children whose owner
  went away before their exit status was collected are reaped by one
  process-wide reaper thread instead of a thread per child. When the engine was spawned while
  the supervisor had no other child, the mid-run refresh slows to 2 s
  (`AGENT_RUN_DESCENDANT_REFRESH_MS`, 200 to 600000) for durable crash-recovery
  evidence; otherwise, and on macOS, the 200 ms polling remains. On a
  ~600-process host a watched engine fell from 21.5% to under 1% of one CPU.
- Cleanup proofs compare a captured Linux or macOS descendant by its native
  start token; `birth` decides only for legacy evidence without one, so a wall
  clock step can no longer make a live descendant look reused and gone.
- A Pool peer whose ancestry includes a recorded supervisor (PID and exact
  start token) is refused as a Run descendant.
- `install.sh` waits (bounded) for its watchdog child to exec before capturing
  the child's identity, so a slow fork can no longer leave the identity check
  refusing the signal and orphan the scratch directory and its `sleep`.
  Host-load-sensitive tests were made robust against scheduling delays without
  weakening their lifecycle assertions.

## 0.31.7

### Fixed

- Document the owner-approved, time-boxed cargo-deny exception for chrono's unmaintained advisory.
- `list_agents` no longer re-reads and re-decodes the same frozen execution
  record for every projection. Delivery, health and tool-count projections
  reuse the selected record, cumulative usage and tool counts are computed with
  one grouped statement per page, and the delivery exclusion uses indexed
  correlated `NOT EXISTS` lookups instead of a global events scan for each
  selected execution. Health still validates the frozen policy, and no
  projection or result survives between calls. On a production-sized copy
  (113 executions, 13,445 messages, 4,255 events) a 100-item list fell from a
  134.8 ms to a 60.3 ms median, CPU per call from 136 ms to 61 ms and bytes
  read from 40 MB to 23 MB. Ten clients polling every 500 ms dropped from 206%
  to 106% of one core. There is no schema, migration or transport change.
- The delivery exclusion with `NOT EXISTS` no longer hides a delivery row whose
  `terminal_event_seq` is NULL depending on unrelated events.

## 0.31.6

### Fixed

- An idle broker no longer burns CPU opening read connections. The one-second
  service, reconciliation, health, restart and delivery sweeps each opened a
  fresh read-only SQLite connection, so cold schema and page-cache
  initialization and allocator contention dominated even with no clients. Each
  worker thread now reuses at most one idle read-only connection, validated
  against the store identity (home, device, inode, owner, mode) and the schema
  on every use, with the caller's busy allowance restored per use. Only
  autocommit query-only handles return to the cache; no result or read
  transaction survives between calls, and explicit compound read snapshots are
  unchanged. On a copy of a production store, idle CPU fell from 4.97-12.56% to
  0.37% and idle read throughput from 2.5 MB/s to 29 KB/s; an exact `status`
  call fell from 5.3 ms to 2.5 ms. There is no migration or transport change.

## 0.31.5

### Fixed

- The broker's one-second orphaned-attempt sweep no longer re-selects released
  attempts whose process evidence must be retained (an actively pinned lineage,
  or a sibling attempt without confirmed cleanup). Each such attempt previously
  repeated a full process-table cleanup scan and committed a no-op
  `release_orphaned_attempt` receipt on every pass, which kept an idle broker
  near one CPU core and grew `state.db` without bound. The evidence becomes a
  compaction candidate again once the pin or sibling settles. A reconcile pass
  that overruns its period no longer triggers immediate catch-up passes.

## 0.31.4

### Added

- OpenCode 2.3.0 is qualified for the owned OpenCode v2 adapter. `/api/info`
  must report one of the explicit qualified versions, 2.3.0 or 2.0.28 (kept:
  qualified from a source build and named by existing seals, but without an
  official release binary). Continuity reads each version's own native schema:
  2.3.0 keeps pending input only in `session_inbox` and a session with
  `time_suspended` set cannot be sealed. Missing tables or columns are tolerated
  only where that version is known to lack them. An opt-in live test
  (`AGENT_RUN_LIVE_OPENCODE`) drives start, finish, explicit resume and cancel
  against a real binary. See [provider configuration](docs/provider-config-v2.md#opencode-v2).

### Fixed

- OpenCode seals record the OpenCode version, and a resume under a different
  running version refuses with `continuation_unavailable` before any input.
  Older seals without a version mean 2.0.28.
- An OpenCode session whose model kept working after a recorded finish was
  stopped mid-pass and could not be sealed or resumed. Finish and cancel now
  interrupt the native pass and await fresh idle proof (at most 5 seconds)
  before stopping `serve`.
- OpenCode sealing no longer refuses with "database changed during sealing" when
  2.3.0 removed its WAL on exit and the proof reader recreated it empty; an
  absent and an empty WAL are the same evidence.

### Security

- OpenCode tool processes no longer inherit the worker capability. Every
  `AGENT_RUN_WORKER_*` and `AGENT_RUN_SYSTEM_*` name is removed from the `serve`
  environment, so local MCP servers and the native shell tool never see it. The
  worker MCP alone receives it through a private 0600 per-attempt context file
  read by `_worker-mcp --context-file`; the rendered `opencode.json` names only
  the path. See [provider materialization](docs/provider-materialization.md#private-launch-variables-and-tool-processes).

## 0.31.3

Released 2026-11-13.

### Changed

- Shared worker instructions tell delegated agents not to end a turn to wait for a background job, because Agent Run cannot see that wait: keep long commands in the foreground or poll their output in bounded loops until they finish. Applies to newly resolved roles; existing and resumed sessions keep their frozen prompt.

### Fixed

- Claude resumes no longer fail with `continuation_unavailable: history_unverifiable` because Claude Code 2.1.311+ request snapshots replay a `Bash` call as `cd <record cwd> && <command>` or omit an `Edit` call's default `replace_all: false`. The cleanup seal accepts exactly those two rewrites; every other snapshot difference still refuses. Executions that already finished without a seal stay non-resumable.
- Codex resumes request `excludeTurns`, so a long thread no longer returns a hydrated reply above the 8 MiB engine frame and fails as `runtime_transport_failed` before any work.
- A refused system resume preflight logs its content-free cause in the account worker, and a changed sealed history reports whether it grew after an intact sealed prefix or was rewritten, with both byte lengths.

### Security

- Agent tool processes no longer inherit Agent Run's private launch variables
  by accident. Generated Codex configs always exclude `AGENT_RUN_*` from tool
  shells, and MCP servers still receive their declared `env_vars`. Claude Code
  launches move `AGENT_RUN_WORKER_*` out of the harness environment into the
  worker MCP entry of a private per-attempt `--mcp-config`, which is removed
  after the attempt. The supervisor's `AGENT_RUN_SYSTEM_*` sockets no longer
  reach any harness. `AGENT_RUN_LAUNCH_ID` stays in the harness as Bridge's
  launch-correlation and ancestry marker. OpenCode MCP servers still inherit the
  capability. This does not stop a same-UID agent from reading it deliberately.
  See [provider materialization](docs/provider-materialization.md#private-launch-variables-and-tool-processes).

## 0.31.2

Released 2026-11-12.

### Changed

- Shared worker instructions ask delegated agents for brief working notes to themselves instead of complete silence between tool calls, and add common work rules: stay in scope, commit checkpoints only on the worker's own branch or worktree, ask the orchestrator instead of inventing business rules, verify proportionately, and clean up task-owned scratch. Applies to newly resolved roles; existing and resumed sessions keep their frozen prompt.
- Gate test scratch directories are named with the PID namespace and a random suffix, and stale cleanup only removes directories of exited processes from the same namespace.
- The integration-test check ignores commented-out module lines and requires `autotests = false`.
- `cargo xtask check` follows the Rust gate standard: tests run under
  cargo-nextest (required; CI installs 0.9.149 from a checksum-verified
  archive) with every failure reported, `RUST_TEST_THREADS` forwarded as
  `--test-threads`; doctests and `launch_fd6` run under `cargo test`; test
  temporaries use a private tmpfs directory when usable (`XTASK_TEST_TMPFS=0`
  opts out). The redundant default-feature `cargo check` after Clippy is gone.
  Every package builds its integration tests as one `it` binary, and the gate
  rejects an unlisted `tests/*.rs` file or a `FOLLOW_TESTS` user missing from
  its nextest group. The dev profile keeps line-table debug info only
  (`--profile debugging` for full).

### Fixed

- `a_non_leader_is_never_signalled` checks a child process instead of the test
  process, which a test runner may make a process-group leader.

## 0.31.1

Released 2026-11-11.

### Fixed

- fix(transport): reap finished API connection handlers in the broker accept
  loop. Completed handler tasks were retained until shutdown, so a long-running
  shared service leaked about 14 KiB per connection (tens of thousands of
  blocks after a week); the retained set is now bounded by the connection cap.

## 0.31.0

Released 2026-11-11.

- fix(adapters): qualify managed roles on Claude Code 2.1.311 and codex-cli
  0.167.0. Claude `mcp_status` may list the exact discovered Pool catalog
  whose complement Run denies; the post-input `system/init` stays exact. Codex
  managed launches disable four default-on features and `features.view_image`;
  other reported features must be disabled, other hook events empty, and echoed
  hook handler fields inert. Accepted drift is digested and journaled.
- fix(core): pass real managed qualification on Claude Code 2.1.311 and
  codex-cli 0.167.0. The worker MCP of a managed role serves exactly
  `health_reply` and `finish` (new `AGENT_RUN_WORKER_MANAGED` marker and a
  completion-only catalog that is never pool-capable). Claude's `mcp_status`
  is repeated while a server is `pending`, and the identified input's
  `command_lifecycle` acknowledgements may precede `system/init`. A managed
  Codex thread (`environments: []`) requests and verifies no runtime
  workspace roots, and its MCP inventory is read once servers settle.
  Execution failure diagnostics keep a validation error's static reason.
- feat(adapters): constrained Code Mode for managed Codex members on
  codex-cli 0.167.0, whose models are all `code_mode_only`. The optional
  `managed_attempt_binding.codex_code_mode_host_sha256` pins the
  `codex-code-mode-host` Codex resolves from its own package; with it, managed
  launches enable the host fail-closed and exclude the `clock` and `functions`
  namespaces from Code Mode, so model code reaches exactly the allowed Pool
  tools and `finish`/`health_reply`. `goals`, `sleep_tool`, user-input and plan
  tools are written disabled. Without the pin a `code_mode_only` model is
  refused before any thread. The Bridge `PreToolUse` matcher uses Codex's
  normalized server name (`agent-pool` becomes `agent_pool`), which the
  selector proves unambiguous. Doctor reports the host.
- feat(release): report CI job progress while observing an exact release.
- feat(core): add attempt-bound managed launches and the `initial_task` read.
- feat(core): add managed enrollment for Pool members (P3) and report egress
  actor recovery; accept custody scope prefixes.
- feat(quotas): extract quota collection into Agent Quota and add batch,
  status and lineage holds.
- feat(config): allow fixed headers on custom Claude Code provider connections.
- fix(batch): reserve `p3_` and `p3c_` batch keys for private Pool enrollment;
  public `start_batch` and `batch_receipt` refuse them.
- fix(core): pin the current Bridge build for each new managed execution, verify
  current component builds when resuming a managed role, and settle, resume and
  type stale managed launches after a Bridge upgrade.
- fix(platform): prove peer executables by immutable loaded build and compare
  pinned executable age on calibrated clocks.
- fix(adapters): suppress native owner state during catalog discovery.
- fix(core): isolate the GC memo by store incarnation.
- build(deps): pin Bridge SDK to Agent Bridge v0.7.0.
- build(deps): update rmcp to 3.9.0 (RUSTSEC-2026-0457, -0461, -0462) and
  rusqlite to 0.41.1 with bundled SQLite from libsqlite3-sys 0.39.1
  (RUSTSEC-2026-0459). tokio-rusqlite 0.8.0 is vendored in `vendor/tokio-rusqlite`
  on rusqlite 0.41 until upstream releases it.
- fix(config): index installed interpreters once, bound the scan per root
  (flat bin directories, `/opt` to five levels, `~/.nvm` to four, `/usr/lib` to
  three) and build the index outside the five-second peer-verification
  deadline; the broker warms it at start. Hosted runners with hundreds of
  thousands of entries under `/opt` no longer refuse legitimate managed peers.
- fix(platform): build the managed-attempt code on macOS, and build the live
  managed probe setup on Linux only.
- fix(build): optimize the digest crates in the dev profile so peer
  verification of a large pinned test executable stays inside its budget on
  loaded CI runners; release builds are unchanged.
- fix(ci): accept the agent/kind event index in the unresolved-cleanup probe
  and resolve clippy findings on macOS.
- docs(api): mirror 0.31.0 in the capabilities example.
- Qualification on dobi (2026-11-10/11): ordinary Claude and Codex fresh and
  resume runs passed on 2026-11-10; the managed Pool run 6c passed on
  2026-11-11 with Agent Run e17fdf9 (runtime-identical to this release; later
  commits change only test configuration and the dev profile), Agent Bridge
  0.7.1 and Agent Pool 0.1.0 RC.

## 0.30.0

- feat(runtime): support planned service restarts with temporary agent finishes,
  automatic continuation, and one result summary per affected orchestrator.
- feat(quotas): support optional account-owned subscription probes for the
  shared Linux broker without sharing login credentials.
- fix(claude): temporarily skip an ordered account for one hour after a
  confirmed billing or quota failure, including for subsequent executions.
- feat(linux): add a shared systemd service with account-owned workers and
  native x86-64 release artifacts alongside macOS Apple Silicon artifacts.
- feat(claude): continue verified sessions across an ordered API-to-native
  account queue, with owner-UID preflight and current-policy checks.
- fix(mcp): return verified references and retrieval metadata for large
  answers, with bounded previews for oversized transcript blocks.
- fix(macos): preserve buffered Unix-socket frames when a peer closes while
  retaining bounded deadlines and safe nonblocking I/O.
- fix(runtime): make version probes race-safe, support jq 1.6 in the Codex
  collector, and retain OpenCode compatibility and dependency security fixes.
- fix(notices): explain provider billing failures without assuming a balance.
- fix(linux): respect search-only ancestor permissions for protected Bridge
  credentials and report directories while retaining no-follow checks.
- feat(observation): retrieve large verified answers in execution-fenced chunks.
- fix(installer): validate release manifests with both jq 1.6 and jq 1.8.
- fix(dependencies): update Tokio, certificate verification and root bundles
  to address RUSTSEC-2026-0381, RUSTSEC-2026-0382 and RUSTSEC-2026-0386.
- fix(opencode): restore compatibility with deployed Bridge native-context ABI 2
  components after the 0.28.8 regression rejected their launches. Preserve actual
  MCP ToolContext through the original permission-checked executor and create
  the private native store before spawn so immediate observation is available.

## 0.28.8

- fix(hooks): keep optional prompt context nonblocking for Codex and Claude,
  preserve prepared context across failed or unknown persistence, and bound
  read work without weakening binding or completion durability

- fix(opencode): wait for the admitted model catalog to settle before starting a
  session; cold catalog snapshots no longer reject an available model, while
  exact provider/model and disabled-model checks remain mandatory

- feat(integration): expose guarded native agent observations and the existing
  pool tool surface with Bridge SDK 0.3.1; accept the optional separate
  `delivery.bridge.observation_token_file` credential without a store migration

## 0.28.7

- fix(codex): recognize pending background handles in fulfilled Promise results
  and batched native returns without waking again for foreground, rejected or
  opaque stdout results

## 0.28.6

- fix(codex): require an actual returned background-session handle before waking
  an agent for native command completion; synchronous PTY results no longer
  trigger a duplicate turn, including delayed completion frames
- fix(codex): preserve once-only background completion across start, resume and
  idle boundaries with bounded, identity-checked native return observation

## 0.28.5

- feat(supervisor): add bounded service and model health checks with exact-attempt,
  native-turn and budget fencing; retain owned event waits without age-based cancellation
- fix(codex): preserve asynchronous command completion wakes when the originating
  turn yields after the command has already finished
- fix(claude): retain one message identity across streamed text and late completion,
  including streams without a message-start event
- feat(transcript): reconstruct anchored legacy fragments from an explicit native
  history snapshot for display only, preserving raw journal and attempt boundaries
- fix(pool): report completed work before passive waiting, detect stalled pools,
  and bound repeated empty reads with deduplicated attention and corrective input
- fix(worker): declare polling guard effects in private catalog v4 while retaining
  historical v1-v3 catalog identities and admission behavior
- feat(observability): show owned wait sources in the terminal observer and expose
  opt-in writer queue/current-operation diagnostics without changing ordinary ping
- fix(storage): preserve failing operation identity and typed SQLite causes, skip
  unchanged maintenance writes, and improve failure recovery guidance
- fix(transcript): decode intact MCP text results consistently in CLI and TUI
  without discarding non-text evidence or inferring tool success

## 0.28.4

- fix(process): persist newly observed process identities in bounded batches and
  compact completed ownership history after verified cleanup; preserve unresolved
  ownership and reject late writes to closed histories

- fix(claude): explicitly blank the API-key variable for custom bearer gateways
  while preserving selected credentials and native login behavior
- docs(openrouter): distinguish inference keys from management/provisioning keys
  when diagnosing authentication failures

## 0.28.3

- fix(store): index receipt lookups by producer and cooperatively bound receipt
  retention, preserving retry fences and live-producer protection; migrate to schema 32
- fix(runtime): skip unchanged pool-settlement and service-lease writes and use
  actual receipt-retention progress when scheduling bounded backlog cleanup
- fix(runtime): preserve typed admission failures and producer ownership during
  cancellation, and reduce broker polling stack pressure
- fix(worker): reject known launch secrets before accepting finish intents,
  preserve receipt-backed answer content, and redact nested journal copies
- fix(integrity): bind launched skill bytes to admitted revisions and reject
  unlisted, linked or special files in sealed release inventories

## 0.28.2

- fix(store): seek the receipt-age index during retention instead of scanning
  recent history while producer admission is blocked; preserve scoped receipts,
  monotonic retry protection and live producer watermarks
- test(store): enforce a bounded SQLite work budget over a large recent history
  while still removing an expired receipt

## 0.28.1

- test(bridge): wait for the expected durable turn as well as idle before
  finishing the native-owner canary; reject an unchanged first idle explicitly
- docs(runtime): require direct native-process ownership for managed Bridge wake
- fix(dependencies): update rustls to 0.23.46 for RUSTSEC-2026-0346 through
  RUSTSEC-2026-0349 without advisory exceptions
- feat(opencode): add the owned OpenCode v2 runtime with explicit finish,
  same-session continuation, queued input, worker pools and native journal evidence
- feat(bridge): wake managed native Codex, Claude and OpenCode sessions through
  authenticated owner control channels; preserve logical task authority separately
  from native session identity
- feat(opencode): freeze first-party Bridge lifecycle plugin and hook assets in
  immutable run snapshots; project them through the actual provider launch path
- refactor(bridge): authenticate native owners through the live private channel,
  process birth identity and peer credentials instead of static executable trust
- test(runtime): qualify real idle-to-message wake in the same OpenCode session,
  plus Codex and Claude graph completion through Bridge with verified cleanup

OpenCode v2 requires a compatible Agent Bridge installation and explicit
first-party plugin/hook configuration. Standalone OpenCode orchestrator return,
child-session wake and OpenCode injection are not qualified by this release.

## 0.28.0

Unpublished candidate; the immutable tag is retained. OpenCode and managed native
Bridge wake are first distributed in 0.28.1.

## 0.27.0

- feat(delivery)!: use Agent Bridge as the sole sender for completion notices,
  worker reports, pool completion and pool attention; remove native Codex relay,
  Claude inbox delivery and the Desktop message frontend
- feat(storage): migrate to schema 31 for frozen Bridge publication ownership,
  matching custody receipts and same-owner status-only recovery after uncertain
  effects; preserve historical native evidence without replay or fallback
- fix(delivery): keep unconfigured notices durable without spending publication
  retry allowance or resetting lease fencing; retain unknown-custody recovery
  after the publication allowance is exhausted
- test(delivery): verify all four message kinds, cancellation, lease recovery,
  immutable history, producer/hash/endpoint controls and native Codex delivery
  without duplicate publication or native attempts

External delivery now requires a dedicated protected `delivery.bridge` producer
configuration. The retired `codex_queue_bin` setting is rejected by live config;
use paired configuration/store migration and reconnect clients before cutover.
Bridge custody remains separate from native visibility, task success and cleanup.

## 0.26.1

- fix(storage)!: deliver the schema-30 bounded resident writer, atomic operation
  receipts and reusable tokio-rusqlite execution through sqlite-access
- test(pool): observe persisted native identity and atomically published complete
  first-turn roster evidence, with a deterministic visibility control
- fix(release): retain closed failed-check evidence and direct exit diagnostics
  without disclosing captured private output

## 0.26.0

- fix(storage)!: route online writes through one bounded resident writer with
  atomic durable receipts; require exclusive offline authority for schema-30
  migration and keep normal store opening read-only
- feat(storage): extract reusable tokio-rusqlite connection execution, bounded
  admission, cancellation-safe drain, writer leases and transaction scopes
  into the independent sqlite-access crate
- fix(runtime): preserve process observation during persistence, move statistics
  and diagnostics outside terminal transactions, and make deferred failures
  visible without repeating native actions
- fix(storage): preserve floating statistics and canonical payload digests across
  JSON transport; release completed offline locks despite inherited descriptors
- test(storage): cover contention, outage, replay, ownership, cleanup, migration
  and resume; verify concurrent producers and independent crate packaging

## 0.25.1

- fix(supervisor): preserve mandatory process ownership across transient SQLite
  writer contention with bounded, cancellation-safe pre-transaction retries;
  retain existing SQLite timeouts and PID-reuse/cleanup protections
- fix(storage): avoid write transactions for empty control polls; retain private
  cleanup and candidate-answer evidence when final persistence is unavailable,
  and report closed operation, elapsed time and attempt diagnostics
- test(runtime): cover competing writers, parallel failure isolation,
  exactly-once records and resume lineage; isolate test child runtime bindings

## 0.25.0

- feat(runtime)!: new admissions finish only through an authenticated private
  callback; native turn boundaries become unbounded idle with same-session
  pool/steering/native-job wakes and immutable callback summaries
- feat(store): migrate to schema 29 for durable finish intent, receipt and
  native-wake deduplication; preserve frozen legacy mode, historical answers,
  ownership protections and explicit native-history continuations

## 0.24.2

- fix(stream): accept owned native Claude CLI background notifications as
  contextual input for Sonnet and GLM; preserve task/steering result correlation,
  reject spoofed or duplicate replays, and retain content-free refusal reasons

## 0.24.1

- fix(supervisor): reuse short monotonic SQLite busy sleeps for ownership
  checkpoints; preserve the original initial/streaming allowances, bounded
  retries, typed refusal and unchanged process signalling guards
- feat(runtime)!: include the unlimited execution lifecycle and schema-28
  migration from the unpublished 0.24.0 candidate; start/resume have no
  lifetime parameter and continuations retain native history and authority

## 0.24.0

- feat(runtime)!: remove agent execution deadlines, the global time margin and
  age-based worker/enrollment expiry; runs end through native completion,
  failure or explicit cancellation and can continue through repeated resumes
- feat(storage)!: migrate to schema 28, preserving retired policy as historical
  events and verifying original frozen digests before compatibility projection
- docs(migration): require a reviewed configuration/database upgrade removing
  the four obsolete core timing keys; retain native-history, authority,
  process-identity and rollback protections

- fix(runtime): defer optional native cache publication to explicit offline
  compaction so verified answers are not delayed by filesystem work
- fix(ownership): retain typed initial/stream/final checkpoint and observation
  causes with bounded SQLite contention retries and unchanged signalling guards
- feat(diagnostics): retain immutable content-free incident phases in schema 27
  after ordinary session retirement, with bounded age/count retention and a
  read-only summary; preserve original outcomes when diagnostic capture fails
- test(stability): qualify concurrent 15-agent broker cohorts, typed admission
  retry, cancellation, idempotency, cleanup and paired schema migration/rollback
- feat(research): capture safe Claude initialization tool-name inventory without
  retaining raw frames, unknown names, credentials or native session identifiers

## 0.22.7

- feat(research): enable native web search and page retrieval with a frozen
  research-only tool contract, preserving ordinary role capabilities
- feat(research): save bounded, cited reports only in the assigned workdir
  through authenticated, atomic create-only publication; reject traversal,
  symlinks, overwrites and stopped-attempt writes
- fix(codex): keep native isolated tool composition available while disabling
  environment access, OS commands, agent creation, hooks and inherited tools;
  verify effective controls and the private worker catalog before a turn
- fix(runtime): validate frozen role and executable compatibility before
  admission and preserve bounded failure causes for refused launches

## 0.22.6

- fix(claude): correlate terminal results with native task input UUIDs and
  replayed/coalesced input batches; pool-only replies no longer finish a task
- fix(claude): validate later terminal frames and preserve errors, genuine
  empty answers, ambiguous legacy multi-input runs and uncertain stdin writes
- feat(diagnostics): record content-free metadata for every observed Claude
  result frame and process exit, including frames excluded from answer selection

## 0.22.5

- refactor(storage): remove Agent Run's own Seatbelt (`sandbox-exec`) launch
  wrappers, guard profile generation and sentinel qualification of the shared
  runtime asset store. Harnesses and their MCP children now start without an
  extra wrapper; native Codex sandbox/approvals/network and Claude permission
  modes are unchanged. Shared-store integrity keeps hashes, no-follow
  validation, atomic publication, locks and reference-aware collection, but
  same-user write prevention is no longer claimed; tampering is detected at the
  next verification

## 0.22.4

- fix(codex): select explicit native permission profiles for shared-store
  preflight and non-network thread start/resume on Codex CLI 0.160.1; preserve
  managed requirements, grant verification and existing network override paths

## 0.22.3

- feat(codex): add a global harness fast_mode switch for starts, pool members
  and resumes, retaining effective policy across retries without changing
  original request hashes or existing native session grants

## 0.22.2

- fix(tui): place tool result previews beside compact labels while keeping
  elapsed time aligned at the right edge
- fix(skills): resolve declared catalog directory symlinks into immutable run
  snapshots; preserve internal-link rejection and unchanged resume history

## 0.22.1

- fix(tui): accept empty pool responses with nullable proposals and simplify the
  pool header while retaining roster, vote and delivery details
- perf(tui): keep cached content visible during nonblocking refreshes, separate
  view state from updates and cap dirty redraws at 30 frames per second
- feat(tui): autoload selected pools and copy complete retained agent or pool
  chats in the background; refuse incomplete coverage and bound export size

## 0.22.0

- feat(pools): admit mixed new and active independent members atomically without
  restarting existing work, renewing deadlines or duplicating quota reservations
- feat(pools): require attempt-pinned summary acknowledgements for attached seats;
  preserve replay, live membership, binding, cleanup and completion guards
- feat(delivery): expose failed enrollment as needs_action with one broker attention;
  defer unsupported v5 attention without blocking ordinary v4 notices
- feat(store): migrate to schema 26 with catalog proof, retained enrollment evidence
  and lifetime membership markers; refuse unknown historical attach capability

- feat(routing): consolidate advertised routing tools into filtered delegation
  guidance and quota/ranking diagnostics; retain models and capacity-order
  as call-only compatibility methods with their original structured responses

## 0.21.2

- fix(release): discover authenticated draft releases through bounded list and
  numeric-ID reads when GitHub's tag endpoint returns 404; preserve inventory,
  provenance, exact-source and no-overwrite verification
- docs(tui): clarify that CLI and the redesigned Sessions/Pools observer ship
  at one version, and existing observer windows must restart after an update

## 0.21.1

- fix(release): verify and publish payloads from relative directories without
  duplicating the directory in the extraction path; retain archive, checksum,
  provenance and historical-seal checks

## 0.21.0

- feat(mcp)!: use Cargo product versions and server instructions, add reviewed
  effect annotations and registry-generated discovery/registration snapshots;
  route unknown tools and malformed protocol parameters through MCP errors
- feat(presentation)!: validate typed allowlisted views, quote display labels,
  remove private account/pool metadata, bound whole pages and exact content,
  and preserve accepted/unknown execution receipts when presentation fails

This minor release contains intentional MCP, diagnostics and delivery
compatibility changes. Real host and publication qualification remain separate
from local fixture checks.

- feat(release): bind external inventory and observed acceptance to the exact
  source, workflow/run/attempt, compiler and native payload; verify complete
  drafts and published bytes without rebuilding or overwriting them
- feat(delivery)!: enforce repository/workflow/source GitHub attestations before
  downloaded installer execution, with explicit gh/jq bootstrap requirements
  and bounded archive path/type/mode/duplicate/size guards
- feat(tooling): add release preparation/tag checks, a bounded foreground release
  observer with private deterministic events and optional exact notifier ACK,
  and fresh dependency-policy preparation separate from offline gates
- feat(diagnostics)!: add typed local doctor evidence and 0/2/3 exits, preserve
  read-only doctor/canary behavior, and cap cooperating component logs at
  4 MiB per UTC day with 8 KiB whole records
- ci: run source and exact payload jobs in parallel, separate workload caches
  with main-only producers, preserve required native checks, and retain pending
  release runs through bounded repository serialization
- fix(presentation): reject escaped MCP results that exceed the encoded frame
  budget before publishing any partial page or losing a mutation receipt

- feat(family): declare Agent MCP family standard adoption with a truthful
  `family.toml` profile, managed adoption metadata under `.family/` verified
  by `cargo xtask family verify`, and a public boundary summary in
  `docs/family-standard.md` separating observed from unverified compatibility
- build(workspace): migrate to edition 2024 with resolver 3, inherit
  `publish = false` in every member, deny undocumented unsafe blocks, and pin
  MiniJinja to `=2.24.0`
- feat(xtask): extend the single quality gate with rustdoc `-D warnings`, a
  supported default-feature compile check, and adoption-metadata verification;
  replace test process-environment mutation with isolated, bounded, reaped
  child test processes that receive their values via the command environment
- feat(pools): add read-only `list_pools` discovery across MCP and the broker
  socket, plus `agent-run pools` (`list-pools`) with optional compact `--text`
  output; pages expose exact filtered totals, bounded goal excerpts, current
  member identities and valid readiness counts, preserving frozen completion
- feat(tui): redesign the terminal observer: truecolor theme with a 16-colour
  fallback, split sessions/transcript view, app and key bars, overlays,
  display labels, native tool evidence, tail-first transcripts with usage and
  tool counts, incremental rendering with a 33 ms frame pacer and separate
  broker lanes
- feat(tui): add a read-only Pools tab with the pool list, roster and vote
  validity, criteria and the full stamped chat log; brokers without
  `list_pools` fall back to pools found in loaded sessions

## [0.20.4] - 2026-10-04

- fix(delivery): isolate invalid payloads, deliver cancellations without failure
  metadata, recover missing notices on late binding and accept legacy worker
  transport aliases without changing stored bindings
- fix(pools): replay revoke and block votes consistently, compare vote notes,
  reject checks on revocation and retain histories with protected members
- fix(supervisor): recover fenced attempt snapshots across incomplete group
  writes, persist expanded cleanup captures, and require confirmed legacy
  descendant cleanup with durable ownership evidence
- fix(resume): replay frozen intent before mutable configuration and filesystem
  checks, preserving raw legacy timeout overrides independently of policy changes
- fix(deploy): restore rollback files by synced atomic rename while preserving
  the previous file on copy failure and keeping SQLite sidecars intact

## [0.20.3] - 2026-10-04

- fix(delivery): preserve acknowledgements across configuration edits and normalize
  orchestrator transport aliases without rewriting historical bindings
- fix(resume): replay historical schema-1 continuations and keep immutable request
  hash checks strict across transport aliases
- fix(capacity): expose safe collector exit diagnostics and normalize exhausted GLM
  counters, including decimal budget boundaries, in the external collector
- fix(supervisor): enforce legacy execution deadlines and separate reconciliation
  from resident delivery; report unresolved terminal process ownership in Doctor
- fix(pools): bound encoded vote checks, correct reverse pagination and Unicode
  replacement-name checks, and expose live common-notice delivery status
- feat(pools): expose reversible activity for cancelled and inactive pools without
  changing stored state, frozen results or resume/replacement permissions
- fix(retention): retain relay sockets when a refused connection cannot prove
  the listener is dead; synchronize finite descendant-cleanup fixtures


## [0.20.2] - 2026-10-04

- fix(pools): emit only the common completion notice for successful current pool
  members; failures, timeouts, lost runs and cancellations still notify the
  orchestrator individually, while standalone completion notices stay unchanged

## [0.20.1] - 2026-10-04

- test(delivery): keep the scripted pool relay alive across empty socket-health
  probes, with a deterministic regression and unchanged completion assertions

- feat(transcript): add the optional `blocks` view and bounded `tail_blocks`/
  `before_cursor` paging over the existing transcript API; raw rows, cursors and
  ordering stay unchanged, unknown identities never merge, and omitted or
  spooled content is reported explicitly instead of dropped
- feat(evidence): persist native tool-result failure flags with allowlisted
  provenance (Claude `is_error`, Codex command/MCP markers), journal Codex tool
  calls once per native id, and expose nullable latest-execution `tool_counts`
  with unknown kept distinct from observed success
- feat(pools): add the cooperative-pool foundation: validated provider-neutral
  domain types, one compact English entry renderer that stamps the author and
  marks the body untrusted, and the schema below
- feat(pools): admit a pool's members, reservations and roster atomically in one
  store transaction and compose each member's task with the shared goal and every
  peer's stable identity before launch
- feat(pools): give members a fixed private tool catalog (notify, chat, read,
  propose, vote) over one authenticated broker route: authors are stamped from
  durable membership, refusals are typed codes, reads page the append-only log
  by cursor with an optional bounded wait and render plain-text entries, and
  derived vote status is reported without ever completing the pool
- feat(pools): enqueue every new pool entry, and a member's notify team copy,
  for each peer's tip in the same transaction; delivery records only a finite
  disposition (native accepted, written, rejected, unsent, refused, unknown),
  never consumption, and the orchestrator's notice for a pool member's report
  carries the stamped sender
- feat(pools): add core operator operations: post a stamped operator message,
  read a pool's status and log, and replace a terminal, fully cleaned member
  atomically with a roster change, a broker roster entry and a replayable result
- feat(pools): complete a pool only when every current member voted ready on the
  current proposal, ended successfully and has verified cleanup, in one
  transaction that freezes one completion record and queues exactly one common
  notice (Desktop relay `pool_completion`, Claude inbox text) naming no run,
  attempt or session identity; unbound pools keep the notice waiting until a pool
  binding exists; completed pools stay frozen if a member is resumed later

- feat(pools): expose cooperative pools through the one shared tool table: MCP
  tools `start_pool`, `pool_post`, `pool_replace` and `pool` with compact
  per-tool pages (goal, criteria and proposal snapshot print only on a
  from-the-start read or when new), matching CLI commands (`start-pool`,
  `pool-post`, `pool-replace`, `pool`, `bind --pool`) and broker socket methods
  on the control lane; whole-pool binding through the post-tool hook receipt or
  `bind --pool`, inherited by replacements and resumed members; the private
  worker catalog stays the fixed five tools
- fix(delivery): stop duplicating Claude notices. The inbox sends no receipt for
  an immediately accepted message, so a silent or interrupted send may already
  have arrived and exactly-once cannot be proved. A possibly-sent Claude attempt
  (`uds_unconfirmed`, or `uds_ambiguous` including any write error or timeout
  after sending began) now ends `failed` with `ambiguous: true` after one
  attempt instead of retrying up to three times; known-unsent attempts still
  retry, and older queued `retry_wait` rows of that kind are ended without a
  resend
- fix(pools): retain every member lineage of a pool (replaced members, pending
  and retrying linked notices, unproven cleanup) until the whole pool has
  expired, then purge pool rows before agents; protected-only pools no longer
  wake the maintenance writer, and settlement sweeps check readiness read-only
- docs(pools): the completion notice marks a goal cut to its excerpt

Database schema 25 adds the `pools`, `pool_members` and `pool_entries` tables
with historical membership, one current member per slot and immutable
author-at-send log entries; existing rows are untouched.

Database schema 24 adds nullable `messages.error`/`error_source`,
`content_complete` and the lineage index on `messages.root_agent_id`; historical
rows keep unknown evidence and no backfill invents it. Upgrade existing homes
through the paired `agent-run config migrate` procedure before restarting the
broker. Configuration schema remains 2.

## [0.20.0] - 2026-10-03

- feat(agents): accept optional human display labels on start and resume, inherit
  omitted labels, and show them in agent lists, the TUI and compact MCP output
- feat(usage): expose nullable native usage for the latest execution and complete
  lineage totals; record comparable Codex resume baselines before launch so
  resumed counters report deltas without inventing missing measurements or turns

Database schema 23 adds nullable `agents.display_name`; historical rows remain
unnamed. Upgrade existing homes through the paired `agent-run config migrate`
procedure before restarting the broker. Configuration schema remains 2.

## [0.19.5] - 2026-10-02

- fix(mcp): answer `tools/list` on both the operator and the worker MCP surface
  with `ttlMs` (60 s) and `cacheScope: private` when the request negotiated MCP
  2026-07-28 or later, so such clients no longer reject the tool list (Claude
  child agents lost `notify_orchestrator`); 2025-11-25 and earlier sessions
  keep their byte-identical replies

No schema change. The client-side `mcp_catalog` probe remains legacy-only.


## [0.19.4] - 2026-10-01

- feat(retention): keep the newest 100 logical agent sessions alongside
  fourteen-day expiry; count resumes once, protect active references and
  reclaim count-pruned run directories through bounded admission-safe checks

The database schema remains 22. Active and otherwise protected sessions may
temporarily exceed the count limit. No migration from 0.19.1–0.19.3 is needed.

## [0.19.3] - 2026-10-01

- fix(delivery): require a correlated native Claude inbox receipt before
  marking completion and worker notices delivered; verify receiver process
  credentials, bound receipt reads, and remove only owned reply sockets
- fix(delivery): persist safe Claude attempt diagnostics and stop uncertain
  retries after three attempts instead of reporting success from a socket write

The database schema remains 22. Receipt confirmation proves inbox acceptance,
not that the recipient model has read the notice.

## [0.19.2] - 2026-10-01

- fix(maintenance): schedule database expiry independently from filesystem
  cleanup, avoiding repeated idle writer transactions during file backlogs;
  defer contention and record safe SQLite primary and extended result codes
- feat(config): add `core.timeout_multiplier`, defaulting to 1.2 (+20%), for
  explicit and default agent timeouts; preserve inherited resume allowances
  without compounding and retain historical configuration snapshot digests

The database schema remains 22. Set `core.timeout_multiplier = 1.0` to disable
the timeout margin. Existing admitted runs keep their original deadlines.

## [0.19.1] - 2026-09-30

- perf(storage): share immutable runtime assets and compatible native Codex
  caches across independent starts while keeping history, databases,
  credentials, generated configuration and worker capabilities private
- feat(storage): add offline `storage status`, `storage compact` and
  `storage recover` commands for retained homes; preserve their original
  snapshot digests and resume history, with schema 22 guarding the new layout
- fix(storage): retain shared data while a home or recovery operation still
  references it, and qualify native launches before publishing shared assets;
  the shared-store launch protection is currently qualified on macOS only

Upgrade: use the new binary's `config migrate` procedure before installing
against an existing schema-21 home (`agent-run doc migrations`). Installation
does not silently migrate the database; compaction is a separate offline step.

## [0.19.0] - 2026-09-28

- feat(tui): ship `agent-run-tui` as a separate read-only terminal observer
  with live agent cards, transcripts, answer viewing and mouse navigation
- feat(install): install both native binaries from the same versioned release
- fix(tui): keep transcript reads independent of pending list watches and show
  only the stable public agent identity

- fix(identity): expose only the stable agent ID in public responses, completion
  and worker notices, CLI output, and hook context; keep execution records private
- fix(binding): pin delayed notification bindings and CLI waits to the admitted
  execution using the existing lineage counter, preserving legacy receipt support
- fix(history): list each logical agent once and keep transcript pagination
  continuous across resumes without rewriting prior messages or answer content

Public contract change: run and attempt identifiers are no longer returned;
legacy execution selectors remain accepted but are hidden from discovery.
Reconnect Agent Run MCP clients together with the broker update so their
binding receipts use the matching format. No database migration is required.

## [0.18.2] - 2026-09-28

- fix(runtime): forward resolved Rust roots to Codex MCP tools, avoid repeated
  remote catalog downloads, and reuse identical same-account native plugin
  cache blocks after verified cleanup while keeping each run's files private

- perf(runtime): clone managed plugin and skill snapshot files on supported
  macOS filesystems, preserving per-run isolation and historical verification;
  retain the byte writer on unsupported volumes or incompatible source metadata

## [0.18.1] - 2026-09-28

- fix(retention): expire unreferenced run directories, completed deployment and
  migration backups, and obsolete configuration/profile backups after 14 days
- fix(retention): preserve retained session and credential references, pending
  recovery, and unknown filesystem entries during bounded background cleanup
- fix(logging): write UTC-daily component logs and expire old daily files
  after 30 days; preserve undated legacy and launchd logs with unknown writers
- fix(maintenance): keep database expiry and vacuum running independently of
  filesystem cleanup failures, and reclaim verified stale Desktop relay sockets

No configuration or database migration is required. Restart the broker after
installation to enable filesystem cleanup; long-lived clients adopt daily
logging when restarted. Shared runtime-home optimization is not included.

## [0.18.0] - 2026-09-28

- feat(workers): add a separate one-tool MCP for durable worker-to-orchestrator
  reports, bound to an active run and attempt with no recipient selector
- feat(delivery): deliver worker reports through the existing outbox and Desktop
  transports without ending the run or changing completion delivery status
- feat(roles): attach the worker channel to newly frozen schema-2 roles while
  preserving historical snapshots on resume

Requires the paired database upgrade to schema 21 and refreshed Desktop Agent Run
MCP frontends for worker-message delivery. The operator tool table is unchanged.

## [0.17.2] - 2026-09-28

- fix(delivery): send the callerSource field required by the current Codex Desktop
  native tool protocol, restoring completion notifications
- fix(delivery): classify correlated invalid-parameter replies as rejected while
  retaining ambiguity for interrupted calls and unknown execution errors
- test(delivery): cover the required caller identity and distinguish known rejection
  from uncertain delivery

Reconnect Agent Run MCP clients after installing so their long-lived Desktop
frontends load this fix. Restarting only the broker does not refresh those clients.
No configuration or database migration is required.

## [0.17.1] - 2026-09-27

- fix(roles): prepend shared worker instructions to new canonical roles so
  delegated agents focus on execution and concise final reports instead of
  conversational progress narration; preserve verification and approval obligations
- fix(roles): freeze the complete role prompt for continuation without duplicating
  the preamble or changing historical sessions
- docs: describe the shared prompt asset and its native Claude/GLM and Codex delivery

No configuration or database migration is required. The new instructions apply
to newly created sessions; resumed sessions retain their admitted prompt.

## [0.17.0] - 2026-09-27

- feat(mcp): declare global servers once and narrow their exact tool sets in
  catalog configuration and individual profiles; preserve existing string-only profiles
- feat(mcp): use Codex native enabled_tools and Claude/GLM native disallowedTools
  computed from bounded, authenticated tools/list discovery before each attempt;
  MCP connections remain direct, with no filtering proxy
- fix(lifecycle): journal temporary discovery process identities before execution,
  clean them on errors and cancellation, and recover them after supervisor crashes
- fix(resume): preserve frozen MCP selections and refuse newly revoked tool grants
- feat(diagnostics): show selected MCP sources and tool counts in compact start/resume responses
- docs: describe configuration examples and Claude's launch-time catalog limitation;
  tools added after discovery are not covered by the generated deny list

Existing schema-2 configuration and schema-20 databases need no migration.

## [0.16.1] - 2026-09-25

- build(deps): update MCP, SQLite, hashing and TOML dependencies and GitHub
  artifact actions
- feat(routing): require orchestrators to read the dynamic delegation guide
  before choosing a provider, model, effort and profile
- fix(services): optionally reuse an already-ready external backend before
  spawning, recover a lost startup race only after owned cleanup, and never
  claim or stop the external process; preserve ownership across broker restarts
- build: schema 20 records managed/external service ownership and keeps every
  historical generation managed; paired configuration/database migration is required
- fix(services): support external CodeGraph readiness in the shipped probe
  while retaining PID verification for broker-owned instances

- fix(continuations): use the existing idempotent broker client for CLI and MCP
  resumes, preserving one request key across a bounded transport reconnect
- docs: align operator guidance with current provider, permission, migration,
  quota, continuation and transport contracts
- docs(models): document verified GLM effort passthrough and explicit defaults;
  cover low, high and max in the custom-provider adapter regression test

## [0.16.0] - 2026-09-25

### Changed

- Agent identities now remain stable across explicit resumes. Public responses
  include an immutable `run_id` for each execution; historical reads and controls
  accept that selector. Existing run ids remain aliases for their logical agent.
- Completion notices and binding hooks distinguish the stable agent from the
  exact completed run. Resume transport retries reuse an idempotency key.

### Compatibility

- **Breaking:** `agent_id` selects the latest execution of a lineage. Supply
  `run_id` to retrieve or control a specific historical execution. Stored rows,
  native history and the SQLite schema are unchanged.

## [0.15.0] - 2026-09-25

- feat(mcp)!: render all public tool results with compact, embedded MiniJinja
  templates instead of duplicating the full structured JSON into model context;
  preserve answer text, pagination, typed errors and actionable lifecycle diagnostics
- feat(mcp): retain only the durable `agent_id` as structured metadata for
  `start` and `resume`, preserving automatic chat binding; the broker socket
  and existing CLI commands keep their structured JSON contracts
- feat(delegation): add the read-only `delegation_guide` tool and
  `agent-run delegation-guide` command with current provider order, quota
  evidence, admissible profiles, configured effort choices and recommendation prose
- feat(templates): keep provider/model guidance and shared profile lists compact,
  with one template per tool and a shared error template; templates are sealed
  with the binary and require no runtime filesystem loader

## [0.14.0] - 2026-09-24

- fix(store): expire completed database history after fourteen days while
  retaining active work and recovery dependencies; reclaim free pages in
  bounded incremental-vacuum batches, prepared by the schema-19 migration
- feat(migration): upgrade existing schema-2 homes with an explicit target
  configuration while preserving account references and history; reuse paired
  rollback and stream database verification without whole-database allocations
- feat(services): warm configured foreground backends before harness launch,
  share durable generations across agents, monitor readiness, and stop after
  thirty minutes without active agents; recover owned services and interrupted
  readiness probes after broker restart
- fix(supervisor): checkpoint captured descendants and use fresh identity
  checks to recover their cleanup even after the original harness leader exits
- build: schema 19 stores broker-owned service generations, agent leases,
  startup gates and captured process identities, with indexed history cleanup
- feat(install): install or update a sealed release with curl/wget, preserving
  configuration and data and refusing active or incompatible installations
- feat(capacity)!: run externally configured quota executables with private JSON
  input and normalized JSON output; remove the embedded Lua runtime
- fix(supervisor): observe the primary harness PID independently of inherited
  pipes and terminate captured descendants on exit
- fix(mcp): bound test fixture lifetimes and stop the Rust frontend when its
  desktop transport parent disappears

## [0.13.3] - 2026-09-24

- fix(reconcile): restrict orphaned-attempt diagnostic lookup to its indexed agent history so a large transcript cannot hold the SQLite writer and block broker commands
- fix(reconcile): mark a verified-dead supervisor lost even if it exited before recording an engine group; release only a prepared attempt with never-spawned proof and retain uncertain spawning ownership
- 0.13.3 publishes a native artifact only for macOS Apple silicon; Linux x86-64 remains a non-blocking validation lane with no published artifact

## [0.13.2] - 2026-09-24

- fix(supervisor): settle verified descendant cleanup after the process group exits instead of losing runs when short-lived helpers finish moments later
- fix(supervisor): record bounded cleanup failures and route supervisor errors to their component log without persisting task text or credentials
- fix(delivery): use schema-2 retry policy after migration so a claimed notice reaches a durable result instead of repeating a validation failure
- fix(transcript): redact launch credentials across Claude and Codex text fragments, tool output, native event diagnostics, and sealed answers before persistence
- fix(transcript): preserve nonsecret streamed text, flush pending Codex fragments on terminal turns, and redact failures before truncation
- fix(config): apply offered model effort defaults to the frozen launch while preserving caller replay intent; reject unsupported model parameter keys
- fix(auth): refuse provider login selectors that ambiguously name one account label and another account id
- fix(doctor): detect schema-2 provider bindings that cannot resolve against the registered accounts without mutating state
- fix(capacity): treat a valid empty schema-2 provider catalog as a successful empty collection round
- docs: align provider cutover and continuation guidance with the implemented Codex A→B proof and Claude-family refusal
- 0.13.2 publishes a native artifact only for macOS Apple silicon; Linux x86-64 remains a non-blocking validation lane with no published artifact

## [0.13.1] - 2026-09-23

- fix(claude): schema-2 Claude Code and custom gateway launches use the
  admitted canonical role's skill list to authorize whole-plugin exports;
  undeclared plugin skills still fail before the engine starts
- fix(doctor): flag a schema-2 home whose profile catalog has no canonical
  roles, before an operator resumes agent launches
- 0.13.1 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.13.0] - 2026-09-23

- feat!: schema-2 provider configuration; public `start` takes an explicit
  provider and model, resolves accounts from the registry, and ranks them from
  account-scoped quota observations. A schema-1 home must run the one-time
  paired `config migrate` (state schema 16 to 17) before any other command
- feat: provider catalog exposes configured models and recommendations without
  account choices; Codex app-server and bounded Claude/GLM collectors replace
  CodexBar for quota readings
- feat: `transcript --follow --format text` streams model output and tool
  activity as the run proceeds
- feat: explicit provider resume continues the recorded native session as a
  new logical child; an authoritative quota exhaustion switches a Codex run to
  another account within the same logical run. Claude-family routes refuse
  cross-account continuation; a custom Codex gateway follows the Codex
  harness contract when its frozen connection and native history verify
- feat: one enforced overall run deadline, handoff checks serialized with
  cancellation, and proof-gated recovery of orphaned provider attempts
- fix: quota pools are matched to models through recorded per-window
  membership rather than pool names
- 0.13.0 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.12.6] - 2026-09-23

- fix(claude): resumed Claude/GLM agents keep the parent's `--plugin-dir`
  list; resume previously dropped every plugin, so agent-ide hooks and skill
  plugins were missing (`unavailable: host_binding`, `Unknown skill`). Snapshots
  from 0.12.5 and earlier rebuild the list from the recorded runtime and profile
  or fail with an integrity error
- 0.12.6 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.12.5] - 2026-09-22

- fix(mcp): replace Desktop-launched MCP with the supplied signed Node frontend,
  which owns the native-tools pipe and long-lived typed completion relay while
  its Rust MCP child runs without host capabilities
- fix(mcp): preserve direct MCP `initialize` and `tools/list` service with a
  fixed bounded warning when the optional frontend path is malformed, missing,
  non-executable, or fails during `exec`; fallback never opens a native-host
  client
- 0.12.5 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.12.4] - 2026-09-22

- fix(core): continue Codex relay discovery past stale endpoints so a live
  listener beyond the first sixteen candidates can receive completion notices

## [0.12.3] - 2026-09-21

- fix(core): compare Codex readable and writable root echoes as exact multisets
  so app-server ordering differences no longer reject an otherwise identical
  managed Projects grant
- test(core): keep extra, missing, duplicate, malformed, and reordered readable
  and writable root cases fail-closed under focused regression coverage
- 0.12.3 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.12.2] - 2026-09-21

- feat(codex): accept multiple operator-authorized write roots through
  `workspace_roots = ["...", "..."]`, while preserving the legacy singular
  `workspace_root` declaration and rejecting configurations that declare both
- fix(codex): admit write workdirs below any configured root, require every root
  in a managed Projects policy, and generate the complete root set for unmanaged
  Projects without widening access to the rest of the home directory
- docs(config): expose the plural snapshot and operator contract, including that
  a write role admitted under one root receives write access to every configured
  Projects root
- 0.12.2 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.12.1] - 2026-09-21

- fix(cli,mcp): `cancel` returns the current agent view with top-level status
  after enqueuing the durable cancellation, restoring the archived response
  shape shared by CLI, socket, and MCP transports
- fix(core): lost-process reconciliation drains late pending steer/cancel
  commands through the shared completion path, and finalizes pending commands
  inside the transaction that commits the lost status so a crash cannot strand
  them behind a terminal row
- fix(cli): the CLI parser carries the package version so `--version` prints it
- fix(config): reload adoption and rejection are recorded in bounded process
  logs naming the active SHA-256 revision; adoption is logged only after the
  snapshot is installed, and no config contents, paths, environment values, or
  credentials are persisted
- fix(mcp): the `start` tool description names both direct host-visible engine
  aliases and is pinned to the archived Python baseline plus exactly that
  guidance
- fix(platform): parse `/proc/<pid>/stat` as bytes so a non-UTF-8 command name
  can no longer discard leader identity and fail Linux cleanup observation
- fix(core): classify a non-socket Claude UDS endpoint as unavailable instead
  of session-gone; Linux reports `ECONNREFUSED` for both
- test(core,store): derive Codex app-server fixture paths from the host temp
  directory and run the `chflags uchg` reopen fixture only on macOS so Linux
  validation passes
- chore: remove the completed Rust migration archive and its migration-only
  `xtask evidence verify` and `xtask qualify` commands; release safety stays
  with the workspace checks, source archive verification, the sealed native
  release, and the Desktop transport fixture
- 0.12.1 publishes a native artifact only for macOS Apple silicon; Linux
  x86-64 remains a non-blocking validation lane with no published artifact

## [0.12.0] - 2026-09-20

- feat!: make the self-contained Rust broker the sole primary implementation
- build!: replace interpreter packages with a sealed macOS Apple-silicon
  binary; Linux release and qualification are deferred
- ci!: gate releases with Rust-only macOS checks and sealed verification while
  retaining Linux as visible non-blocking validation
- fix(codex): honor safe plugin-declared relative hook manifest paths
- feat!: remove the deprecated Qwen runtime; legacy Qwen configuration now
  fails with explicit removal guidance

BREAKING CHANGE: Python packages, interpreter-based installation, and the
Python implementation are no longer shipped from the primary branch. Install
the native release artifact and use the built-in `codex`, `claude`, or `glm`
runtime aliases.

## [0.11.15] - 2026-09-15

- docs(codex): clarify snapshot helper contracts
- refactor(codex): isolate runtime snapshot helpers
- fix(codex): prepare project trust before sealing runtime

## [0.11.14] - 2026-09-15

- test: isolate native settings runtime homes
- fix(config): reserve native capability and auth controls
- docs(config): clarify native preference validation
- test(config): materialize snapshot-restored settings
- fix(config): tighten native_settings review findings
- feat(config): declarative native runtime settings
- fix(codex): reuse managed permission profiles
- fix(codex): keep runtime test caches sandboxed

## [0.11.13] - 2026-09-15

- fix(codex): preserve reviewed network rules on prepare

## [0.11.12] - 2026-09-15

- feat(codex): opt into reviewed workspace network

## [0.11.11] - 2026-09-15

- fix(codex): verify named-profile runtime roots

## [0.11.10] - 2026-09-15

- fix(codex): verify Projects profile on launch

## [0.11.9] - 2026-09-14

- feat(codex): add native permission guards

## [0.11.8] - 2026-09-14

- fix(launchd): raise API broker file limit (#46)

## [0.11.7] - 2026-09-10

- docs(claude): clarify unlabelled home and config env contract

## [0.11.6] - 2026-09-10

- docs(claude): document native credential home
- fix(claude): preserve host HOME for native credential state
- fix(claude): resolve native config home from login account

## [0.11.5] - 2026-09-09

- fix(capacity): preserve host path in launchd

## [0.11.4] - 2026-09-09

- refactor(codex): split error classification
- fix(codex): classify provider overloads

## [0.11.3] - 2026-09-09

- fix(adapters): inherit installed Rust homes

## [0.11.2] - 2026-09-09

- fix(codex): admit public GPT-6 profiles

## [0.11.1] - 2026-09-09

- fix(capacity): restore forecast-based routing

## [0.11.0] - 2026-09-09

- test(roles): canonicalize fixture command path
- fix(api): isolate list long polls
- test(supervisor): prepare detached launch fixtures
- test(capacity): remove obsolete history coverage
- test(service): follow supervisor preparation boundary
- test(service): remove obsolete bootstrap wait
- fix(claude): reap leader after group cancellation
- test(runtime): execute preparation at supervisor boundary
- test(capacity): read current identity snapshots
- feat(cli)!: fold waiting into start
- feat: restore push delivery and operator tools
- refactor!: shrink public agent tool surface
- refactor!: remove completion delivery pipeline
- refactor(capacity)!: keep only current snapshots
- test(runtime): align startup fixtures with supervisor preparation
- fix(runtime): require process proof for startup loss
- test(runtime): prepare captured supervisor launches
- refactor(tui)!: remove standalone terminal dashboard
- feat(supervisor): remove automatic runtime timers
- test(supervisor): prove explicit cancel cleanup
- feat(status): expose factual agent revisions
- refactor(supervisor): own preparation before ready
- fix(runtime): tighten resolved role decoding
- fix(runtime): preserve resolved role compatibility
- fix(runtime): compile isolated resolved role contracts
- test(claude): cover inherited host environment
- refactor(config): move runtime readiness out of launch
- refactor(adapters): compile resolved roles through one boundary
- feat(auth): default to native runtime accounts
- feat(roles): resolve one canonical runtime contract
- refactor(adapters): inherit host development environment

## [0.10.2] - 2026-09-08

- fix(snapshots): preserve legacy resume compatibility
- fix(claude): protect scoped credential config
- fix(claude): preserve scoped credential state
- feat(claude): add scoped CLI login
- fix(claude): scope CLI credential refresh state

## [0.10.1] - 2026-09-08

- Fix bounded MCP release smoke (#27)

## [0.10.0] - 2026-09-08

- Stabilize core execution and recovery (#25)

## [0.9.0] - 2026-09-07

- feat(codex): review developer write escalations
- fix(codex): disable login shells for developer environments
- docs(runtime): link supported developer environment adapters
- refactor(codex): move launch environment preparation
- refactor(claude): keep adapter focused
- fix(claude): render effective MCP environment
- fix(qwen): preserve declared developer toolchains
- feat(claude): integrate developer-environment presets and command policy
- feat(codex): apply developer environments to launches
- feat(qwen): connect declared developer environment providers
- fix(codex): align native thread grants with the app server schema
- test(runtime): preserve lexical command path evidence
- feat(runtime): add configurable command denial policies
- feat(config): add declared developer environment presets
- fix(codex): provision declared Rust for shell and MCP

## [0.8.0] - 2026-09-06

- fix(codex): negotiate experimental workspace roots capability
- docs: declare owner-authorized native and agent-run parity
- refactor(adapters): separate static policy and TOML helpers
- fix(rust): provision coding shells and MCP environments explicitly
- docs: verify worktree source selection before tests
- fix(start): distinguish handoff and supervisor diagnostics
- test(start): verify prepare stage before release
- fix(start): log preparation stage entry
- fix(start): log preparation stage on failure
- test(codex): cover multiple runtime workspace roots
- fix(codex): send runtime workspace roots
- docs: clarify scoped fixture checks and Codex root grants
- fix(resume): exclude unsupported opencode continuation
- feat(resume): expose native continuation across runtime adapters
- fix(resume): preserve profile grants and accepted request replay
- chore: checkpoint native session continuation
- feat(adapters): carry native session identity in launch plans
- fix(codex): retain extended context settings on generation

## [0.7.3] - 2026-09-05

- fix(codex): preserve streamed whitespace and early-exit evidence

## [0.7.2] - 2026-09-05

- fix(runtime): harden supervised execution and workflow recovery

## [0.7.1] - 2026-09-05

- fix: keep Python hooks working in isolated runtime homes (#15)

## [0.7.0] - 2026-09-05

- build!: require Python 3.14

## [0.6.4] - 2026-09-05

- feat(delivery): add failure guidance to completion notices

## [0.6.3] - 2026-09-04

- fix(glm): preserve bounded stderr diagnostics
- docs(release): add one-command operational runbook
- feat(release): automate verified publication and local deployment

## [0.6.2] - 2026-09-04

- Prevented accepted starts from being marked lost while a live coordinator is
  preparing them or waiting to hand ownership to the supervisor.
- Bounded preparation ownership to 120 seconds, preserving orphan cleanup and
  preventing expired or cancelled workers from launching a runtime later.
- Kept supervisor process-group updates valid after a successful handoff and
  moved process identity probes outside SQLite write transactions.
- Added schema v11 startup ownership fields. Restart long-lived agent-run
  processes and reconnect MCP clients after upgrading.

## [0.6.1] - 2026-09-04

- Fixed the dashboard reporting the API as unavailable on stores with many
  agents: a refresh now lists orchestrators and active agents only, fetches
  finished agents just for the opened session at most every 15 seconds, skips
  transcript polling for runtimes that never stream one, and waits up to 20
  seconds for a busy server instead of 5.

## [0.6.0] - 2026-09-04

- Added `agent-run-tui`, a standard-library curses dashboard shipped as the
  separate `agent_run_tui` package: orchestrator sessions with host runtime,
  working directory, and child counters, then each session's running and
  finished agents as bordered cards with status glyphs and elapsed time. Data
  is read only through the JSON-RPC socket in a background thread; keys work on
  Latin and Russian layouts; selection follows session and agent ids across
  refreshes.
- Resolved session titles from the host runtime's own files (Claude Code
  custom titles and history, Codex thread names and rollout metadata) with
  validated ids and incremental, cached reads.
- Added the read-only `list_orchestrators` tool to the shared CLI/MCP/socket
  surface with active and total child counters per orchestrator session, and
  exposed the launch `effort` on agent views.

## [0.5.0] - 2026-09-04

- Added a bounded priority bonus for available manual Codex reset credits, read
  from the existing account-scoped app-server response and preserved in capacity
  snapshots. One reset gives a 1.5x factor; further resets approach a 2x ceiling.
- Kept exhausted and stale quota routes excluded regardless of reset credits;
  accounts return only when fresh quota evidence confirms availability. Credits
  are never redeemed automatically, and Spark receives no reset-credit bonus.
- Exposed the reset-credit count and bonus separately from configured priority
  multipliers. Older snapshots without the optional metadata remain compatible.

## [0.4.1] - 2026-09-03

- Fixed successful engines being misclassified when they exit before process-group
  discovery; completion still requires the actual outcome, a verified answer,
  and proof that no owned processes remain.
- Prevented native cancellation of unverified owned processes, including PIDs
  observed in the wrong group, and tightened leaderless-group cleanup checks.
- Standardized compact Claude and Codex completion notices with one packaged
  template. The MCP `start` description and `doc completion` now share the
  handling instructions and format instead of repeating them in every notice.
- Stabilized asynchronous-start tests without imposing execution order or
  weakening durable-failure and idempotency checks.
- Kept schema v10 and relay wire v1/v2 compatibility. Reconnect existing Codex
  agent-run MCP hosts after upgrading to load the compact notice template.

## [0.4.0] - 2026-09-03

- Added quota-aware runtime ordering through the CLI, MCP, and socket API,
  using burn rate, reset time, and shared physical quota pools.
- Added configurable runtime, account, and quota-lane priority multipliers;
  exhausted or unknown routes remain excluded from the usable order.
- Replaced automatic raw-quota context with a changed-only priority summary,
  while leaving role and model suitability decisions to the orchestrator.
- Improved scheduled quota collection with account-scoped failure isolation,
  honest degraded outcomes, current OmniRoute cache observations, and reset
  timestamp jitter handling.
- Routed Codex completion delivery exclusively through the signed Desktop
  relay, with no direct queue fallback.
- Structured agent completion notices as a concise list with ID, status,
  runtime/model/effort, and result lookup guidance; retained compatibility
  with older relay hosts.
- Added the schema v10 quota-topology migration. Restart long-lived agent-run
  processes after upgrading, and reconnect the agent-run MCP connection in
  Codex to activate the richer notification format.

## [0.3.1] - 2026-09-02

- Accepted the LSP plugin's `PostToolUseFailure` hook in Codex plugin trust
  materialization, restoring Codex launches after the plugin event expansion.

## [0.3.0] - 2026-09-02

- Made `start` durably asynchronous: runtime authentication, materialization,
  preparation, spawn, and READY no longer block neighboring requests, while
  cancellation and unowned-start reconciliation remain exact.
- Routed one-shot CLI starts through the resident broker so accepted workers
  outlive the CLI process and unavailable brokers fail explicitly.
- Added schema v9 immutable, bounded, redacted Codex queue attempt evidence and
  exposed the latest safe summary through `status.delivery.last_attempt`.
- Resolved the public Claude `fable` alias to Claude Fable 5.1 while preserving
  the stable configured and persisted model id.
- Stopped read-only state inspection from attempting to change database modes.

## [0.2.1] - 2026-09-01

- Prevented an exiting resident API daemon from unlinking the replacement
  daemon's Unix socket during launchd restarts.

## [0.2.0] - 2026-09-01

- Added isolated multi-account Codex authentication, account-aware workflows,
  and per-account capacity reporting.
- Made MCP a uniform thin proxy over the launchd-manageable resident Unix-socket
  daemon while preserving the shared 17-tool surface.
- Hardened detached supervision with targeted child reaping,
  `posix_spawn(..., setsid=True)`, bounded startup headroom, and exact cleanup
  evidence under launchd load.
- Restored live Codex model metadata automatically and allowed slow app-server
  initialization without truncating the agent execution budget.
- Added native Claude/Fable capacity sampling with verified TLS handling.
- Fixed Qwen macOS sandbox startup by bypassing the Xcode Git shim; Qwen can run
  without unsupported Agent-LSP/codegraph grants.

## [0.1.0] - 2026-08-31

First public release.

- Durable asynchronous runs for Codex, Claude Code, GLM, Qwen Code, and OpenCode.
- Shared CLI, MCP, and Unix-socket JSON-RPC tool surface.
- SQLite-backed state, verified outcomes, delivery, capacity tracking, and run statistics.
- Resumable multi-step workflows with parallel and pipeline execution.
- Isolated runtime homes, explicit read/write permissions, diagnostics, and operator guide.

[Unreleased]: https://github.com/DKotsyuba/agent-run/compare/v0.12.4...HEAD
[0.12.4]: https://github.com/DKotsyuba/agent-run/compare/v0.12.3...v0.12.4
[0.12.3]: https://github.com/DKotsyuba/agent-run/compare/v0.12.2...v0.12.3
[0.12.2]: https://github.com/DKotsyuba/agent-run/compare/v0.12.1...v0.12.2
[0.12.1]: https://github.com/DKotsyuba/agent-run/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.12.0
[0.11.15]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.15
[0.11.14]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.14
[0.11.13]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.13
[0.11.12]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.12
[0.11.11]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.11
[0.11.10]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.10
[0.11.9]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.9
[0.11.8]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.8
[0.11.7]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.7
[0.11.6]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.6
[0.11.5]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.5
[0.11.4]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.4
[0.11.3]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.3
[0.11.2]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.2
[0.11.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.1
[0.11.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.11.0
[0.10.2]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.10.2
[0.10.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.10.1
[0.10.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.10.0
[0.9.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.9.0
[0.8.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.8.0
[0.7.3]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.7.3
[0.7.2]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.7.2
[0.7.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.7.1
[0.7.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.7.0
[0.6.4]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.6.4
[0.6.3]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.6.3
[0.6.2]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.6.2
[0.6.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.6.1
[0.6.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.6.0
[0.5.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.5.0
[0.4.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.4.1
[0.4.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.4.0
[0.3.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.3.1
[0.3.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.3.0
[0.2.1]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.2.1
[0.2.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.2.0
[0.1.0]: https://github.com/DKotsyuba/agent-run/releases/tag/v0.1.0
