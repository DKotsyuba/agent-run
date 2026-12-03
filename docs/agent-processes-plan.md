# Agent processes, completion wakes, and output peek

Status: proposed design. Implementation and provider qualification are separate work.

## Current behavior and scope

In run `ag-20261202-145928-ff1241b64d`, a detached pipeline wrote
`runs/grid-range/detached-pipeline.log` and exited outside the worker's process
tree. The orchestrator noticed manually after an estimated 40–90 minutes.
Codex's existing `agent-run/native-job-completed` path requires an owned native
item and, for unified-exec commands, proof of a model-visible pending handle.
It cannot discover a pipeline after its launching tool has returned. See
[Codex's completion path](../crates/agent-run-core/src/codex.rs) and [Idle health checks](idle-ping.md).

Run will observe explicitly registered detached PIDs, admit a completion event
into the same worker's native session, and expose bounded process snapshots and
output reads to the owner. Watch registration gives Run observation authority.
The existing supervisor still owns signalling, reaping, recovery cleanup,
explicit finish and success evidence. Linux subreaper adoption can still make a
detached descendant cleanup-owned. A watch receipt gives no assurance that any
process will survive supervisor cleanup or a host restart.
See [Architecture](architecture.md), [Process identity](process-identity.md),
[Explicit completion](explicit-finish-plan.md), and [Runtime contract](runtime-contract.md).

## A. Worker watch and wake

Add `watch_process` to the [private worker MCP](../crates/agent-run/src/transport/worker_mcp.rs).
Use the versioned domain catalog and fixed `worker/call` dispatch. Broker and
writer enforce the enabled catalog/role, current execution, exact attempt,
worker capability and admitted UID. In a shared deployment the broker also
checks peer UID against the admitted worker route. Inputs cannot name a
recipient, execution, account or native session. No orchestrator notification
binding is required because the destination is this worker's own native session.

| Field | Contract |
| --- | --- |
| `request_id` | Required stable retry key, 1–128 ASCII letters, digits, dot, underscore or hyphen |
| `target` | Closed union of `{pid, start_token?, pid_namespace_inode?}` or `{previous_watch_id}`; PID is a local positive integer greater than one |
| `label` | Optional single-line UTF-8, max 128 bytes; omitted on rebind |
| `log_path` | Optional UTF-8 path, max 1024 bytes; relative to frozen workdir or absolute within an eligible root; omitted on rebind |
| `completion_marker` | Optional exact single text line, max 128 bytes, requires `log_path`; omitted on rebind |

Reject nulls, unknown fields, controls and malformed values. Registration returns
`{version:1, watch_id, pid, started_at_ms, state, duplicate, output_status}`.
It acknowledges durable admission. Exact authenticated retry returns the
original receipt, including after process exit. Changed inputs under the same
key conflict. A second key for the same live identity conflicts unless it is
the permitted continuation rebind. Use existing typed domain error envelopes
with fixed reason codes for invalid input, stale identity, unavailable
observation, unsupported role and capacity.

### Identity and admission

- Reuse the platform's exact start token and observed UID. Require the local PID
  namespace and Linux boot ID/start ticks or macOS kernel start time plus a
  trustworthy boot scope for durable recovery. An optional caller token is a
  compare-and-refuse fence. Bind every retained identity to its attempt and UID.
- Accept a live PID only after proving current ancestry from the verified harness
  or matching an exact identity previously captured by its supervisor. When
  available, a supervisor-assigned, access-controlled per-run cgroup can supply
  membership evidence under the same UID and identity checks. One live identity
  can belong to only one watch across the broker.
- Register the final long-lived process while a verified ancestor is still
  available. For example, keep a Run-owned launcher alive until the exact PID
  has a watch receipt. A pipeline should watch its long-lived coordinator, which
  waits for the pipeline and reports its outcome. An already escaped PID with
  zero trusted provenance is refused even if the worker knows its PID or log
  path. A stale PID file cannot establish provenance.
- On Linux use a pidfd for exit readiness when available. Check identity before
  and after acquiring it so it cannot bind a replacement PID. Reopen after
  restart only after revalidating the persisted identity. Poll exact kernel
  identity as the fallback and on macOS. A verified zombie, disappearance with
  reliable visibility, or a different incarnation settles the original PID as
  exited. A new boot settles it as exited with reason `host_reboot`.
  Denied, hidden and unreadable targets give `observation_unavailable` and retry
  with backoff. The watcher neither waits on unrelated children nor reaps them.
- Use authoritative wait status only when an existing Run child owner collected
  it for this identity. The optional marker is an exact-line hash checked in
  the bounded tail after exit, relative to the admitted file's original EOF.
  Report `seen` or `unconfirmed`. A marker cannot report exit status, trigger a
  wake on its own or make the execution successful. PID-free watching is out of v1.

### Delivery and recovery

Persist the observation result and a stable watch completion key in one writer
transaction. In that transaction queue a typed process-completion command when
the exact eligible delivery attempt is active and has neither accepted finish
nor pending or claimed cancellation. Use the existing command queue, idle
claim gates and native steer input. The existing Codex enqueue helper resolves
the current attempt by execution. The new operation must check the supplied
exact attempt, verify it again at claim and fence it before native input.
Cancel has priority, and finish stops new turns. A normal native job wake and
a process-watch completion are independent producers. Workers should use a
watch for a detached job whose launch tool returns synchronously.

On claim, assemble a total notice of at most 4096 UTF-8 bytes under
`agent-run/process-completed`. Include watch ID, PID, safe label, verified
`exit_code` or `signal` when available, otherwise `exited`, and the redacted
log path and last 20 lines when available (at most 2048 tail bytes). Include a
fixed absence reason when output cannot be read safely. Frame the whole
notice as untrusted process data that conveys neither approval nor a new task.
Retain queue/claim/input disposition separately. A queued receipt does not prove a
native turn started. Resolve known pre-input failures under the original
completion key while the attempt remains eligible. A crash or uncertain write
after claim is shown as `delivery_unknown` and never starts a second turn.

- **Broker restart with live supervisor.** Reload due watches from SQLite,
  revalidate the recorded identities, recover unclaimed commands and use the
  same worker session. Do not recreate claimed commands.
- **Supervisor lost or worker closed.** Keep observing eligible detached
  identities for the bounded history window. Completion becomes owner history
  when finish, loss or closing prevents delivery. A cancelled execution stops
  wake eligibility permanently; its watch may remain visible to the owner.
  No wake restarts a worker or alters a terminal summary.
- **Explicit resume.** A successor can call with `previous_watch_id` from its
  immediate predecessor in the same lineage. Require the successor's exact
  enabled attempt, same UID/route and a compatible frozen grant for any output
  reference. Revalidate a live identity. A retained completion may be delivered
  on rebind only when no prior native input was attempted and cancellation did
  not win. Move the delivery binding and suppress any unclaimed old command in
  one transaction. Retain the original attribution. No automatic transfer,
  old capability reuse or replay of uncertain delivery. Normal continuation and
  cleanup admission rules still apply. Old snapshots retain their catalog.

A positively verified live watch counts as a pending producer for idle-health
decisions. Use the same activity fences as owned native calls. An unavailable
watch is shown as uncertain and cannot indefinitely suppress idle observation.

Use the same schema for explicit-finish Codex, Claude Code and OpenCode. Their
loops already support idle-gated steering in
[`codex.rs`](../crates/agent-run-core/src/codex.rs),
[`stream.rs`](../crates/agent-run-core/src/stream.rs), and
[`opencode.rs`](../crates/agent-run-core/src/opencode.rs). First qualify Codex
for the reported gap. Enable Claude after proving same-session idle input and
acknowledgement with native task notifications interleaved. Enable OpenCode
after proving fresh idle/empty-inbox and same-session input proof. Missing
qualification means the tool is absent for that provider. Introduce a new worker
catalog version and maintain existing catalog proofs. Roll out to eligible
explicit-finish roles, including managed roles after their closed catalog and
enrollment checks are updated. Non-explicit and historical runtimes retain
their existing behavior.

## B. Owner process view

Use the verified harness root and descendants observed through parentage.
Merge exact attempt-owned capture rows, including trusted subreaper adoptions,
and explicit watches. Use group/session membership as a candidate filter that
requires corroborating ownership. A PID, PGID or SID alone can be reused.
Use a delegated per-run cgroup only when an installation can prove that Run
created it and controls membership. Existing deployments need no cgroup.

Workdir or TMPDIR can scope approved output locations. Shared workdirs, direct
run scratch directories and mutable child variables cannot prove process
ownership. Codex filters `AGENT_RUN_*` from tool shells today. V1 skips env scans
and launches no new inherited identity marker. A future host-enforced launch
boundary can improve attribution without classifying unrelated same-UID jobs.
Coverage describes observed processes. A short-lived or already escaped process
can be absent and still have run.

### Persistence and sampling

- Add a numbered migration, current-schema definition, version bump and
  historical migration tests. Store a watch row with opaque ID, exact origin
  and delivery attempt, UID/route, fenced PID identity, timestamps, state,
  request digest, exit evidence, bounded marker digest and command/disposition
  references. Uniqueness and capacity checks are transactional. Keep optional
  log locators in the private worker-account observation area. Seal the
  locator before committing its opaque reference, and return admission only
  after the writer commits. SQLite keeps opaque references and fixed reasons.
  Bind locators to the exact watch and account, and reclaim unreferenced
  prepared locators after a grace period. No raw argv, environment or output
  enters watch rows, shared command payloads or delivery diagnostics. Integrate
  expiry and lineage pruning so pending receipts and locators stay available for
  the promised lifetime.
- Keep live metrics and redacted display projections in a bounded in-memory
  sampler cache. Use lightweight kernel data on Linux and native process
  queries on macOS. Derive CPU percentage from two same-identity CPU-time
  samples over a monotonic interval (100% equals one core). Use RSS bytes and
  the kernel start time. Missing values and first-sample CPU are null. No
  per-snapshot SQLite writes; recent ordinary exits are a bounded volatile
  cache, using identity-matched Run exit evidence where available. Durable watch
  outcomes survive restart. Report a finished observation time separately
  from an authoritative exit timestamp if the latter is known.
- A broker maintenance worker polls due watches independently of Hub requests,
  using pidfd notifications where available. Dashboard sampling has coalesced
  per-host enumeration and demand-driven enrichment of selected agent rows.
  Observation reads run outside the sole writer and off the async executor.
  Use fair bounded pages, backoff, in-flight coalescing and per-UID rate
  limits. Budget exhaustion or stale cache returns partial coverage and never
  classifies unseen PIDs as exited. Account observers use the same budgets.

### Socket and Hub contracts

Hub's Tauri `hub_read`/watch seam uses a closed resource enum, fixed method
mapping and finite Unix NDJSON JSON-RPC reads. It validates socket owner,
parent mode and kernel peer UID. A configured broker UID supports protected
group endpoints. The terminal Hub also uses the native observer and a fixed
resource list. Discovery reads Run `ping`, `tools` and `capabilities`. Inventory
uses `list_agents`; execution-bound details already use `status`.
See [Hub's native read contract](../../agent-hub/docs/native-read-contract.md),
[socket client](../../agent-hub/src-tauri/src/run.rs), and
[adapter routing](../../agent-hub/src-tauri/src/adapters.rs).

Add a closed owner-only read pair in Run's socket control seam, alongside
existing socket-specific reads. Advertise the pair via an additive,
access-filtered `capabilities.agent_processes` entry with version, platform
coverage, limits and output source support. Keep the shared public tool table
for CLI/MCP/socket parity. These explicit socket reads stay outside the public
MCP catalog and private worker dispatch. Hub must check the capability on the
same connection configuration, with reconnect invalidation.

| Socket method / Hub resource | Request and response |
| --- | --- |
| `agent_processes` / `run.processes` | `{version:1, agent_id, sequence, expected_store_id, expected_execution_ref, limit?}` selects an exact execution. Returns store/execution fences, `sampled_at_ms`, coverage and bounded `items`. |
| `agent_process_output` / `run.process_output` | Same selector plus `process_id, source_id, lines?` (1–200, default 80). Returns fences, IDs, `sampled_at_ms`, source kind, optional safe path, `text`, `truncated` and availability. |

Hub obtains the selected execution reference from the versioned Run `status`
read. Verify the store, agent, sequence and execution before either process read
and reject mismatches as stale. An opaque `process_id` is scoped to the exact process incarnation and
execution, stable across snapshots while the record is retained. It cannot
encode permission to read. A `source_id` is a server-bound reference to an
eligible source for that process. No caller path, raw PID, time range,
arbitrary method, or provider handle enters the output API. The list returns
at most 64 items (default 32) ordered live watches, other live identities,
then newest observed exits. Report truncation explicitly. V1 takes one snapshot
with no cursor. Cap the encoded JSON-RPC frame, including the request ID.
Repeat response fences in the Tauri observer and reject stale selection results.

Rows carry `process_id`, optional `watch_id`, `pid`, `label`, `program`,
`command_line` (redacted or basename-only), `attribution`
(`harness`, `descendant`, `cgroup`, `watch`), `state` (`running`, `sleeping`,
`stopped`, `zombie`, `exited`, `unknown`), `started_at_ms`, `elapsed_ms`,
`cpu_percent`, `rss_bytes`, optional `exit` (kind, code or signal,
observed timestamp), and `sources` (source ID, kind and availability).
Coverage carries `complete`, `truncated` and fixed reason codes.
Use typed unavailable, unsupported, missing, stale and partial responses.
Owner Hub adds **Фоновые процессы** to
agent detail, with a per-process plain-text viewer. Refresh visible lists
every 5 s and the selected tail every 2 s, stop hidden polling, and back off
on errors. Empty, partial, permission-denied and unsupported have distinct
display states. Preserve existing point-in-time selection and Back behavior.

## C. Output sources and security

Use a bounded, positional read from a verified regular file, with no change to
the producer's file offset. Return a fresh suffix on refresh. No pipes, shared
PTYs, sockets, devices or engine protocol streams are read. Expose one selectable
source per stream; coalesce duplicate stdout/stderr inode bindings.

1. **Explicit watch log.** Resolve relative to the frozen workdir, or to an
   eligible absolute root: frozen workdir, granted write roots or exact run
   scratch. Require a role-readable path under the original grant and a
   worker-owned regular file with one link on a qualified local filesystem.
   Pin root and file identity at admission. Use descriptor-relative no-follow
   traversal with a bounded path depth, no magic links or mount crossings and
   no read before validating descriptor type, UID and inode. Deny reserved
   private/auth/runtime/credential areas even when broadly contained by a
   grant. Rotation or replacement invalidates the source; a new binding
   requires fresh admission. If the file is absent at registration, retry
   the watch without a log or after creating it. Path changes and I/O races
   return fixed unavailable reasons.
2. **Linux stdout/stderr files.** Only inspect fd 1/2 for a verified attributable
   live identity. Require a filesystem-backed regular target inside the same
   eligible roots. Correlate fd target device/inode with an independently
   reopened safe path, and recheck process identity and fd target before
   returning text. Never open the proc fd link to obtain bytes. This leaves
   deleted, unlinked or unstable targets unavailable. macOS v1 uses explicit
   files and qualified adapter sources.
3. **Claude background task output.** A qualified adapter may bind a file from
   a structured, established-session task event/return inside the exact
   account-local task-output directory, with a verified task-to-PID association.
   The current task-notification handling validates contextual native input.
   Its prose and path-looking strings grant no read authority. Until a pinned
   fixture provides the binding and file format, use sources 1 and 2.
4. **Codex unified-exec.** Reuse already redacted retained command output from
   the owned item/thread/origin-turn path when the adapter can prove the item
   belongs to the selected kernel identity. The PTY process handle and session
   handle are opaque, and Run currently keeps bounded live deltas and journals
   terminal results. Expose the suffix of whatever was retained with its
   truncation provenance. Do not call `write_stdin`, consume user-facing output
   or guess a match from command text. Missing identity correlation or output
   produces unavailable.

Use the existing launch-literal and structural redactor, including the
verified attempt secret context refreshed over the authenticated writer
connection, plus argv credential flags, assignments and URL credentials.
Render a safe argv projection, withholding arbitrary shell payloads and
unclassified values when screening cannot establish safety. Exclude native
handles and credential-shaped fields. Never enumerate or return environment.
Use a bounded raw suffix window with enough redaction overlap, drop an initial
partial line and an unverified trailing secret prefix, suppress malformed
credential-shaped structured fragments and strip control sequences. Reject
binary input, serve text only and truncate on UTF-8 boundaries after
redaction. Apply the same policy to labels and display paths. A missing original
launch context suppresses fresh output and command arguments, including after
an unrecoverable supervisor loss or a resume into a different context. Status
and an already screened adapter result remain available on their own evidence.
Screening covers known launch literals and recognized credential forms.
Arbitrary job text can still contain previously unknown secrets, so file-output
exposure is explicitly opt-in and limited to approved roots. Do not cache raw
data, include it in telemetry or ship it to Bridge, Pool or Hub storage.
The wake's optional screened content is delivered to the owned native session
under its existing conversation retention. Delivery diagnostics keep only
immutable bounded fixed metadata (at most 4096 UTF-8 bytes).

For a private per-user broker, the authorized owner is the socket UID. Same-UID
code with access to that socket shares this OS trust boundary. For Linux shared
service, require protected endpoint DAC **and** a configured owner peer-UID
allowlist for these methods. Workers may share the socket group. The broker
checks the kernel peer before lookup and refuses worker UIDs unless the host
has explicitly designated the account as an owner. There is no model-facing
catalog entry or HTTP endpoint. The unprivileged broker does not proxy arbitrary
path or PID reads with its own or elevated credentials. Extend the existing
authenticated account-owned launcher with a narrow observation request bound to
admitted UID, exact attempt and stored source, using its own process/file
permissions and frozen roots. Verify helper peer and response fences. The
worker route can continue observing a previously registered detached identity
after the supervisor exits. If helper, procfs or filesystem access is missing,
degrade to partial coverage or typed unavailability. Do not broaden Unix
permissions or grant ptrace capabilities. See [Linux access control](linux-access-control.md).

## Limits and failure handling

Propose a strict credential-free `[process_observation]` section. Opt in to
`watch_enabled`, `owner_view_enabled` and `file_output_enabled` independently.
Supply owner peer UIDs for shared mode. Freeze watch capability in new
admissions and enforce current access policy at read time. Live configuration
reload uses the existing last-valid SHA-256 mechanism. Lowering a quota
blocks new work while existing receipts resolve. Revoking file access
suppresses reads immediately, including wake tails. Disabling new watches
does not discard accepted observations.

- Default 8 active watches and 32 distinct registrations per execution, 256
  outstanding broker-wide. Retain a capped 24-hour observation/rebind window
  after execution closure. Live executions have no watch-age timeout.
  Retain retry keys for the execution and rebind window. A cap, expiry or
  durable-store failure is visible. None implies an exit or triggers a signal.
- Start with 2 s watch polling when pidfds are unavailable, max 64 due watches
  per batch. For live list enumeration, no more than one shared scan per 5 s,
  max 4096 candidate PIDs per scan. Use a fair continuation on truncation.
  Bound observation concurrency (default 4 per broker) and each helper/I/O
  request (default 500 ms). Keep the slot charged while an underlying
  blocking read is still in flight. Tune after multi-run measurements.
- Bound the raw read to 64 KiB per source including redaction overlap and the
  emitted tail to 16 KiB plus schema/frame overhead. Cache only safe text
  briefly in memory and rate-limit owner reads by peer. Oversized files,
  missing sources, unqualified mounts, unavailable screening, lost process
  evidence and changed clocks are explicit coverage reasons. WAL pressure
  retries using the original receipt identity. Observation failure gives no
  authority over a process or over its worker's result.

## Implementation handoffs and acceptance

| Step | Scope | Acceptance |
| --- | --- | --- |
| 1. Run core, worker tool and wake | Domain and private MCP catalog, capability and role fences, process watch observation and account helper, store migration, idle-health integration and adapter delivery | Provider-free detached pipeline fixture with registration before ancestry is lost, event-before-idle, restart before/after enqueue and claim, exact replay and conflict, PID reuse/boot change/hidden PID, cross-run same-UID and cross-UID refusal, finish/cancel/rebind races, historical migration, bounded model-input notice. Live worker MCP smoke and exact-version Codex run reproduce one wake across broker restart. Claude and OpenCode each pass their own native wake gate before advertisement. |
| 2. Run owner API and tail | Process attribution and metrics, bounded cache, owner socket and discovery, reusable tail reader and source adapters | Live private and shared socket smoke, owner success and worker-group denial, verify protected cross-account read or explicit partial, stale fences, ambiguous attribution, pipes untouched, symlink/magic-link/hardlink/path swap and file rotation fixtures, split-secret/binary/Unicode/oversize tails, CPU/RSS evidence and load bounds on Linux and macOS. Claude/Codex native output tests require a verified source-to-process binding. |
| 3. Hub tab and viewer | Closed native resources, validated React and terminal view models, per-agent tab and output viewer | Legacy capability, coverage and denied states, row identity across PID reuse, stale response cancellation on tab/agent change, output text escaping, polling and frame/cancellation budgets. Exercise the tab against the live Run socket. |
| 4. Worker rules | Canonical rules, generated role text and operator guidance | Teach workers to keep the launch parent available until the final PID is registered, use the same request key on retry, end the turn with the watch ID pending, and use explicit finish only for the final outcome. Explain unavailable capability and explicit resume rebind. Check materialized catalogs and frozen snapshot compatibility. |

Agree on watch and process/source identity types before parallel implementation.
Step 1 owns the shared file admission and wake-tail primitive. Step 2 reuses it
and adds owner source adapters. Hub can develop against versioned fixtures
before live API qualification. Each implementation change gets regression
tests plus the project's documented gate. A release requires observed native
Linux x86-64 and macOS Apple-silicon checks. Installed-runtime evidence and
publication are separate from source tests.

## Open questions

1. **Should an explicit resume re-arm watches automatically?** Keep explicit
   rebind by watch ID. It expresses successor intent, preserves changed grants
   and avoids late unsolicited turns.
2. **Should shared deployments enable output by default?** Require explicit
   opt-in by the operator and use frozen eligible roots plus the owner UID
   allowlist. Enable status and wakes independently.
3. **Should Run provide a detach launcher?** Start with watch-before-detach and
   qualified fixtures. Add a Run-owned launch-and-register primitive only if
   real engines cannot reliably register the final PID while ancestry is valid.
4. **Should marker-only or native-only jobs appear in the process list?** Keep
   v1 tied to kernel identity. Consider a separate job contract once adapters
   can prove ownership and completion independently of PIDs.

On Linux, supply the PID namespace inode from `stat -Lc %i /proc/self/ns/pid` in the launching command. Run checks it before looking up the numeric PID. A private Codex command namespace ends when its init exits. Keep the job in the foreground and retain the unified-exec session ID.
