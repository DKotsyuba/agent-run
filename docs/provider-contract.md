# Provider contract

Standalone public semantics for provider orchestration, including the
historical schema-v17 storage introduction. The canonical type definitions live in
`crates/agent-run-domain/src/catalog.rs`; quota and session consumers import
them from `agent_run_domain::catalog` rather than redefining business types.

## C1 Catalog

* Harnesses are exactly `codex` and `claude-code` (`HarnessId`).
* A provider (`ProviderDefinition`) binds one harness, one native or custom
  connection, one auth family, an explicit model list, and account bindings.
  Provider ids are arbitrary within the identifier grammar. Custom endpoints
  require HTTPS; an explicit custom-connection flag allows HTTP only for
  loopback fixtures. URL userinfo,
  fragments, unsupported schemes, and harness/auth-family mismatches fail
  validation.
* Provider models are explicit: model id, optional native model, fixed textual
  settings, allowed parameter values, plain-text recommendations, and typed
  preserved restrictions. There is no model intelligence, classification, or
  scoring in the catalog.
* Retained collector settings use `exec` or `none`; an exec source names an
  absolute command and literal arguments through `CollectorBinding`. These
  settings remain compatibility and migration inputs; Run does not execute
  their commands. Schema-2 selection reads Agent Quota. Older source spellings deserialize only
  for frozen historical runs; fresh configurations must migrate.
* A registered account (`AccountRecord`) has an immutable global opaque
  `AccountId`, an auth family, a secret *reference*, and a status. A provider
  binding (`ProviderBinding`) carries a validated `AccountLabel`, an optional
  model subset that must be contained in the provider's models, and a positive
  finite multiplier defaulting to 1. A binding is valid only when its account
  is registered and the account auth family equals the provider auth family.
* The same global account id may be bound under several providers or labels.
  Those aliases denote one physical account: one quota pool and one set of
  reservations, never summed. Separate account ids cannot register the same
  canonical auth-family/secret-reference storage identity.
* Wire deserialization runs the same whole-catalog checks as construction,
  including duplicate ids, model subsets, registration, and auth families.
* No secret bytes exist in any catalog type. Credentials are named by
  `SecretRef`; registration checks its typed native/named/environment/file/
  Keychain location. The Rust-only [account registry](account-registry.md)
  resolves custom request headers at use time.

Fixtures: `tests/contracts.rs` builds a minimal two-alias catalog
(`codex-plus`, `codex-pro` over one `gpt-5.1` model and one global account).

## C2 Authority versus attempt lease

* `ResolvedLaunchAuthority` is the immutable authority frozen at admission:
  provider, harness, native/custom connection, explicit model and effort, profile,
  workdir, canonical resolved role payload, required tool-assets digest, and
  frozen eligible account scope. The payload carries the operative prompt,
  write/network/read grants, skill and MCP permissions, and required
  constraints. Its initial auth reference records admission context, while
  each attempt's validated credential lease supplies the active account.
  Required constraints are obligations, not grants.
  Admission must produce it from the resolved role plan and sealed assets.
  Every launch/retry must reconstruct it with
  `role_plan::role_from_authority` with a digest computed from the sealed
  asset bytes. This validates the role payload, authority revision, and asset
  proof. Consumers use those frozen role/tool semantics and bind the current
  attempt lease for account auth without changing the frozen grants.
  Domain validation checks the canonical role revision without depending on
  config or core. Raw harness-native settings cannot override these fields.
* `AttemptCredentials` is the mutable per-attempt lease: exactly one selected
  enabled global account plus a coupled `SecretHandle` minted from that
  account's catalog record and provider/model binding. Lease fields are
  private; callers cannot pair account A with account B's reference. The
  handle implements no serde trait. References name nonsecret storage
  locations; credential bytes never enter the catalog or lease.

## C3 Quota admission contracts

Schema-2 admission and reads use one newly fetched Agent Quota snapshot per
decision or projection. Quota owns observations, exhaustion classes and scores;
Run applies local bindings, status, cooldowns, weights and reservations. An
unavailable or invalid response leaves quota unknown. The Quota snapshot is
read before the local SQLite transaction; no cross-service atomicity is implied.
Low-level historical storage and native-latch operations remain, but the
supervisor no longer writes native failures to the latch. Local history is not
the source for new schema-2 selection or public quota reads. Previously installed
collection jobs require a separate migration.

* The retained historical `NormalizedQuotaSnapshot` carries collector facts per host-bound account
  and explicit model: each physical key owns its source-labelled,
  provider-reported windows with remaining percent, optional reset,
  observation time, and validity. Unknown values remain absent. Validation
  bounds membership and rejects foreign keys, duplicate windows, invalid
  percentages, and nonfinite times. Membership is per physical window
  `(key, source, window)`: models sharing a pool may each carry only the
  windows that govern them, and one physical window repeated under several
  models must carry identical facts. The store persists each physical
  window's own members, so after a collector source switch a carried latch
  retains its own model membership. Latch lookup, membership, carry and sample
  retention all use that full
  identity (retention always keeps each latched window's own newest row),
  and a latch is released only by its reset passing or by fresh positive
  (or fresher zero) evidence for the same pool and window, from any source,
  that covers every model it governs. This settlement also applies when the
  old latch has a known future reset: complete fresh evidence from a new source
  can settle it before that reset, while evidence for a different model set or
  a stale positive cannot. A fresher zero replaces the old fact without
  inventing usable capacity.
  This describes the retained legacy storage path, not the new schema-2 Run
  selection or public quota reads. Scoring stays outside this DTO and the store.
* `QuotaCandidateSet` is immutable and read-only: provider, explicit model,
  auto or pinned intent, deterministically ordered rank groups, and the
  committed capacity revision the ordering was computed against. Each
  candidate carries the exact account-bound physical key set that admission
  must reserve with the attempt. Rank is a producer-assigned ordinal: lower
  groups win, and only equal ranks use active-count then stable global account
  id as admission tie-breaks. Quota supplies each quota class and score; Run
  applies its local weights and ordering when building the candidate set.
  Unknown capacity follows known usable capacity. Native Codex accounts with
  exhausted plan windows and reported paid or unlimited credits rank last.
  Missing or malformed credit metadata leaves the exhaustion verdict in effect.
* Transactional admission re-validates Run's local capacity revision in
  `BEGIN IMMEDIATE`, filters by current account status and reservations, and
  persists the chosen account plus the attempt. That revision covers local
  registry, cooldown and reservation changes; retained legacy writes may also
  advance it. It is not Agent Quota's revision and does not make an external
  snapshot current at commit. Run checks the returned state-validity boundary
  before admission and retries a stale local decision; a Quota update after
  the read can still be observed only by a later request.
* Typed verdicts (`QuotaAdmissionError`) with stable machine names:
  `selection_stale` (revision moved; the quota consumer recomputes
  outside the transaction, at most three retries), `selection_busy` (retry budget spent,
  no admission attempted), `no_eligible_account` (no candidate currently
  registered, enabled, and in scope), and `quota_exhausted` (its own
  public machine code, never `CapacityExhausted`; repeats an
  authoritative structured provider exhaustion fact only). None may
  masquerade as another.
* `owner_excluded` is the owner's "do not use" rule from Agent Quota: every
  admission path (start, batch, resume, Pool, automatic failover) reads it from
  Quota's pace snapshot, removes the excluded bindings before ranking so paid
  credits cannot revive them, and refuses with `owner_excluded` when nothing
  else remains. It is not exhaustion and waiting does not help; the owner
  removing the rule or its expiry admits again without a restart. Missing,
  expired or unreadable rule evidence excludes nothing (the same fail-open
  handling as unknown quota). Running agents are never cancelled by it.
* Pinned requests select exactly the requested account and disable failover;
  auto requests select among the ordered candidates. The intent persists with
  the request for replay: the original auto/pinned intent is stored separately
  from the resolved account.

### Initial provider start handoff

`ProviderStartRequest` is the strict new input: configured provider id,
explicit model, canonical profile, task and workdir, optional provider-local
account label, and the established start options. It rejects a `runtime` field
or caller-supplied quota candidates. `Service::start_provider_trusted` accepts
this request plus a **trusted Rust** `QuotaCandidateSet`, admits one logical
agent and first attempt atomically, then launches the normal supervisor only
for a newly created admission. `Service::admit_provider_trusted` exposes the
same admission without spawning for offline supervisor fixtures. Neither is a
public CLI/MCP/JSON-RPC quota-candidate endpoint.

### Public start (schema 2)

The public `start` tool (CLI `agent-run start`, broker socket, MCP) takes a
`ProviderStartRequest`: required `provider`, `model`, `profile`, `task`,
`workdir`, plus optional `account` (a provider-local label pin), `effort`,
`write`, `read_roots`, `request_id`, `orchestrator` and
`required_constraints`. When the offering configures
`allowed_params.effort`, a chosen `effort` outside that list is a
`ValidationError`. `params.effort` supplies the effective value when the caller
omits it; the original omission stays in replay identity while the resolved
value is frozen for execution and current-policy checks. New configuration
rejects other model parameter keys because no launch adapter can apply them;
older frozen snapshots remain readable for already-admitted runs. The request is
served by `Service::start_provider` inside the
resident broker: the CLI never admits in its own one-shot process. A legacy
`runtime` field (CLI `--runtime`) is an unknown argument and a
`ValidationError`; there is no runtime alias. A repeated `request_id` returns
the original admission (`created=false`). `[harnesses.codex].fast_mode = true`
forces the effective Fast option for all Codex starts and batch jobs. Resume reads
the current override; each admitted execution and its retries retain that value.
Raw requests, replay digests and parent native configuration remain unchanged.
`fast` is carried to the codex
harness as its fast service tier and `output_schema` to the claude-code
harness as the answer-schema instruction, through the same launch
mechanisms as before; setting either on the other harness is a
`ValidationError` before any row is written. On a schema-1 home `start` fails until the config is migrated.

Resume on a schema-2 home is never a remap or prompt replay. A schema-1 run
returns `Unsupported` (`legacy_continuation_unavailable`) with its history
intact. A terminal provider run resumes explicitly through the existing
`resume` tool/CLI/socket with the same public `agent_id`
(`Service::resume_public` and `Service::admit_provider_resume`). It continues
the latest terminal execution. Storage still records a physical child:

- The child keeps the parent's provider, harness, explicit model, workdir,
  role grants, sealed assets, frozen configuration, runtime home and native
  session id. Only the task text, orchestrator and the per-attempt
  account lease change. An omitted orchestrator inherits the previous binding.
- A repeated `request_id` returns the original child and account before any
  configuration or quota read; one parent admits at most one child, and a
  different request id for the same parent is refused.
- The current configuration may only narrow the frozen authority: the
  provider, harness, connection and model must still be offered, and the
  eligible accounts are the frozen scope intersected with the current
  bindings. A changed connection or model refuses.
- A pinned run never switches. An automatic resume initially keeps its previous
  account while that account remains eligible; rank alone never moves it.
  Ordinary Claude providers keep the parent's account. An explicitly ordered
  Claude provider retains the frozen alternative accounts for a later guarded
  switch, while resuming the parent's verified transcript.
- The current configuration must still permit the frozen execution: the
  offering's native model alias is unchanged, its current hard restrictions
  are already in the frozen role, the current canonical role still grants
  everything the frozen role used and requires nothing new, and the current
  harness policy and caps admit it. Otherwise resume refuses; the current
  authority never replaces the frozen one. Advice and weights are ignored.
- At each provider attempt's cleanup boundary the supervisor seals the
  native history of its session in the storage root that attempt actually
  used (`CODEX_HOME`, or the Claude config directory): one regular file
  read through an anchored no-follow descriptor under a 64 MiB bound,
  complete line-delimited JSON naming the session, tool calls in a
  chronological lifecycle (unique nonempty ids, each result answering an
  earlier pending call, none left pending), recorded with root, relative
  path, length, SHA-256 and record count in the attempt's adapter state
  (or a recorded reason when no seal was possible; the task outcome is
  unchanged). Resume admission and the supervisor handoff verify that seal
  against the file's exact bytes; a missing seal or any change refuses with
  `Unsupported` (`continuation_unavailable`) unless the operator explicitly
  requests the crash recovery described below.
- For a `lost` Claude Code or Codex run whose last attempt has no native
  history seal, set `recover_after_crash: true` on `resume` or pass
  `--recover-after-crash` on the CLI. Run refuses when it observes a live
  recorded supervisor, engine group or descendant. A detached process absent
  from the last ownership checkpoint may escape detection. Check background
  work before authorizing recovery.
- The supervisor copies the history from its recorded storage to a new native
  session on the same provider and account. The copy omits an unparseable final
  line and retains unanswered tool calls. The source file stays intact. Run
  records the copy and prefixes the task with a notice about the interrupted
  command. Automatic account switching still requires a cleanup-bound seal.
- An ordinary resume requires a terminal, cleanup-proven parent with its own
  recorded native session. If recovery is interrupted or its copy fails
  before spawning, retry with a fresh request ID to reuse the recovery
  session ID.

Automatic in-flight quota failover is not part of resume.

### Mechanical account choice

`Service::admit_provider` (and `Service::start_provider`, which then hands a
newly created attempt to the provider-aware supervisor) is the ordinary
consumer. The orchestrator still names provider, model, effort and profile
explicitly; only the account is chosen here, mechanically:

1. **Replay first.** A repeated `request_id` with the identical request
   returns the original admission (`created=false`) before config, account
   registry or quota is read, so later config, provider, account or quota
   changes cannot alter it; a different request under that id is
   `RequestConflict`. Replay never reserves again or spawns a supervisor.
2. The current valid v2 config (exact-byte revision; an invalid edit keeps
   the last valid one) and the registry resolve the launch authority once;
   that revision is frozen into the admitted row and used for execution.
3. `provider_candidates` ranks accounts from persisted evidence outside
   every write transaction: known usable before unknown, exhausted,
   disabled and model-ineligible accounts excluded whatever their
   multiplier; a request account label is a pin with no failover. No token
   budget is derived and no reset credit is consumed.
4. `Store::admit_provider` revalidates under `BEGIN IMMEDIATE` (revision,
   current registry status, caps) and breaks ties only among equal ranks by
   active load (shared by every alias of a global account), then id.
5. On `selection_stale` the consumer recomputes from persisted facts and
   resubmits: **one initial selection plus at most three recalculations**
   (`PROVIDER_STALE_RETRIES = 3`, four submissions in total). A fourth stale
   submission returns `selection_busy` with no agent, attempt or
   reservation. There is no sleep or polling, and every other error returns
   unchanged — never relabelled as exhaustion.

`agents.identity_json.provider_identity_version=2` and its request hash prove
new provider identity independently of the historical `runtime` read-model
projection. The row freezes the original request, exact config byte digest,
validated credential-free config, its normalized snapshot digest, resolved
role grants, model and eligible account scope. Later TOML edits do not change
that admitted launch.
The supervisor seals the generated asset digest before spawn and reads the
selected account only from its owned attempt. It plans credentials through the
provider adapter for that account, binds events/messages to the real attempt,
and releases physical keys only after verified cleanup or a certified
never-spawned result. Replays return the first admission before consulting
changed configuration or quota state. Automatic Codex runs may later switch
accounts under the quota-failover rules below; historical version-one rows
retain their existing read path.
Claude Messages launches request partial stream events so live assistant text
can be journaled while the engine is running. Both Claude-family and Codex
producers withhold a bounded possible launch-secret suffix between text
fragments, redact it before persistence, and flush it at the message boundary.
Complete tool output, native event diagnostics, failure text, and answer proofs
are sanitized before storage; unhandled native event text is omitted. Fragment
redaction preserves nonsecret whitespace, Codex flushes pending text when a
turn ends without an item completion, and failure text is redacted before its
published length limit is applied.

### Synchronous static launch admission

Before creating a durable agent/attempt or reserving account capacity, provider
admission resolves the frozen canonical role and checks the executable, shared
role policy, credential-reference connection shape and Codex grant compiler
used by real launch. Single starts, batch jobs and managed Pool enrollments
share prepare_provider; historical start uses
the same native grant compiler. Replays still return their original admission
before consulting mutable state. Unsupported writable Codex external read roots
are typed errors in the start call, with no partial admission.

This preflight does not start a harness/model or read credential values. It
checks known static contracts, not a promise of successful future execution:
file changes, credential expiry, native model availability, MCP readiness and
resource races remain runtime checks. The real provider materializer/planner
rechecks the shared executable and credential-reference checks. Auto admission
validates enabled model-bound candidates; pinned admission validates the selected
account, without reading its credentials. Historical snapshots, account scope
and permanent agent IDs remain unchanged.

### Safe execution failure provenance

Both supervisor routes retain execution_failure_v1 before converting an
execution error to its terminal outcome. Fixed stage/class labels and nullable
I/O kind, errno, SQLite code/extended code or JSON category distinguish storage,
protocol and transport failures without persisting original error messages,
SQL, paths, prompts, responses, arguments or credentials. A bounded log is
attempted before best-effort event persistence; an unavailable database cannot
replace the original failed outcome with success or a secondary diagnostic
error. SQLite and JSON errors have explicit runtime_storage_failed and
runtime_protocol_failed categories; actual cleanup ownership is unchanged.

### Claude-family task completion

Claude's persistent input stream can produce several native results, including
one result for a coalesced input batch. The shared runner assigns a fresh UUID
to each initial task, steering input and injected native-owner note, and requests
`--replay-user-messages`. A result's `user_message_uuid` must match a known
input and, when acknowledgements are present, the last input in that replay
batch. A batch completes the current task only if it includes the latest
initial/steering input. Note-only successful results do not finish the task.
These UUIDs are native framing, not public agent identifiers, and are omitted
from diagnostic metadata.

Every observed result is validated, including later or context-only frames.
Native errors remain failures; successful frames cannot erase a failure.
Unknown or duplicate correlations and multiple uncorrelated legacy results
produce `ambiguous_result`. A single legacy result remains compatible only
when no additional task or context inputs were written; even one uncorrelated
result after multiple inputs is ambiguous.
A genuine empty task result stays `empty_result` even when assistant progress
or a later note-only answer is nonblank. A possibly partial control write
cannot certify success. EOF, exit zero, durable answer and verified process
cleanup remain required; transcript text is never an answer fallback.

`native_result_frame_v1` records the frame index, fixed subtype/category,
nullable error/counter values, JSON types and byte counts, selection/correlation
labels. `native_result_exit_v1` records observed frame count, selected index
and actual exit code (unknown stays null). These diagnostics contain no
prompts, answers, session/input IDs, arguments, environment values or secrets.

Queued/coalesced input correlation is verified against Claude CLI 2.1.287.
This contract and its finite fixtures do not establish the exact native frame
sequence of earlier production `empty_result` incidents; their original
terminal frames were not captured.

## C4 Historical schema-v17 introduction: attempts and ownership

* One logical agent id keeps its existing attempts/events/messages tables.
  Schema v17 adds:
  * `agents.selection_intent` (`auto`/`pinned`) and
    `agents.requested_account_id` — the original request intent, kept separate
    from any resolved account.
  * `attempts.selected_account_id`, `phase`, `process_identity`,
    `process_birth_time`, `cleanup_proof_json`, `session_facts_json` —
    per-attempt account selection, phase (e.g. `account_switch`), verified
    process identity, and cleanup/session proof facts.
  * `provider_accounts` — the account registry (global id, auth family,
    secret reference, status).
  * `capacity_samples.account_id` and `quota_key` — nullable together.
    Historical samples retain both NULL and their original `runtime`/
    `target` meanings. New provider samples reference a registered global
    account and a physical key beginning with `<account_id>::` plus a
    nonempty lane. Consumers read these explicit fields and never infer an
    account from legacy target/runtime text.
  * `quota_exhaustion` — durable physical-window facts independent of sample
    retention. The primary key is `(account_id, quota_key, source, window_id)`;
    rows also carry `observed_at`, optional `reset_at`, and optional
    `collector_revision`. The account is registered, the key belongs to it,
    and source/window ids are nonblank. `source` is a stable collector identity;
    code revision is non-key metadata and cannot fork a latch. Deleting old
    capacity samples cannot delete exhaustion rows.
  * `quota_capacity_revision` — one committed monotonic revision for the
    whole scored snapshot.
  * `attempt_quota_keys` — the exact physical key set consumed by each
    selected model/attempt. The insert guard ties keys to the selected
    `AccountId`; active reservation counts join this set to owned attempts.
    Alias labels share the same keys, while distinct lanes remain distinct.
    A legacy NULL account may be bound once; a non-NULL selection and
    persisted quota keys cannot be changed to another identity.
* The quota writer owns atomic exhaustion set/clear decisions and global
  revision advancement. A positive clear requires fresh evidence no older
  than the latched observation; this schema does not score or clear facts.
* `attempts.ownership_active` (default 0) marks the attempt that owns the
  agent's execution slot. Ownership spans the entire orchestrated lifecycle —
  claim (prepared/starting), running, account switch, and cleanup-pending —
  and must be released (set to 0) by the session consumer only after verified
  process teardown and cleanup proof. The schema does not yet enforce that
  proof. The partial unique index `idx_attempts_one_active`
  (`ON attempts(agent_id) WHERE ownership_active = 1`) enforces at most one
  owned attempt per agent across all those states. Legacy rows and current
  release inserts default to 0 and are therefore unaffected.
* Historical messages with a NULL attempt id remain readable, and current
  inserts of `running` attempt 1 remain valid, until consumers transition.
* During the original unpublished schema-v17 preparation, the committed
  `current-v17.sqlite` fixture was rebuilt from `historical-v16.sqlite` plus
  final migration 017. Intermediate local dev17 homes from earlier schema
  drafts were disposable;
  no live repair or migration 018 was implied by that fixture rebuild. This
  section records the original migration stage, not the current schema version.

## C5 Historical decoding

* Stored `request_json` blobs and sealed artifacts are never rewritten. The
  decoder (`decode_legacy_request`) retains the raw runtime spelling,
  including arbitrary names such as `glm` and `main`. Recorded adapter
  evidence or a verified migration-map entry supplies provider and harness.
  Fixed Codex/Claude spellings reject conflicting adapter evidence; neither
  spelling invents a provider identity. Without evidence, history remains
  readable with unresolved provider/harness and resume must refuse.
* Resume of an old run
  whose authority fields did not stay unchanged must block explicitly; unsafe
  permissive resumes are out of the question. Migration `017` is additive
  only: it adds nullable columns and new tables, requires no credential
  inspection, and leaves every historical row byte-identical.

## Boundary tests

Executable boundary coverage lives beside the contracts:

* alias identity, auth-family rejection, pinned vs auto, typed verdicts,
  authority/lease separation, legacy decoding:
  `crates/agent-run-domain/tests/contracts.rs`
* migration equivalence for every historical version, legacy reads, ownership
  exclusivity across states, cross-account key rejection, physical reservation
  counts, and global revision facts:
  `crates/agent-run-store/tests/state_migrations.rs`

## C6 Public catalog reads

`delegation_guide` is the advertised routing read in the shared
`assets/tools.json` registry and CLI/socket/MCP dispatcher. It uses one
validated config revision from the service's exact-byte last-valid cache,
canonical role files and one local committed read. For native Codex, it can read
one bounded Quota snapshot and annotate models with an eligible paid-credit
fallback. When a model's recommendations carry published tier rows, it also reads one
`pace_snapshot` (schema 1, pace policy 1) and renders per-tier "use now" rows through
the same local candidate order as a start; an older Quota, unsupported version or
outage prints one notice and no "use now" claim. Agent Quota presents quota windows
and general capacity standing. The former
`limits`, `models` and `capacity_order` reads were removed in 0.32.0.

* The guide renders compact account-free routing text, optionally filtered by
  exact provider/model/profile names on CLI, socket and MCP. Providers and
  models appear in configured order with explicit offerings (`params`,
  `allowed_params`, `restrictions`, `recommendations`), provider
  recommendations, harness, and for each offering the roles admission would
  accept: the role loads as a canonical provider role, its plan resolves, and
  the effective policy with the model's restrictions admits on that harness —
  the same checks a start applies. A profile filter keeps only offerings that
  role can use. Unknown names are typed validation errors and omitted filters
  retain defaults; schema 1 returns `Unsupported`.
* Admission still ranks eligible accounts from one fresh Quota snapshot with
  Run's configured account and provider multipliers
  (`capacity::provider_ranking`). An exhausted account without eligible paid
  credits can produce `QuotaExhausted`. The guide omits account identity and
  credentials. The orchestrator chooses provider, model, effort and profile.

### Next attempt on one logical agent (store primitive)

`Store::allocate_next_attempt` replaces a logical agent's cleaned-up attempt
with the next one in one immediate transaction; explicit public resume creates
a separate run under the same stable public agent. It requires a nonterminal
automatic provider run with no pending cancel, exactly one owned attempt carrying verified
cleanup proof and a recorded native history seal, and trusted candidates at
the current capacity revision. The chosen account must be in the frozen
scope, enabled, and not tried by an earlier attempt of the same agent
(aliases resolve to the same account). The agent keeps its own cap slot; the
previous attempt's ownership and physical-key reservations are released and
the new attempt is written exactly once. It requires a recorded authoritative
quota failure, or a billing failure on an ordered custom Claude binding. Quota
closes as `exhausted`; billing closes as `failed` without asserting a balance.

### Automatic account switch within one logical run

When a provider attempt ends with an authoritative quota exhaustion, or an
ordered custom Claude attempt reports a native `billing_error`, the supervisor
records the failure and history seal and may continue on another account:

- Codex uses its run-owned `CODEX_HOME`. Opt-in ordered Claude providers may
  switch from a custom API binding to a named native login: Claude receives the
  original verified transcript's absolute path, while authentication stays in
  the selected account's private configuration directory. Other Claude
  cross-account switches remain refused.
- Automatic runs only (`pinned_account` otherwise), never after a cancel,
  and only while the current configuration still permits the frozen
  execution, including the same harness and connection (endpoint, protocol,
  header style) under the provider id (`current_policy_refused`). The next account comes from trusted
  ranker candidates (frozen scope ∩ current bindings, never an account tried
  by this run) through the atomic allocation, with bounded stale-revision
  recomputes (`no_eligible_account`, `selection_busy`); an unsealable history
  (for example a pending tool call) refuses with `continuation_unavailable`.
- The switch also requires proof that this logical request's admitted task
  reached native history (`task_proven` in the seal evidence). Codex records
  its `turn/start` id and exact wire-input hash; Claude records the UUID and
  hash of its one admitted text block before sending it. The sealed history
  must contain that exact native user input. A later automatic attempt
  carries the earlier attempt's proof (`task_proof`: the original turn id
  and digest) only after re-finding that same original turn in its own
  newly sealed rollout; its own continuation-control turn never counts, so
  a history rewritten or truncated during a later attempt stops the next
  switch. An explicit-resume parent's turns never count and text is never
  matched.
  An early rejection before the input was recorded (meta-only history)
  refuses with `continuation_unavailable: the admitted task never reached
  native history`; nothing is replayed.
- The next attempt re-verifies the previous seal at handoff; ordered Claude
  repeats that verification immediately before spawn. It resumes the same
  native session and sends one fixed control turn. The
  original task is neither resent nor journaled again; the run keeps its start
  time and one logical slot, and yields one final answer and delivery. Claude
  re-seals the original transcript after the new account appends to it.
- A blocked switch ends with `quota_exhausted` or `billing_unavailable` and
  `failover_blocked: <reason>`. A billing error is not a measured zero balance.
  A history with an unresolved tool call is refused; completed external effects
  cannot be made idempotent by the transcript alone.
- A confirmed billing failure on an ordered custom Claude binding, or an
  authoritative quota rejection on an ordered binding, also cools down that
  provider/account binding for one hour. Other providers and accounts are not
  affected. The persisted cooldown is rechecked at admission and expires after
  a restart as well. A pinned binding is refused with `binding_cooldown` rather
  than silently redirected; automatic selection uses another eligible binding.
- Native quota failures remain attempt-bound events; the supervisor neither
  writes a global quota latch nor sends the failure to Agent Quota. Ordered
  Claude bindings continue to use the separate one-hour cooldown above.

### Unlimited executions, handoff serialization and recovery

- A provider run has no execution lifetime, deadline or margin. Its preparation
  and quota-driven account switches share one durable identity without a time
  budget. Repeated native continuations remain available after each terminal
  execution, subject to the unchanged native-history, authority and cleanup
  checks. Explicit cancellation prevents subsequent spawn. Schema 28 preserves
  retired policy in historical events while removing all live clock columns;
  original request, identity and transcript bytes remain unchanged.
- The spawn claim refuses in the same statement while a cancel is pending or
  claimed. A switched attempt re-checks at that boundary that its account is
  still enabled, still bound to the provider for the model, and the current
  configuration still permits the frozen execution
  (`account_revoked_at_handoff`, `account_unbound_at_handoff`,
  `current_policy_refused`) and otherwise never spawns (never-spawned
  evidence).
- Periodic reconciliation releases provider attempts still owned by a
  terminal run only on proof: a recorded confirmed cleanup, never-spawned
  evidence for a prepared attempt without a child, or a re-adopted recorded
  leader (same token and birth) whose verified group it terminates with
  confirmed evidence. A dead, reused, unknown or denied leader is never
  signalled; unprovable cleanup stays owned with one typed
  `attempt_cleanup_unresolved` event. Closed attempts keep their state.

### Attempt-bound journaling and native failure signals

A provider supervisor binds its store handle to its attempt, so every event,
transcript message and runtime-session record it writes — including final,
cleanup, history and failure records after ownership ends — carries that
attempt id. Unbound handles keep the historical rule for logical records.

Failed attempts carry a closed `NativeFailure` disposition classified only
from authoritative protocol fields, never text: Codex `TurnError.
codexErrorInfo` (`usageLimitExceeded` is quota exhaustion; throttling,
generic 429, auth, context window and network stay separate), and Claude
Code's top-level `rate_limit_event` rejecting a recognized usage window. The
supervisor journals it as a `native_failure` event with the attempt, account,
provider and model from its own context.
