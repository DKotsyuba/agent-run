# agent-run architecture

agent-run is one Rust workspace with the `agent-run` executable (the former
`agent-run-tui` observer was removed in 0.32.0; releases seal only a fixed
compatibility shim under that name). It owns
durable admission, detached supervision, runtime materialization, evidence, and
completion delivery for providers using Codex and Claude Code. Historical GLM
adapter records remain readable. For the local wire contract, see
[api.md](api.md).

## Component map

```text
CLI ───────────────┐
MCP stdio proxy ───┼─> shared dispatcher ─> service ─> store / adapters
Unix socket API ───┘                              └─> detached supervisor
```

| Crate | Responsibility |
|---|---|
| `agent-run` | CLI, MCP proxy, Unix-socket daemon, launchd helper |
| `agent-run-domain` | public requests, responses, tools, errors, states |
| `agent-run-config` | strict config, profiles, role plans, snapshots |
| `agent-run-store` | SQLite schema, migrations, events, projections |
| `sqlite-access` | Reusable bounded tokio-rusqlite queue, read-only handles, leases and SQL scopes |
| `agent-run-adapters` | Codex, Claude, and GLM preparation and protocols |
| `agent-run-core` | service, supervisor, lifecycle, delivery, capacity, doctor |
| `agent-run-platform` | native launch, process identity, safe files, snapshots |

The dispatcher is the only public tool table. CLI, MCP, and socket JSON-RPC
route through it, and parity tests prevent transport-specific tool surfaces.
MCP is a thin proxy to the resident broker, so the broker remains the only
launch host.

## Configuration and generated homes

`<home>/config.toml` is strict and credential-free. The service caches the last
valid revision, compares the file SHA-256 every 60 seconds, and checks again at
request boundaries. A malformed changed file is rejected without replacing the
cached configuration.

Schema 2 separates `[harnesses.<id>]` launch settings from `[providers.<id>]`
models, connections and account bindings; `runtimes.*` belongs to schema 1.

Each fresh start gets a generated lineage home. The adapter materializes only the
declared runtime settings, account bridge, skills, MCP servers, hooks, plugins,
and role policy. Managed assets are indexed and hashed; the durable launch
identity retains the frozen configuration and authority. A continuation reuses
the lineage only after the stored snapshot
verifies; it does not silently rebuild from changed live assets. See
[artifact-snapshots.md](artifact-snapshots.md) and
[runtime-contract.md](runtime-contract.md).

## Admission and supervision

`start` preflights the adapter and native launch grants before committing a
`starting` row. Unsupported combinations fail synchronously with a typed
error. Execution repeats launch checks against the frozen inputs and mutable
state. An admitted job can still fail if a binary, account or service becomes
unavailable. The broker starts the hidden `_supervisor` command as a detached
session leader, then requires three bounded bootstrap steps:

1. the child reports its exact PID;
2. ownership and native birth identity are committed;
3. the child reports READY.

Only then does `start` return ownership to the caller. The supervisor opens a
read-only store and an authenticated typed writer connection. It materializes
the runtime, starts the engine, submits observed stream/ownership evidence to
the resident writer, seals an answer, records terminal evidence, and performs cleanup.

Both provider and legacy supervisors checkpoint root and descendant identities.
Legacy success requires confirmed descendant cleanup, rather than an empty group
alone. Recovery uses an attempt-matching snapshot even if a crash occurred before
the agent group field was updated, and persists newly captured members before
recording an unresolved cleanup. PID/token/birth fences still guard every signal.

Ownership persistence gates native progress. Online mutations share one bounded
resident queue and one SQLite writer connection. A foreign WAL writer receives
a bounded 250 ms acquire wait; authenticated producer lanes may resubmit the
same operation identity and original deadline after a known pre-mutation refusal.
An operation and its durable receipt commit atomically. An uncertain commit is
resolved from its original receipt, never by repeating a model, tool or native
action. Process observation remains responsive while waiting for SQL. Empty
command polls and held native wakes remain
read-only. Before final database writes, each supervisor retains private
per-attempt cleanup/identity evidence and any sealed candidate separately from
SQLite. This receipt cannot prove terminal success or authorize signalling;
recovery must verify current database and native ownership. See
[sqlite-contention.md](sqlite-contention.md).

Provider and legacy executions have no wall-clock limit. Preparation and account
switches do not consume an overall time budget. With explicit completion, a native turn end leaves the run idle. A worker
finish, failure or explicit cancellation can end execution. See
[worker completion](worker-completion.md) for the legacy completion path.
Success requires a verified answer plus completion and cleanup evidence; exit
code alone is never enough. Operational bounds remain on startup ownership,
transport I/O, collector commands, service probes and cleanup.

Native process identity and signalling are described in
[process-identity.md](process-identity.md).

## Runtime adapters

- **Codex** speaks the app-server protocol, preserves normalized stream deltas,
  and stores the native thread identity for continuation.
- **OpenCode** seals the configured first-party Bridge native-context ABI 2
  component and hook into each eligible home. Selected local MCP commands retain
  their persistent backends behind the protected native-context transport; the
  private worker MCP stays direct. Original native permission checks and results
  remain unchanged. The owner directory and private native data store exist before
  spawn, so immediate identity observation has a canonical store. An older
  lifecycle-only Bridge component is refused; arbitrary plugins and restricted
  research/IPC policies remain denied.
- **Claude Code** uses its native CLI protocol and retains the session identity
  for continuation. The GLM adapter belongs to historical schema-1 runs.
- Claude CLI background-task notifications are contextual native input. Only the
  closed top-level replay origin (task-notification/session-task, with an optional
  bounded native runId label), canonical UUID,
  user text shape and established session can register one. Notification text
  cannot grant task authority. Runner inputs still own task/steering correlation;
  coalesced terminals may name the last notification or the most recent runner
  input followed only by validated native context. An older steer cannot complete
  a newer task, and notification-only results
  cannot replace a task answer. Unknown, duplicate, malformed or foreign-session
  replays fail closed. A bounded refusal event retains only a fixed reason tag.
- Engine binaries and authentication remain external. Agent tasks execute through
  adapters and the supervisor. Agent Quota collects and evaluates quota separately;
  Run reads its results. Old Run history does not populate Quota.

`resume` keeps the public `agent_id` and admits a new internal execution linked
to the latest terminal run. Each predecessor can
have only one child. It reuses the native conversation only after its immutable
authority, generated-home snapshot, history and cleanup proofs verify. See
[continuations.md](continuations.md). Exact resume replays validate immutable
intent before checking current configuration or directory existence. New legacy
resumes freeze the raw timeout override in the replay hash; historical hashless
rows compare their stored request using frozen policy. New admissions still
require existing canonical directories.

## Durable state

SQLite is the source of truth for agents, events, messages, answers, native
session lineage, deliveries, cleanup evidence, capacity, and statistics. The
current schema is version 40. Numbered migrations live in `sql/migrations/`
and apply transactionally after a pre-version backup. Ordinary commands and
the broker refuse an older database with `migration_required` until the paired
`agent-run config migrate` runs. The step to 17 also introduces the schema-2
config and account registry. A binary refuses a database newer than its
supported schema.

The resident broker owns the sole cooperative writer lease. `sqlite-access`
runs finite SQL callbacks on tokio-rusqlite's thread; accepted job/byte credits
survive caller cancellation and drain retains the lease until actual closure.
Typed application operations own authority, ordering, receipts and process
identity checks. Remote callers cannot submit SQL or closures. `Store::open`
is read-only and never migrates; initialization and schema upgrades require
an exclusive offline guard with broker exclusion and proven quiescence.
No online direct-write fallback exists. History maintenance advances a volatile
keyset cursor between bounded pages, rechecking complete durable evidence inside
the writer before deletion. See [the reusable crate](../crates/sqlite-access/README.md).

## Legacy Run pools (removed in 0.32.0)

Schemas 25, 26 and 28 created the legacy cooperative pool tables (`pools`,
`pool_members`, `pool_entries`, `pool_enrollments`), the per-root
`agents.pool_membership_ever` marker and the `worker_capabilities.pool_catalog_*`
catalog-proof columns. The pool domain, broker dispatch, public tools
(`start_pool`, `pool`, `pool_post`, `pool_replace`, `list_pools`), worker tools
(`pool_post`, `pool_read`, `pool_propose`, `pool_vote`), CLI commands,
`bind --pool`, settlement, push commands, pool notices and the terminal
observer were removed; Agent Pool owns groups, membership and consensus.
Nothing was migrated.

The schema is unchanged: no table or column is dropped and every migration
stays replayable, so an older binary still opens the database. No code path
inserts or updates the legacy pool tables. Their writer operations are removed
from the closed inventory and their wire ids (4-7, 47-51, 95) stay reserved:
a frame naming one is refused as an unknown kind and the id is never reused.
A due notice with historical native attempts and no Bridge intent ends
`failed` with `legacy_delivery_held`. Other due legacy pool completion and
enrollment attention notices end `failed` with `legacy_pool_retired` at claim.
Unbound terminal agent notices expire after one hour on a claim sweep, with
legacy pool completion rows excluded. A queued `pool` command completes
without a push (`unsupported_command`, or `agent_terminal` once the run
ended). Legacy pool-loop and enrollment steers are refused before native
input, and stored health snapshots carrying old pool wait
evidence still decode. Pool membership no longer suppresses individual
completion notices. The `pool_membership_ever` independence fence (and its
immutability trigger) remains durable; managed Agent Pool enrollment still
sets it. The `pool_catalog_*` columns keep recording the current worker
catalog proof under their historical names.

Retention still treats an old pool as a unit: every member lineage stays
protected until all of them expire by the ordinary rule, then entries, members
and the pool row are deleted before the agent, delivery and session rows, as
the foreign keys require. Archival reads use read-only SQL
(`agent-run doc completion`).

Large payloads live under the run directory and are referenced by path, size,
and SHA-256. A terminal success must be reproducible from stored state and
sealed files.

Completed database history expires after fourteen days, and everything beyond
the newest hundred logical sessions (resume lineages) expires by count,
through the resident broker's bounded maintenance loop; active work and
retained lineage are protected.
Idle compaction returns unused SQLite pages to disk. See
[history-retention.md](history-retention.md) for retention and space-reclamation rules.

## Completion delivery

Bound terminal runs create durable notice rows. Agent Bridge is the sole external
sender for completion, worker reports and maintenance notices. The
pinned SDK publishes Address/Message/KeepAll without expiry or caller-registration
authority. MCP runs directly; Agent Run has no native message frontend, Claude
inbox sender, relay inventory/probe or fallback process.

The first lease always selects Bridge, even without deployment configuration.
Run uses the orchestrator UID reported by the Unix socket for start, batch
start, explicit resume, and hook binding. MCP over stdio reaches the broker
through the MCP process's socket connection, so the broker sees that process's
UID. Direct CLI binding uses the writer socket's peer UID. Private managed
admission uses the authenticated Pool peer's UID for an explicit orchestrator
reference. The binding records the first verified UID and refuses a conflicting
UID for the same session.

For shared brokers, configure each owner's Bridge stores in `config.toml`.

```toml
[delivery.bridge]
registration_socket = "/path/to/bridge/registration.sock"
core_socket = "/path/to/bridge/core.sock"
token_file = "/path/to/protected/delivery-token"
host_id = "example-host"
claude_store = "claude-agent-claude"
codex_store = "codex-agent-codex"

[delivery.bridge.stores]
1000 = { claude-code = "claude-user", codex = "codex-user" }
1001 = { claude-code = "claude-agent-codex", codex = "codex-agent-codex" }
1002 = { claude-code = "claude-agent-claude", codex = "codex-agent-claude" }
```

Run selects the store for the bound UID and harness. A missing UID (including
migrated bindings), an unmapped UID, or an unmapped harness uses the corresponding
fallback store. `agent-run doctor` reports the validated configuration in
`bridge_stores`. The mapping applies when a notice's destination is first frozen.
Unconfigured notices retain their domain outcome and retry at least 60 seconds apart
without exhausting the attempt allowance. Previously attempted native rows never
gain Bridge ownership or new event IDs. Accepted historical facts remain readable;
unresolved native attempts end held with `legacy_delivery_held` and retained evidence.

Before possible I/O, the sole writer freezes IDs, destination, complete normalized
publication and producer/service/credential association. Verified custody releases
only local publication. Unknown custody permits same-owner status-only recovery;
absent history never permits fresh publication. Receipts must match the producer,
event, full publication hash and direct destination. Endpoint or credential-file
changes cannot re-home a frozen publication. Bridge owns native dispatch and holds;
native acceptance, model visibility, answer proof and cleanup remain separate facts.

Delivery attempts are leased, bounded, and retried with backoff. Persisted
diagnostics contain safe classifications and redacted tails, never task or
answer text, session IDs, argument or environment values, or credentials.
The dispatcher reads retry policy from the active configuration schema once,
before it leases a delivery, so schema-2 homes complete each claimed attempt
before its lease can be retried. A missing or malformed configuration at that
point leaves the delivery unsent; a change after the lease never discards an
acknowledgement or its evidence.

## Instructions through Bridge

Agent Bridge is the only component that writes instructions into the live worker
of a new run: `steer`, restart warnings, wait results, process and native job
notices, health pings and the project memory brief. There is no fallback. A
launch whose instructions Bridge could not deliver is refused. `steer` and
restart warnings are published as urgent. The task itself (the supervisor's
first turn), interrupts and cancellation are not instructions of this kind; Run
still writes them.

`delivery.bridge.worker_input` must therefore be `"bridge"`. `"direct"`, which is
also the default when the key or `[delivery.bridge]` is absent, is still read but
starts no new execution. A new execution needs:

- `worker_input = "bridge"` with `observation_token_file`, which looks up the
  worker's session. Configuration without that file is refused;
- a project memory brief that Bridge delivers, or none: `[memory_brief]
  delivery = "bridge"` or `enabled = false`. Configuration with a Run-delivered
  brief (the `[memory_brief]` default) and `worker_input = "bridge"` is refused;
- both native owner settings, `BRIDGE_NATIVE_OWNER_CHANNEL` and
  `BRIDGE_NATIVE_OWNER_DIRECTORY`, in the environment of the harness;
- except for research-only roles and managed attempts, the `bridge-hook`
  (OpenCode: the Bridge lifecycle plugin) that registers the worker's session;
- for research-only roles and managed attempts, a running Bridge that registers
  [supervised sessions](#supervised-sessions);
- a Bridge release that writes into a running turn, with producer grants for
  urgent publication, delivery scopes, 64 KiB messages to an address and every
  `agent-run.*` instruction kind.

### Where a launch is refused

Every refusal is `bridge_required: …` and names what is missing.

- **Admission** (`start`, batch and managed enrollment, `resume`) checks the
  setting, the owner settings and the hook or plugin, and refuses a lineage with
  a Run-delivered brief. Nothing is stored and no process starts.
- **The supervisor, before the spawn**, asks Bridge to register a research-only
  or managed session. Without that offer the execution fails before the harness
  starts. It also repeats the setting and owner checks, for an execution whose
  configuration changed after admission.
- **`agent-run doctor`** reports `worker_input_bridge_required`,
  `worker_input_owner_unconfigured` and `worker_input_hook_missing` as errors,
  and names missing Bridge features and grants.

Run cannot check two things. Whether the installed Bridge release writes into a
running turn is for the operator to confirm: the ignored test
`bridge_delivers_instructions_into_a_real_harness`
(`crates/agent-run/tests/bridge_input_live.rs`) checks it with a real harness,
model and Bridge release in a disposable home. And a hook that is configured but
does not run, for example in a Codex checkout that turns `features.hooks` off, or
is not configured for an event that Bridge needs, leaves the session unknown:
instructions then stay `pending` with `waiting_for_session` and are not written
another way.

### Routes by launch class

"Before" is the behaviour up to this change. Every listed instruction kind is one
that Bridge carries: the instructions through the supervisor's owner socket, the
memory brief through the `SessionStart` hook. The classes differ only in how
Bridge learns the session and the socket.

| Launch class | Harnesses | Instructions it receives | Before, `direct` | Before, `bridge` | Now |
| --- | --- | --- | --- | --- | --- |
| Explicit finish | Claude Code, Codex, OpenCode | steer, restart, health, wait; process and native job notices on Codex; brief (not OpenCode) | written by Run | Bridge | Bridge, else refused |
| Without an explicit finish | Claude Code, Codex (OpenCode requires one) | steer, restart, brief | written by Run | Bridge | Bridge, else refused |
| Research-only | Claude Code, Codex (OpenCode research is not qualified) | steer, restart, health; native job on Codex; brief | written by Run | Bridge if it registers the session, else written by Run | Bridge, else refused |
| Managed attempt | Claude Code, Codex (Linux) | steer, restart, health; process and native job on Codex; brief | written by Run | as research-only | Bridge, else refused |
| IPC-isolated | none: no harness declares the isolation | none | no such launch | no such launch | refused |
| Harness environment without owner settings | all | as its role | written by Run | written by Run (`direct_no_carrier`) | refused |
| Run-delivered memory brief, new run | Claude Code, Codex | as its role | written by Run | configuration refused | refused |
| Run-delivered memory brief, continuation | Claude Code, Codex | as its role | written by Run | written by Run | refused; start a new run |
| Continuation of a schema-1 run | Claude Code, Codex | steer, restart | written by Run | written by Run | refused; migrate and start a new run |

### Existing executions, continuations and migration

An execution keeps the route it recorded. One that an earlier release left on
`direct` or `direct_no_carrier`, or launched without recording a route, is still
served by its supervisor, which writes its remaining instructions itself,
also after a relaunch of the same execution (an automatic account switch).

A continuation is a new execution and never inherits that route. It takes the
Bridge route or is refused under the rules above. A lineage whose frozen settings
let Run add the memory brief cannot be continued at all: its sealed home has no
way for Bridge to deliver the brief. The refusal writes nothing, the parent's
answer, transcript and workdir stay readable, and the caller starts a new run
whose task references the previous agent id. A schema-1 run is refused likewise.
A planned restart (`agent-run restart`) resumes workers through the same
admission, so it cannot bring back a worker of either kind: let such runs finish
first.

To migrate a host, configure `[delivery.bridge]` with `observation_token_file`
and `worker_input = "bridge"`, set `[memory_brief]` to `delivery = "bridge"` or
`enabled = false`, add the owner settings and `bridge-hook` to every harness, and
run `agent-run doctor`. `agent-run init` writes none of this.

An older Run release refuses a configuration that contains the `worker_input`
key: remove it before a rollback. The setting is not part of an execution's
frozen identity, so the older release still reads and resumes executions admitted
with it. That release closes no delivery scope, so Bridge can still hand an
instruction it holds to an execution the release continues.

### Delivery

A `steer` receipt that is still `pending` names the cause in `waiting`.
`bridge_unavailable`: Bridge did not take the instruction; Run publishes it
again and never writes it directly. `waiting_for_session`: Bridge does not know
the worker's session; check the `bridge-hook` or OpenCode plugin of its harness.
An instruction also stays `pending` while an earlier one of the same kind is
open.

The launch reads the setting from the current configuration. A system route, and
a launch that cannot read it, use the setting of the admission, which
`worker_input_setting` records. The launch records the route in one
`worker_input_route` event, and a relaunch of the same execution keeps it.
`direct` and `direct_no_carrier` appear only in events of earlier releases.

On the `bridge` input route the supervisor never writes a claimed instruction
itself, also while Bridge is down. It freezes the event in the command's
`payload_json.bridge`: the identity `agent-run.input:<execution>:<command>`, the
scope `agent-run:input:<execution>`, the kind, the text and an optional expiry.

The broker runs one pass a second over open instructions. It records the
session address before the first publication, publishes the frozen event and
records custody, so a crash at any point repeats the identical event. Until
Bridge holds the event, a changed session address or credential addresses the
same event identity again, after a status read. One instruction of each kind per
execution is open at Bridge. This keeps each kind in order, and Bridge never
joins two instructions into one message, which would name neither to the
supervisor.

Bridge delivers to the native session, which a continuation shares. Closing the
scope of an ended execution is therefore a duty of its own, apart from the
results of its instructions. While such an execution may have published an event
and Bridge has not confirmed that it closed the scope, the pass asks again every
five seconds, and at once when a Bridge launch ends. Each confirmation is one
`worker_input_scope_retired` event that names its deployment, so an execution that published to two of them
is over once each was configured and confirmed. This covers every published
event, whatever result it got.

A continuation asks less. An unconfirmed scope of its parent or of an earlier
execution holds it back only while Bridge could still hand over an instruction
of that scope, whatever route the parent used:

| Published instruction | Without Bridge's confirmation |
| --- | --- |
| The native write was made (`accepted: true`: the harness replied, or the Claude frame was written), or Bridge reported it accepted or submitted by a hook | admitted |
| Not delivered, and Bridge itself reported a final state: refused, disposed with no possible effect, or custody closed, as on expiry | admitted |
| No result yet, with or without a started write | refused |
| `accepted: null`: an unknown native outcome, `write_interrupted`, an event Bridge holds for review or in the harness, or one it lost | refused |
| Not delivered without such a report: Bridge did not show the event, or had not closed it | refused |

The broker records the second row in `payload_json.bridge.delivery.ruled_out`
together with the result. To continue, admission asks Bridge to close the
scopes, waits at most five seconds and otherwise refuses with
`continuation_unavailable`, before any harness starts. A planned restart retries
that refusal within its resume window. A lineage whose instructions are all
admitted rows does not need Bridge. A deployment removed from or changed in the
configuration cannot confirm, so restore it to continue the other ones.

Bridge then calls the supervisor's owner socket. The supervisor rechecks expiry,
cancellation and `finish`, commits `write_started` before its single native
write and commits the result after it. A write that the harness refused, or that
never left the supervisor, reopens the instruction, and Bridge's final state
ends it. When the start cannot be recorded, nothing is written and the
instruction goes back to Bridge. When the result cannot be recorded, the run
ends.

An instruction ends in one of three ways:

- the supervisor stores the result of its write;
- the broker finds a started write whose supervisor is gone and stores
  `accepted:null`, `write_interrupted`, without asking Bridge;
- no write was started, so the broker reads the event status from Bridge. After
  the execution has ended it first retires the scope, which stops every delivery
  Bridge has not begun.

While Bridge is unreachable an instruction of a running worker waits. Once the
execution has ended, an instruction that Bridge cannot account for within 600
seconds ends with `accepted:null`, also when `delivery.bridge` was removed from
the configuration; the clock starts again with the service. Its scope stays on
the list, and the notice about a steer says that it may still arrive. A stored
instruction that cannot be read is reported once in the service log and skipped.
A stored result is never replaced, and an event with a started write is never
written again.

### Launches without an ordinary carrier

The supervisor binds the owner socket and owns the harness's input, so Bridge
never needs access from inside a worker. The socket is private to the user, and
the supervisor serves only the process that currently answers on the Bridge
channel; a worker that connects to it gets no answer. Bridge has two more needs,
and these decide the classes below: it must know the session and whether a turn
runs, and it must know the socket. An ordinary harness tells it through its hooks
and its environment. For a home without hooks the supervisor
[tells it](#supervised-sessions).

**Without an explicit finish.** These are ordinary roles with the operator's own
hooks, so Bridge already knows the session. The supervisor opens the socket. The
worker sees the `BRIDGE_NATIVE_OWNER_*` paths, as explicit-finish workers do, and
gets no tool, hook or permission. The socket takes only Agent Run's own
instructions: another producer's message is refused before any write, because it
would extend the run's only task. `agent_integration` still reports
`legacy_completion` and no address. A hostile process of the same user gains what it already has
against explicit-finish workers and nothing more.

Such a run ends with its turn, so an instruction must arrive before that.
Delivery takes a broker pass and a Bridge pass, and Bridge counts a turn as
running only after its first prompt or tool hook: configure `bridge-hook` for
`UserPromptSubmit` too, or a turn without tools takes no instruction. One that
comes too late ends with `accepted:false`, `agent_terminal`.

**Research-only.** The home has no Bridge hook, or only the `SessionStart` hook of
the memory brief, which reports no turn. The supervisor registers the session.
`agent_integration` still reports `restricted_role` and no address.

**Managed attempt.** Its owner socket (v2) wakes an idle worker for a Pool message
with a Pool receipt; it carries neither input for a running turn nor an
instruction of Agent Run. The supervisor binds a second socket beside it and
registers the session with that one. The v2 socket, its address in the harness
environment and its receipts stay as they are. The two never write at the same
time: one loop serves both, and neither wakes a worker for which the other's wake
is unanswered.

#### Supervised sessions

The supervisor reports a research-only or managed session to Bridge itself. The
wire contract is in Bridge's `docs/linux-native-owner.md`, "Supervised sessions".
Nothing about it enters the worker: no hook, tool, permission, file or environment
variable.

1. *Before the spawn*, on the first launch of an execution, the supervisor sends
   `session_offer` on the Bridge channel. An `ok` within five seconds records the
   route `bridge`. With an older Bridge, a stopped one, one without this harness or
   one that refuses the producer's account the execution fails with
   `bridge_required` before the harness starts. The recorded route is final: a
   relaunch does not ask again.
2. *After the spawn* the supervisor binds a socket in a new private directory. A
   failure is a `worker_input_session_v1` event with state `unavailable`;
   instructions then wait with `waiting_for_session`.
3. *When the harness names its session*, one task connects to the channel and
   registers harness, session, store, process id, start time, socket, `active_v1`
   and the only accepted producer: `agent-run` of the account that owns the Run
   home. It waits up to 1230 seconds for the answer, because Bridge first records
   the session in every account's store and a repeated request would start that
   again; a stopped Bridge ends the wait at once. It then reports every change
   between running and idle.
4. *When the connection ends*, because Bridge restarted or refused, the task
   registers the current state again, after half a second at first and at most every
   five seconds. A changed session registers anew. The first refusal, and each one
   with another reason, is a `worker_input_session_v1` event with state `refused` and
   Bridge's `class` and `detail`; the registration that follows it is one with state
   `registered`.
5. *When the loop drops the owner*, the task, the connection and the socket end,
   and with them the registration.

A late turn report is harmless: before each write the loop checks the session, the
live attempt, a pending cancel or finish and, for a wake, idle itself. Bridge refuses other
producers, and the socket answers `not_idle` to anything but an instruction of this
execution. A registration grants nothing else: Bridge proves the direct parent,
the executable, the harness process and the store again for each attempt.

**IPC-isolated.** No harness declares `unix_ipc_isolation` or `mcp_ipc_isolation`,
so admission refuses every role that requires one and no such launch exists. If a
harness declares one later, only the contract above fits it.

**Harness environment without owner settings.** This is configuration, not
isolation: set `BRIDGE_NATIVE_OWNER_CHANNEL` and `BRIDGE_NATIVE_OWNER_DIRECTORY`
and configure the `bridge-hook`, which research-only roles and managed attempts do
not need. Admission refuses until both settings are present, and `agent-run
doctor` names such harnesses.

## Capacity and diagnostics

Agent Quota collects observations, computes quota standings and presents
quota windows and capacity to operators and orchestrators. With schema 2, each
admission decision reads one fresh Quota snapshot and combines it with local
account, cooldown, multiplier and reservation state. Native Codex accounts with
reported paid or unlimited credits rank last when their plan window is
exhausted. The `delegation_guide` can flag that fallback, shows per-tier "use now" rows
from Quota's versioned pace read (no claim when Quota is older or unavailable), and the
orchestrator context carries only active agents. Missing, stale or
unavailable quota is unknown, so Run may still attempt a launch.

`agent-run doctor` checks configuration, binaries, role assets, state,
schema-2 provider bindings against a read-only account-registry snapshot,
supervisor identity, MCP processes and delivery. It does not check quota
freshness: use `agent-quota limits` for quota evidence and `agent-quota doctor`
for service availability. Its provider-free canary exercises the production
detach, identity, and READY path.

## Releases

A sealed native release contains `bin/agent-run`, metadata, checksums, and a
`COMPLETE` marker. Release directories are immutable and the deployment helper
switches `standalone/current` only after manifest verification, writer
quiescence, backup, and schema checks.

The release workflow builds separate macOS Apple-silicon and Linux x86-64
artifacts and requires both native gates. Historical releases contain only
macOS; Linux qualification remains a candidate until hosted evidence exists.
launchd integration is built in on macOS. Linux can use the bundled systemd
service examples. A platform-only integration such as launchd fails explicitly
where it is unavailable. See [releasing.md](releasing.md).

## Design invariants

1. Configuration fails closed and credentials stay outside snapshots.
2. Admission is durable before execution starts.
3. PID reuse or unreadable identity never authorizes a signal.
4. Success is derived from evidence, not adapter optimism.
5. One dispatcher defines every transport's public tool surface.
