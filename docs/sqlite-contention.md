# SQLite contention during native execution

A required ownership checkpoint is not a best-effort metric. Native frames may
advance only after newly captured PID/token/birth identities are durable. A
storage failure must not become process-death evidence or a successful result.

Since version 0.26, online mutations route through the resident broker's sole
tokio-rusqlite writer; supervisors keep read-only connections and submit typed
operations with atomic durable receipts. The writer's acquire allowance is
250 ms, and producer retries retain the exact operation and original deadline.
Unknown commits require receipt resolution, never replay of a native action.
See [the current database architecture](architecture.md#durable-state).

## Current behavior

Online mutations go through the resident broker's sole tokio-rusqlite writer.
Ownership checkpoints replay only an operation whose `BEGIN IMMEDIATE` returned
`SQLITE_BUSY` before a transaction was acquired; the append-only ownership
snapshot is idempotent and its captured revision advances only after success.
No transaction crosses an await, and no model, input, tool, event or business
action is replayed. `SQLITE_LOCKED`, writes, commits and identity or validation
errors remain fatal. `claim_command_for_turn` probes eligible work read-only, so
empty queues and held native-completion wakes do not acquire the writer. Spool
and file preparation happen outside ownership transactions, and no ownership
transaction waits for an engine, remote service or async task.

## Diagnostics and recovery evidence

Persistence errors retain the original typed SQLite cause and public machine
code. Supervisor diagnostics contain only a closed operation, stage, SQLite
code/extended code, monotonic operation elapsed milliseconds (`wait_ms`) and
completed attempt count. Operations include ownership acquire/write/commit,
store open, transcript append, session identity, service/native-result events,
command claim/acknowledgement, cleanup and terminal commit. Single non-replayed
operations report one attempt. SQL, query parameters, source messages, environment
values and credentials are excluded.

After cleanup and before final SQLite operations, both supervisor routes write
`recovery.<attempt>.json` under their private execution directory using the
existing atomic, no-follow, fsynced directory primitive. It retains the captured
ownership snapshot, actual cleanup proof or a closed observation refusal, exit
evidence and whether an engine result is available. An available redacted answer
is sealed as `recovery.<attempt>.answer.md`; it is a **candidate**, not the
accepted answer. A later SQL failure also writes `execution-failure.json` with
its safe diagnostic independently of SQLite.

`terminal_commit=not_proven_by_receipt` is deliberately permanent: the receipt
cannot change the database verdict, release a reservation, grant signalling
rights or justify replay. Existing reconciliation still requires fresh native
identity/death evidence, matching attempt ownership and its normal cleanup
checks. If final storage is unavailable, the run remains incomplete/owned until
that proof-gated recovery can act. A normal successful run may retain the same
receipt; its SQLite terminal state, accepted sealed answer and notice are the
completion evidence. No new automatic import/replay path is introduced.
