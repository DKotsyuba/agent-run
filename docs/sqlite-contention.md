# SQLite contention during native execution

A required ownership checkpoint is not a best-effort metric. Native frames may
advance only after newly captured PID/token/birth identities are durable. A
storage failure must not become process-death evidence or a successful result.

The resident broker owns the sole online SQLite writer. Supervisors submit
typed operations to it and retain read-only connections. The writer budgets
250 ms for acquisition. A producer may retry its exact operation and original
deadline after a known pre-transaction `SQLITE_BUSY` refusal. If commit is
uncertain, resolve the durable receipt before proceeding. Replaying a model,
input or tool action can duplicate effects.

The broker skips writer acquisition for empty command polls and native wakes
held during an active turn. File preparation happens outside transactions.
See [database architecture](architecture.md#durable-state).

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

## Verify contention changes

Use disposable fixture homes with inherited `AGENT_RUN_HOME` and
`AGENT_RUN_WORKER_*` bindings removed from the child environment. Run the
`sqlite_busy` fixture groups in `agent-run-store` and `agent-run` and the
[repository gate](../AGENTS.md#verification). Keep the direct command exit
status with the results. The fixtures model SQLite refusals and recovery
evidence. Disk-full, power-loss and malicious filesystem interference require
separate qualification.
