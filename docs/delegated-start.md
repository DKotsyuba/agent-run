# Delegated start

Socket contract for a client that chooses the model itself, such as an MCP above
the family services. Run still never chooses a model: it offers the ranked rows,
admits the row the client chose, keeps the choice with the task, and accepts a
rating of it. `start`, `start_batch` and `resume` keep their schemas, replay
digests and receipts.

All methods below are operator-socket methods. They are absent from orchestrator
and worker MCP discovery and dispatch. Results are scoped to the peer UID.

## `tier_rows`

Request: `{"profile": "implement", "write": true}`.

```json
{"schema_version": 1,
 "pace": {"available": true, "reason": null, "evaluated_at": 1797972861.9},
 "tiers": [{"tier": "B", "conflict": null, "rows": [
   {"provider": "claude", "model": "claude-sonnet-5-6", "effort": "medium",
    "status": "eligible", "reason": "burn 7d 26% left, reset in 1d 7h"}]}]}
```

- Tiers are listed S to F. Rows are complete and in guide order, without the
  guide's display limits. The delegation guide renders the same evaluation.
- Only rows that admit the profile are listed. With `write: true` no-code rows
  are left out. `effort: null` means omit effort on start.
- `status` is `eligible` (scored on current pace), `fallback` (pace unknown),
  `blocked`, or `skip` (a last-resort row while another fits).
- With unusable pace, `available` is false, `reason` says why and `tiers` is empty.
- An inconsistent tier table gives that tier a `conflict` text and no rows.

## `start_selected`

```json
{"request": {"...": "every field of start except provider, model, effort, account, fast"},
 "choice": {"provider": "claude", "model": "claude-sonnet-5-6", "effort": "medium"},
 "selection": {"tier": "B", "classifier": "jev", "classifier_model": "jev-1.16.0",
   "policy": "1", "protected": false,
   "probabilities": {"S": 0.0, "A": 0.1, "B": 0.6, "C": 0.3, "D": 0.0, "E": 0.0, "F": 0.0}}}
```

- `request.orchestrator` is required, so the completion binding is saved with the
  admission and needs no hook.
- Admission, supervision and the receipt are those of `start`. The result adds
  `choice` and `selection` as stored.
- Usable current Quota pace for the chosen row is required at admission.
  Missing or stale evidence is `quota_unavailable`. `start` is unchanged and
  still proceeds without evidence.
- Refusals that prove the row cannot start now keep their existing codes:
  `quota_exhausted`, `owner_excluded`, `no_eligible_account` and
  `binding_cooldown`. The client may try another row only after one of them.
- An account that current pace verifiably blocks (exhausted, owner reserve) is never
  a candidate, whatever the plain snapshot says. If only such accounts remain, the
  refusal is `quota_exhausted`; if an account without usable pace remains too, it is
  `quota_unavailable`.
- `selection` is validated: known tier, labels in the Stats label syntax,
  exactly seven finite probabilities from 0 to 1.

### Ownership and unclear outcomes

Run owns an accepted call. It keeps its control slot and runs to the end when the
client stops waiting or disconnects, so an admitted agent still reaches its
supervisor. A stopping broker waits up to 5 seconds for accepted calls; only a
longer call or a killed broker can leave an admitted agent without a supervisor.
A wait that ends first is error -32002.

Only these answers prove that the call admitted nothing: the four row refusals,
`quota_unavailable`, `selection_busy`, `request_expired`, `RequestConflict`,
`CapacityExhausted`, `Unsupported`, `ValidationError`, `PathEscapeError`, and the
protocol errors -32001, -32600, -32601, -32602 and -32700. A failure after the
admission committed never uses one of them. Every other error, a timeout or a lost
connection leaves the outcome unknown; repeat the same `request_id` and `request`.

### Replay

Run computes the digest from `request` alone, never from `choice` or `selection`,
and checks it before and inside the admission transaction. The same owner,
`request_id` and `request` return the committed start with `created: false` and
its original choice, also when two concurrent calls chose different rows.
A different `request` is a conflict. So is a `request_id` that a plain `start` of
the same orchestrator session already used, while that agent is in history. Keys of
plain starts in other sessions or without an orchestrator are separate.
In the other direction a plain `start` with a `request_id` for which the same owner
has a stored choice is a conflict from any session, also after the execution left
history, unless it replays an earlier plain start.
If the execution has left history but its choice is still kept, the error is
`request_expired`; nothing is started. Once the choice itself has expired, after 90
days, the key is free again.

## `selected_start`

Request: `{"request": {...}}` with a `request_id`. Returns what a replay of
`start_selected` would return, or `null` if nothing was admitted. A client calls
it before spending a classifier call.

## Stored choice

Table `model_choices`, one row per agent, written in the admission transaction:
agent id, owner UID, request id, request digest, time, profile, task text,
provider, model, effort, selection, and the latest verdict, reason, `model_fit`
and their time. It does not cascade from `agents`: history lasts 14 days and 100
sessions, and correcting a classifier needs more. Housekeeping deletes rows 90
days after admission. A resume keeps the row of its agent.

`model_choices_list {"since": <unix seconds or null>, "after": <cursor or null>,
"limit": 1..100}` pages the rows, oldest first, with task text. CLI:
`agent-run choices [--since UNIX] [--output FILE]` writes JSONL; a file is created
with mode 0600 and never overwritten.

## `rate`

`rate` gains optional `model_fit`: `too_weak`, `fits`, `stronger_than_needed`, on
the socket, MCP and CLI (`--model-fit`). It judges the choice of model, apart from
the verdict on the result, and is allowed for every start.

- It is stored on the verdict and copied with it to `model_choices`, whichever
  execution of the agent was rated, in the same transaction.
- Omitting it keeps the stored value, both the execution's and the choice's. It takes part in the "nothing changed" check.
- It is not exported to Stats.

## `selection_examples`

Request: `{"limit": 1..200}`. Newest first:
`{"examples": [{"agent_id": "...", "tier": "B", "text": "..."}]}`.

- Explicit starts in history, first execution, with a `Tier:` line and verdict
  `accept`, and delegated starts whose `model_fit` is `fits`.
- `Tier:` lines are removed. Text is cut to 4000 characters.

## Task records

Record v1 is unchanged. `tier` comes from the stored choice when the agent has
one, before the `Tier:` line; later executions inherit it as today.
