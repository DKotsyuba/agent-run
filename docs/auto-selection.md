# Automatic model selection and the selection journal

Contract for `start` and `start_batch` jobs that omit the model. The caller
writes the task. Run classifies its difficulty, picks an approved
provider/model/effort row by current Quota pace, starts it and records why.
The journal keeps enough evidence to tune or replace a classifier later.

## 1. Boundaries

- Run owns selection, the journal and its export. Quota owns limits and pace.
  Stats is unchanged: task record v1 keeps its exact keys, and no task text,
  classifier answer or `model_fit` leaves Run through the exporter.
- Limits are never sent to a classifier. Code applies them after the answer.
- The feature is off unless `[auto_selection] enabled = true`. While it is off,
  a start without a model fails with `auto_selection_disabled`.

## 2. Request

- `provider`, `model` and `effort` are an all-or-none choice for selection:
  omit all three to select automatically. `provider` and `model` together keep
  today's behavior byte for byte, including replay digests. Any other
  combination is a validation error that names the missing field. A pinned
  `account` requires an explicit provider.
- `resume` never reselects. It keeps the frozen model.
- An identical `request_id` replay returns the first admission. It neither
  classifies again nor changes the row, even when quota or policy has changed.
  The replay digest covers the request as the caller sent it.
- Each batch job is selected independently. One failed selection follows the
  existing batch failure semantics.
- The start result and its text show `selected: provider/model/effort`, tier,
  classifier and `selection_id`. An explicit start is unchanged.

## 3. Classification

Two interchangeable classifiers, `jev` and `decisions`, are tried in the
configured order. The next one is tried after a timeout, transport error,
non-success status, refusal or invalid answer. If all fail, start fails with
`selection_unavailable`, admits nothing and advises passing provider, model and
effort explicitly. Never fall back to a guessed tier.

Input is JSON `{"similar_past_tasks": [{"brief", "assigned_kind"}], "task"}`.
Up to six examples come only from imported examples (section 6), nearest by
TF-IDF cosine over the filtered brief, excluding similarity >= 0.75, each brief
cut to 700 characters. With no examples send the task text alone.

Questions in one request: the same single choice twice, once from S to F and
once from F to S, plus one yes/no question `protected_work`. Average the two
probability maps by tier and normalize. Walk from F to S and take the first tier
whose cumulative probability reaches the classifier's margin. A missing or
refused tier question makes the answer invalid. A missing `protected_work`
counts as yes.

| | jev | decisions |
| --- | --- | --- |
| URL | `https://api.typesafe.ai/v1/systemone` | `https://api.openai.com/v1/decisions` |
| Model | `jev-1.16.0` | `gpt-6-luna` |
| Secret | `TYPESAFE_API_KEY` | `OPENAI_API_KEY` |
| Body | `{model, state, questions: {name: question}}` | `{model, input: string, questions: [question with name]}` |
| Choice | `type: choice, instructions, criteria: {label: text}` | `type: choice, instructions, choices: [{value, description}]` |
| Yes/no | `type: noul, instructions`; answer field `noul` | `type: predicate, instructions`; answer field `probability` |
| Answers | object by name; `probabilities` is `{label: p}` | array with `name`; `probabilities` is `[{value, probability}]`; may be `type: refusal` |
| Default margin | 0.60 | 0.65 |

Wording, tier labels, descriptions, margins, model ids and endpoints live in one
versioned policy file. An embedded default is used unless
`[auto_selection] policy = "/abs/path.toml"` names another. The SHA-256 of the
effective policy is stored with every decision, so a later wording or margin
change needs no release and stays distinguishable in the data.

### Credentials

The broker never holds the keys, and workers never inherit them. Each call runs
a short-lived private helper of this binary under
`agent-secrets run --secret NAME -- <agent-run> <private subcommand>`, with the
request on stdin and a bounded JSON answer on stdout. Total deadline per
classifier is 10 s; the helper is killed and reaped on expiry. Keys, headers and
raw provider error bodies never enter logs, errors, the journal or argv.

## 4. Choosing the row

Reuse the delegation guide's tier evaluation. Do not write a second ranking.

1. Take the classified tier's eligible rows for the requested profile, in guide
   order. Skip no-code rows when the profile or request can write.
2. When `protected_work` >= 0.5, skip providers in the policy's
   `protected_excludes` (default `["opencode-go"]`).
3. No eligible row: move to the next higher tier and record the move. Never move
   lower. None up to S: fail with `selection_no_row` and the blocking reasons.
4. If normal admission then refuses the row for quota, try the next eligible row
   under the same rules, at most three admissions. Other errors are returned.

## 5. Journal

Table `model_selections`, one row per automatic decision, including failures,
and one per explicit `start` while the feature is enabled (`mode = explicit`, no
classifier call). Explicit rows show what an orchestrator chose instead.

Fields: selection id, time, mode, agent id (null when nothing was admitted),
profile, workdir, exact task text, policy hash, classifier and its model
version, attempts with safe error codes and latency, both raw probability maps,
combined probabilities, margin, `protected_work`, example ids, classified tier,
final tier, all candidate rows with status and pace reason, chosen
provider/model/effort, token usage and outcome code.

- Rows are independent of `agents` foreign-key cascades: Run removes execution
  history after 30 days, and tuning needs longer. Retention is
  `[auto_selection] journal_days`, default 365.
- Before execution history expires, the row keeps an outcome snapshot: terminal
  status, failure kind, finish status, rework rounds, replacement agent and its
  model, verdict, verdict reason, `model_fit`, timings and token usage.
- Decision and agent admission are linked atomically. A crash may leave a
  decision without an agent, never an automatic agent without its decision.
- A journal failure before admission fails the start. A later outcome snapshot
  failure is retried by maintenance and never affects the run.

## 6. Rating and tuning

`rate` gains optional `model_fit`: `too_weak`, `fits` or `stronger_than_needed`.
It rates the choice of model, separately from the verdict on the result. Omitted
means unknown; it is never inferred. Omission on a repeated `rate` preserves the
stored value. It works for automatic and explicit starts, on CLI, MCP and the
socket. The completion notice, start result and `list_agents` already name the
model; the existing rating reminder also mentions `model_fit`.

Operator CLI, no new MCP tools:

- `agent-run selections list [--since] [--limit]`: bounded table without texts.
- `agent-run selections export --output FILE`: JSONL of decisions and outcomes,
  including task text, created with mode 0600 and never overwriting a file.
- `agent-run selections import-examples FILE [--replace]`: JSONL
  `{id, brief, tier}` used as `similar_past_tasks`. Validates everything before
  one atomic change.

Only imported examples feed the classifier. Its own past choices never become
examples automatically, because that would reinforce its mistakes.
