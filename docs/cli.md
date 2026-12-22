# CLI walkthrough

Start the [local broker](setup.md#first-run) before submitting work. Use
`agent-run --help` for command discovery and `agent-run doc` for embedded
operator guidance. Select a different home with the global `--home` flag or
the `AGENT_RUN_HOME` environment variable.

## Submit a read-only review

Before every delegation, read the current routing guide before selecting the
provider, model, effort or profile.

```bash
agent-run delegation-guide
```

Use IDs from the guide in place of the sample values below. The profile must
exist and grant the access the task needs. Omitting `--write` requests a
read-only launch.

```bash
agent-run start --provider my-provider --model my-model --profile my-review \
  --workdir "$PWD" --task "Review this repository and report the two highest-priority findings."
```

Save the agent ID returned in the JSON admission response. Admission records
the job before launching the engine. Check its subsequent status and answer
to see the outcome.

```bash
agent-run agents
agent-run transcript AGENT_ID --follow --format text
agent-run answer AGENT_ID
```

Replace `AGENT_ID` with that ID. Follow mode exits when the execution is
terminal and its journal is drained. Ctrl-C closes the viewer while the
broker continues supervising the worker. Use `--format json` for structured
transcript output.

## Continue or cancel work

```bash
agent-run resume AGENT_ID --task "Investigate the highest-priority finding."
agent-run cancel AGENT_ID
```

Resume creates a new execution under the same stable agent ID. See
[session continuity](session-continuity.md) for native session and role limits.
Use `agent-run steer --help` for steering an active execution.

## Rate results and export model choices

```bash
agent-run rate AGENT_ID accept --model-fit fits
agent-run choices --since 1797000000 --output choices.jsonl
```

`--model-fit` is `too_weak`, `fits` or `stronger_than_needed`. `choices` writes
the stored choices of [delegated starts](delegated-start.md) as JSON Lines,
oldest first. With `--output` the file is created with mode 0600 and an existing
file is never overwritten.

For automated clients, see [transport discovery and batch receipts](api.md)
and [worker completion](worker-completion.md). Use `agent-run cooldowns list`
to inspect provider and account cooldowns and `agent-run cooldowns clear --help`
for an audited operator override after confirmed recovery.
