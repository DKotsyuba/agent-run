---
name: agent-run
description: Agent Run lets you hand work to other agents (Claude, Codex, GLM, OpenCode models) and get their results back. Use it to delegate a task, run independent tasks in parallel, or continue or stop an agent you started.
---

# Agent Run

Agent Run is your way to delegate. You give it a task, a model and a working
directory; it starts another agent, keeps the work alive until it finishes and
brings the result back to your chat.

## Why use it

- A task is too large for your context, or splits into independent parts that
  can run in parallel.
- A different model fits the job better: cheaper for mechanical work, stronger
  for hard design or diagnosis.
- You want a fresh, independent opinion, for example a review of your change.
- You need work to survive your own session ending or compacting: the agent and
  its result stay available by its ID.

## What you get

- Start one agent or a batch of independent agents.
- The result arrives in your chat when the agent finishes; no polling needed.
- Continue the same agent with a follow-up, send it a correction while it works,
  or cancel it.
- Read its answer or full conversation later by ID.
- Record whether you accepted the result, so model choice improves over time.

## When not to use it

- Several agents must discuss and agree on one result: use Agent Pool.
- You only need to message an existing session: use Agent Bridge.
- You need to know how much provider limit is left: use Agent Quota.
- The step is short or depends tightly on your current context: do it yourself.

## Start here

Read `delegation_guide` before every delegation: it lists the models you may use
right now. Then `start`. Write the task as a complete brief: goal, files, limits,
how to check the result.
