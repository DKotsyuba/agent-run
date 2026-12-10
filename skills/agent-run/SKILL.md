---
name: agent-run
description: Agent Run is the supervisor that starts, resumes, steers and cancels Codex, Claude Code, GLM and OpenCode child agents as durable jobs with verified outcomes. Use it to delegate work to another agent or inspect an agent's run.
---

# Agent Run

## What it is

A Rust supervisor for coding agents (Codex, Claude Code, GLM, OpenCode). A resident broker
accepts work, stores it durably in SQLite and runs each child agent as an
asynchronous job. The same tool surface is available through the CLI, an MCP
stdio server and a local Unix-socket JSON-RPC API.

## What it lets an agent do

- Start one agent or an atomic batch of independent agents, each with a chosen
  provider, model, effort and profile, and get stable IDs back.
- Follow a job: status, list, live or historical transcript, the final answer
  (large answers are retrievable in verified chunks), and the exact initial task.
- Resume an earlier agent with a follow-up, steer a running one, or cancel it.
- Ask for routing advice before delegating (`delegation_guide`) and for
  provider/model quota windows and standing (`limits`).
- Read built-in operator documentation (`doc`) and product capabilities.
- Retain a lineage's history with a pin so later services can still read it.
- Record a verdict on a finished result (`rate`) so model choice can learn from outcomes.

## Problems it solves

- Delegated work survives restarts: admission is durable and precedes execution.
- "Process exited" is not treated as success: a successful outcome needs answer
  proof, completion evidence and verified cleanup.
- Choosing provider, model and effort is guided rather than guessed.
- Each child gets a generated runtime home with only declared auth, tools,
  skills, hooks and policy, and processes are signalled only after identity checks.
- Completion can be delivered to the bound chat instead of requiring polling.

## Boundaries

- Run starts and manages individual agents. Persistent groups working toward one
  agreed result belong to Agent Pool; Run only supplies the execution underneath.
- It does not deliver messages between sessions (Agent Bridge) or collect and
  forecast provider quota (Agent Quota; Run reads its snapshots and treats quota
  as unknown if Quota is unavailable).
- It does not keep project memory (Agent Memory archives finished Run reports).
- The `agent-run-tui` observer is read-only; the family dashboard is Agent Hub.

## How to reach it

MCP server `agent-run` (proxy over the resident broker) or the `agent-run` CLI.
Read the `delegation_guide` before every delegation. Live details live in the MCP
tool descriptions, `agent-run doc <topic>` (config, completion, troubleshoot and
more), the `delegation_guide` and agent-memory notes — not here.
