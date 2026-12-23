# Project memory brief

Agent Bridge gives each Codex and Claude Code worker a compact project memory
brief from the Agent Memory producer, so a fresh, resumed or compacted session
starts from the project's recorded facts, decisions and gotchas. Run renders the
hook that asks for it, records the delegation and does nothing else.

A worker receives a brief while `[memory_brief] pull_generation` is set and
`enabled` is true (the default). Without a generation no brief is delivered.
`delivery` has the single value `bridge`, which is also the default; written
out, it requires `pull_generation`, and `"run"` is refused when the configuration
loads.

Earlier releases could fetch the brief themselves and append it to the worker's
input (`delivery = "run"`). That path is gone: a lineage launched with it cannot
be continued, and the refusal asks for a new run that references the previous
agent id. See
[Instructions through Bridge](architecture.md#instructions-through-bridge).

## Bridge delivery

The worker's Bridge `SessionStart` hook pulls the brief from the Agent Memory
producer, and Bridge returns it as hook context. Run never runs the brief tool,
never appends a brief to any input and has no fallback when Bridge, its hook or
Memory fails. `budget_bytes`, `binary` and `timeout_ms` are still accepted and
have no effect; Bridge and the producer own the limits.

Run appends `--pull-gen <pull_generation>` to the harness's `SessionStart`
Bridge hook and to no other hook. Every configured Codex and Claude Code
harness must have exactly one `SessionStart` hook of this form, without a
matcher:

```toml
[[harnesses.codex.hooks]]
event = "SessionStart"
command = ["/opt/agent-bridge/current/bin/bridge-hook", "<channel socket>", "codex"]
```

Before each start or resume of a Bridge lineage the supervisor checks that the
hook binary supports `--pull-gen` (Agent Bridge 0.11.0 or newer). An older
hook silently ignores the option, so the launch is refused with a clear error
instead of running without a brief.

Both harnesses fire `SessionStart` for a start, a resume and a compaction and
put its context before the next model request. After a compaction in the middle
of a turn the brief is therefore back in that same turn.

A new generation must be in Bridge's deliver list; a generation Bridge does not
know, or knows only as shadow, delivers nothing, and Run cannot see which list a
generation is on.

The generation and the rendered hook are frozen with the lineage's provider
configuration and native home. Resumes and automatic continuations keep them
after the current configuration changes. Releases up to 0.40.0 know neither
`delivery` nor `pull_generation`. Admission therefore keeps both out of the
stored launch identity, in one `memory_brief_setting` event, so those releases
still read such executions. They refuse a configuration file that contains either
key, and they refuse to start a continuation of a lineage launched with either
(`provider configuration changed since admission`): its sealed home names a
configuration they cannot express.

### Managed Pool and research launches

Managed Pool launches and research roles drop the operator's harness hooks.
Whenever a generation is configured, their homes keep one
exception: this `SessionStart` Bridge hook. Nothing else changes for them: no
other hook, plugin or tool. A managed launch requires the hook binary to match
`bridge_hook_sha256`; a Codex research launch also requires the native
`hooks/list` to show no other active hook before its thread starts (see
[research permissions](research-permissions.md#supported-harness-and-native-enforcement)).

The hook registers the session with Bridge, and Bridge may answer with items
of every Pull producer configured for that generation, not only Memory. The
session gets no Bridge tool and no hook that proves a caller, so it cannot
send messages. A research session has no inbound message route either: Claude
Code opens no inbox under `--restricted`, and a Linux Codex research home has
no socket or owner Bridge could use. On other platforms Bridge can queue
messages into a registered Codex thread, so there Codex research homes never
carry the hook, and a configured generation refuses the launch.

A launch that would get no brief because it lacks a usable hook is refused
before its engine starts. `enabled = false` turns the brief off for every
launch. OpenCode workers receive no brief.

Managed homes render this hook with a 10 second timeout, so that a hanging
hook ends inside the 30 second managed preflight, MCP servers included. Other
hooks, and this hook in ordinary and research homes, keep 600 seconds.

### A hook that does not run

A hook that is rendered but does not do its part is recorded as a
`memory_brief_v1` event with outcome `failed`; the worker continues and the
brief is not delivered another way. Two cases are detected:

- `hook_failed`, managed Claude launches: the `SessionStart` hook exited
  non-zero or reported an outcome other than `success`, sent no hook frame, or
  started without a response. A response that follows `system/init` decides
  the outcome; one still missing when the run ends is a failure. The event is
  also recorded when the launch is refused while the hook is unanswered. Before
  `system/init`, a second hook or a response that does not match the started
  one refuses the launch. Later hooks, such as the one after a compaction, are
  expected: a failed response is recorded with trigger `compaction` (or the
  launch's own trigger), and one that never responds is not detected.
- `hooks_disabled`, ordinary Codex workers: the effective native configuration,
  for example the checkout's `.codex/config.toml`, turns `features.hooks` off.
  Every ordinary home that carries the hook is checked, with or without
  plugins.

Other launch kinds do not report a failed hook.

## Events and configuration

Each decision is a `memory_brief_v1` event:

```json
{"version":1,"delivery":"bridge","trigger":"resume","outcome":"delegated","bytes":0,"pull_generation":8}
{"version":1,"delivery":"bridge","trigger":"start","outcome":"failed","bytes":0,"reason":"hook_failed","pull_generation":8}
{"version":1,"delivery":"bridge","trigger":"start","outcome":"skipped","bytes":0,"reason":"disabled"}
```

`trigger` is `start`, `resume` or `compaction`, and `pull_generation` appears when
one is rendered. `delegated` says that Run left the brief to Bridge, not that
Bridge delivered it; the delivery evidence is Bridge's `pull_result` log. Events
of earlier releases also carry `"delivery":"run"`, other outcomes and a digest.
The brief text is never stored. Configuration is the `[memory_brief]` section of
[provider configuration](provider-config-v2.md#project-memory-brief); it is
omitted from snapshots at its defaults. Legacy schema-1 launches and OpenCode
workers receive no brief.
