# config

Schema 2 separates native harnesses, named providers and global accounts.
Configuration contains nonsecret references, never token values. Register each
account before using its id in a provider binding. Declare only the harnesses
your providers use. For example, the Codex provider below needs only Codex.

Agent executions have no wall-clock limit. Start and resume accept no lifetime
parameter; continuations may be resumed repeatedly. Cancellation, native completion
and failure retain their usual lifecycle and cleanup proof requirements. The four
retired core lifetime/warning keys are rejected in live configuration. Historical
requests and snapshots remain readable after the schema-28 upgrade. Collector,
service and transport operation timeouts remain separate.

`[core] provider_error_early_stop = 3` stops an attempt after that many
identical consecutive provider server errors reported by Claude Code instead
of waiting out its retry loop; 0 disables, at most 100.

`[memory_brief]` (`enabled = true`, `budget_bytes = 1800`,
`binary = "/usr/local/bin/agent-memory"`, `timeout_ms = 2000`) appends the
`agent-memory brief` output to a worker's initial input at start and resume,
and to its next steering or wake turn after a native compaction. A failed,
slow or empty brief is skipped and never fails the run; each decision is a
content-free `memory_brief_v1` event. This direct path (`delivery = "run"`) is
legacy. `delivery = "bridge"` with `pull_generation = <deliver generation>`
leaves the brief to the `SessionStart` Bridge hook: Run only adds `--pull-gen`,
refuses a hook older than Agent Bridge 0.11.0 and never falls back. The choice
is frozen per lineage.

`[delivery.bridge] worker_input = "direct"` is the default: the supervisor
writes `steer` and other instructions to the harness itself. With `"bridge"`,
Agent Bridge delivers them. It needs `observation_token_file`; `[memory_brief]
delivery = "bridge"` or `enabled = false`; a Bridge release that writes into a
running turn, with grants for urgent publication, delivery scopes, 64 KiB
messages to an address and every `agent-run.*` instruction kind; and, per
harness, the native owner settings and the `bridge-hook` or OpenCode plugin.
Run `agent-run doctor` after selecting it. Launches without an owner socket
stay direct: runs without an explicit finish, research-only and IPC-isolated
roles and managed attempts. While such Bridge workers run and Bridge does not
answer, `restart` refuses to begin; `restart --force` restarts anyway and
interrupts them without a warning. A changed value applies to new launches
only. An older Run release refuses a configuration that contains the key, so
remove it before a rollback.

```toml
schema_version = 2
[harnesses.codex]
fast_mode = false # set true to force Fast across this harness
binary = "/absolute/path/to/codex"
home = "/absolute/path/to/agent-run/codex"

[providers.codex]
harness = "codex"
connection = { kind = "native" }
auth_family = "openai"
limits_source = "none"
[[providers.codex.models]]
id = "gpt-6.1-sol"
[[providers.codex.bindings]]
label = "main"
account = "acct-codex-native"
```

Set `[worker_temp]` with `root = "/absolute/path/to/worker-temp"` and
`harnesses = ["codex"]` to use an external per-agent temporary
directory.
Provision the physical root with worker write access. Use
`trusted_owners` for additional trusted local accounts. Listing a group in
`trusted_groups` asserts that every principal able to use it is trusted,
including services with supplementary group credentials. Run gives shell-capable read-only Codex roles write access to
their leaf, adds the leaf to writable Claude Code roles with `--add-dir`,
exports `TMPDIR`, `TMP` and `TEMP`, and keeps the leaf for resumes
until history retention. A caller's explicit `tmpdir` takes precedence.

Without `[worker_temp]` (or for a harness not listed in it), writable direct
launches use a per-agent leaf `<workdir>/.scratch/<agent_id>`. Run removes
that leaf in its hourly retention pass once every execution of the agent is
terminal with confirmed cleanup and one hour has passed since the last
finish, and removes an empty `.scratch` it created. Copy reported artifacts
from the leaf within that hour. A resume recreates an empty leaf.
See `docs/provider-config-v2.md` for permissions and fallback behavior.

For a Claude custom Messages provider with `limits_source = "none"`,
`ordered_accounts = true` orders bindings by descending
`priority_multiplier` (declaration order breaks ties). A binding may select a
separate native Claude login with `connection = { kind = "native" }` and a
registered `named:claude-code:<label>` account. Billing failure on a custom
binding or an authoritative quota rejection can continue the verified session
on the next binding; pinned runs never switch. Billing is not proof of a zero
balance, and without usable Quota data each new task tries the first eligible
binding again. An unproven input, unfinished tool or unconfirmed cleanup stops the
handoff. See `docs/provider-config-v2.md` for the complete example.

A Claude Code or OpenCode provider can append operator rules to the worker
system prompt. `worker_instructions_file = "/absolute/rules.md"` applies to
every model of the provider. Each `[[providers.<id>.worker_instructions]]`
entry adds another `file`, limited to the provider's listed `models` when that
optional filter is present. Matching files follow the plain file in
declaration order. Every file must be readable, absolute and at most 16 KiB.
A filter naming an unknown model refuses the configuration. Run seals the
joined text with the launch, so resumes keep the original rules.

Agent Quota owns collection and quota calculations. Configure its service
separately, then set `capacity.quota.socket` to its absolute Unix socket path.
An optional `capacity.quota.expected_service_uid` specifies the trusted service
UID; when absent, Run expects its own effective UID. A missing or unavailable
service leaves quota unknown and does not block a launch. Run does not send
native quota failures back to Quota.

Older collector settings remain as migration inputs, but Run does not execute
them. Previously installed collection jobs require a separate migration to
Agent Quota; they do not supply the new Run selection path.

Canonical Markdown profiles select skills, MCP servers, permissions and required
constraints. Entries in `[skills].directory` may be directory symlinks to shared
skills elsewhere. Absolute and relative links are resolved into immutable run
snapshots, so later source or link changes do not affect resume. Broken links,
cycles, non-directory targets and links inside skill contents are rejected.

Shared `[mcp.<name>]` declarations contain a transport, command,
arguments and optional environment names. In schema 2, `global = true` selects
a server for all new runs. `allowed_tools = ["read"]` limits its tools; omit
the field for all tools or use `[]` for none. Profiles accept both server names
and `{ name = "server", allowed_tools = ["read"] }` entries; their lists only
narrow the catalog cap. See [MCP controls](../../docs/provider-config-v2.md#mcp-selection-and-tool-caps)
for native harness limits. Harnesses
own native settings, hooks, plugins and workspace roots. Provider models carry
explicit native aliases, effort settings, recommendations and restrictions.

`harnesses.codex.fast_mode = true` forces Fast for every Codex provider/model,
without a per-call flag. Default false keeps explicit `fast`.
Resume reads the current flag; retries keep the admitted effective mode. Running
processes do not change. Other harnesses reject true; reasoning effort is separate.
Fast uses subscription limits/credits at higher rates.

Use `harnesses.codex.otel` to send worker logs to a local Agent Stats receiver.
Set an HTTP loopback endpoint, `json` or `binary`, and an absolute path to a
service-owned `0600` headers file. Run disables user-prompt logging. The
private worker config contains the literal headers required by Codex, which
stay frozen with that home. See the [Codex telemetry configuration](../../docs/provider-config-v2.md#codex-worker-telemetry).

Tune an existing harness without overriding managed permissions:

```toml
[harnesses.codex.native_settings]
model_context_window = 500000
model_auto_compact_token_limit = 400000
```

Managed controls such as provider routing, credentials, sandbox and MCP selection
cannot be overridden through native settings. Workspace roots and network grants
remain explicit; read-only roles do not inherit write access. A write role under
one authorized root receives the configured root set. `workspace_network = true`
requires workspace roots and retains the harness's normal approval policy.

The broker checks configuration every 60 seconds and at request boundaries.
Invalid revisions retain the last valid configuration. Existing runs keep their
frozen settings; new runs receive the validated revision. Agent Quota owns quota
collection; see its operator documentation to configure collection. Use
Agent Quota (for example `agent-quota limits`) to inspect available quota and
its completeness marker. The delegation guide can flag an eligible Codex
paid-credit fallback.
The old `agent-run capacity collect` and `capacity launchd` commands are no
longer available. Existing scheduled jobs are not changed automatically;
moving a macOS launchd job requires a separate migration.
