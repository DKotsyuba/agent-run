# Provider configuration v2

Schema v2 accepts an empty catalog for a fresh installation. Otherwise,
declare each harness referenced by a provider. You can run with only Codex,
Claude Code or OpenCode. Several providers can share one harness. Run validates
all declared settings, but `agent-run doctor` checks executable availability
only for harnesses referenced by providers.

Agent Quota owns quota collection and calculations. The retained provider `limits_source` and
collector settings are legacy migration inputs, not the source of Run's new
quota decisions.
Provider ids are operator-chosen; names such as `codex-plus` and `glm` carry
no built-in subscription or model-intelligence meaning. The orchestrator
selects a configured model id. Profiles, skills, and MCP definitions remain
in their existing canonical role catalogs. Harness settings own native
binary/home, hooks, plugin assets, workspace policy, and unowned native
settings. Account weights and prose recommendations live only in TOML.

`[harnesses.codex].fast_mode = true` forces Fast for every provider/model/account
using Codex, including batch jobs. Omission or `false` preserves explicit
per-request `fast` behavior. Starts capture the effective value once; retries
keep it. Each resume captures the current flag while preserving the parent
role, native session and sealed assets. Turning off the flag stops forcing
Fast for later resumes; an original explicit `fast = true` still applies.
Running harness processes are not reconfigured. Claude Code rejects an enabled
flag. Effective launch flags never alter raw request/replay hashes.

Codex receives `-c service_tier=fast -c features.fast_mode=true`. Fast has higher
subscription usage or credit rates; see [OpenAI Fast mode documentation](https://learn.chatgpt.com/docs/agent-configuration/speed).

### Worker temporary directories

```toml
[worker_temp]
root = "/absolute/path/to/worker-temp"
harnesses = ["codex"] # or ["codex", "claude-code"]
# trusted_owners = ["agent-claude", "alice"] # Local account names
# trusted_groups = ["projects", 1005] # Group names or numeric GIDs
```

Provision the physical root before enabling the setting. Run checks ownership
and write authority at every parent from the filesystem root through the
project directory. The worker UID is trusted by default. System ancestors may
also belong to UID 0. Add other trusted local account names to `trusted_owners`. On Linux, a
writable group is accepted only if its GID is explicitly listed in
`trusted_groups`. Listing a group asserts that every principal that can use
it is trusted, including service credentials granted supplementary groups.
The default list is empty. Named user ACL writers must be trusted.
Unlisted writable groups and world-writable paths are refused. On macOS,
extended ACL allow entries are conservatively refused. Use a root outside the
workdir and existing native writable roots.

The leaf uses the form `<root>/<project>/<agent_id>`. Its creation mode is
`0770`, restricted by the inherited ACL or umask. Run checks effective read,
write and search access without widening the inherited ACL mask. The project
name comes from the nearest Git checkout, or the working directory if none is
found. Unsafe filename characters become underscores. Run checks the recorded
device and inode again before native handoff. Trusted owners can still rename
entries between that check and when the native sandbox resolves the path.

The setting applies to Codex roles with shell access and to Claude Code roles
with shell access (writable roles). A read-only Codex role's native sandbox
grants writes only to the external leaf. Claude Code receives the leaf as an
added directory (`--add-dir`), so its file tools can use it as well as its
shell. Listing `claude-code` in `harnesses` moves Claude workers' temporary
files out of the workdir. Run sets `TMPDIR`, `TMP` and
`TEMP` to the leaf and lists it in the launch brief. An explicit launch `tmpdir`
takes precedence and keeps its usual validation. Omit `[worker_temp]` to keep
the existing behavior. When an enabled harness or role cannot grant the
directory, Run warns and uses its ordinary temp behavior.

Retries and resumes reuse the leaf while live configuration allows the
same root. A withdrawn or changed root falls back to normal temp behavior
and adds a launch warning. A routed worker that cannot read live configuration
also falls back without granting the external leaf.

Run records a creation intent in the agent store before creating a leaf.
It can resume that intent after an interruption and can recreate a missing
leaf. A pre-existing directory requires a matching intent or verified identity.
History retention reconciles unfinished intents and completed records after
the lineage expires. It removes only the leaf, leaving the configured root
and project directory in place. In split-account installations the account
worker performs this cleanup during its normal retention pass.

### Codex worker telemetry

Set `otel` in the existing `[harnesses.codex]` table to export Codex worker
logs to the local Agent Stats receiver.

```toml
[harnesses.codex]
otel = { endpoint = "http://127.0.0.1:4318/v1/logs", protocol = "json", headers_file = "/absolute/path/to/stats-headers" }
```

Use an HTTP URL with a loopback IP in `127.0.0.0/8` or `::1`, and select `json`
or `binary` to match the receiver. Use a trusted local receiver and keep its IP
in the proxy bypass list if the worker environment configures an HTTP proxy.
The header file must be a regular file owned by the service user, mode `0600`,
at most 4096 bytes. Put one header on each line in `name=value` form, such as
`x-stats-token` followed by an equals sign and the receiver token. Config
validation and worker home creation must share a UID. Cross-UID workers start
with telemetry omitted.

Run disables user-prompt logging in the generated `[otel]` section. The Run
configuration and its stored snapshots carry the header file path. Codex
requires literal headers in its exporter settings, so the sealed worker
`config.toml` contains the values and is readable by processes with access to
that worker home. Use a receiver-scoped token. Run redacts header values from
worker output and diagnostics. A new seal reads the current header file.
Existing sealed homes keep their captured settings and token across retries and
resumes. Omit `otel` to keep default Codex behavior. Native settings cannot
override the managed `[otel]` section.

### Provider configuration example

For a Claude Code installation using only the example GLM provider, keep
`schema_version`, `[harnesses.claude-code]` and the `[providers.glm]` section
with its model and binding. Replace the sample endpoint and account details
and omit the optional worker instructions file unless you have one.

```toml
schema_version = 2

[capacity.quota]
socket = "/absolute/path/to/agent-quota.sock"
# expected_service_uid = 1000 # optional; defaults to Run's effective UID

[harnesses.codex]
fast_mode = false # set true to force Fast across this harness
binary = "/usr/local/bin/codex"
home = "/var/lib/agent-run/codex"

[harnesses.claude-code]
binary = "/usr/local/bin/claude"
home = "/var/lib/agent-run/claude"

[providers.codex]
harness = "codex"
connection = { kind = "native" }
auth_family = "openai"
limits_source = "none"
recommendations = ["Use for coding work."]

[[providers.codex.models]]
id = "gpt"
native_model = "gpt"
allowed_params = { effort = ["medium", "high"] }
params = { effort = "medium" } # applied when start omits effort
restrictions = ["web_tools_disabled"]

[[providers.codex.bindings]]
label = "personal"
account = "acct-personal"

[providers.codex-plus]
harness = "codex"
connection = { kind = "native" }
auth_family = "openai"
limits_source = "none"
priority_multiplier = 5.0

[[providers.codex-plus.models]]
id = "gpt"

[[providers.codex-plus.bindings]]
label = "plus"
account = "acct-personal"
priority_multiplier = 2.0
models = ["gpt"]

[providers.glm]
harness = "claude-code"
connection = { kind = "custom", endpoint = "https://gateway.example/api/anthropic", protocol = "messages" }
auth_family = "anthropic"
limits_source = "none"
worker_instructions_file = "/etc/agent-run/glm-worker-rules.md"

[[providers.glm.models]]
id = "glm-5.3"
native_model = "glm-5.3[1m]"

[[providers.glm.bindings]]
label = "work"
account = "acct-glm"
```

Optional `worker_instructions_file` applies to every model on a Claude Code
or OpenCode provider. Set it to the absolute path of an existing Markdown
file. The Run service user must be able to read it, and workers
should have no write access to the file or its parent directories. Each new
launch reads up to 16 KiB of UTF-8 without NUL and appends the text after the
role's system prompt. Run refuses the launch if it cannot read valid content.
Run seals the captured bytes and their SHA-256 with the launch assets, so
resumes use the original text. Omitting the field preserves the original
system prompt.

To give one model its own rules without affecting the provider's other models,
add `[[providers.<id>.worker_instructions]]` entries:

```toml
[[providers.opencode-go.worker_instructions]]
file = "/etc/agent-run/muse-contributor-rules.md"
models = ["muse-spark-1.3-contributor"]

[[providers.opencode-go.worker_instructions]]
file = "/etc/agent-run/opencode-go-shared-rules.md"
```

Each entry names a `file` with the same rules as `worker_instructions_file`
and an optional `models` filter. Without `models`, the entry applies to every
model. `models` must list at least one model ID from the same provider;
another value refuses the configuration when it loads. A worker receives
`worker_instructions_file` first and then each matching entry in declaration
order, separated by blank lines. The joined text can be at most 64 KiB. Run
seals it as one asset, as for a single file, so resumes keep the original
rules after the sources change. Configurations without entries keep their
existing snapshot digests.

`native` preserves the harness's existing login and endpoint. It has no
custom URL or implicit API-key conversion. `custom` requires an explicit
HTTPS endpoint and protocol. Codex accepts `responses`, Claude Code accepts
`messages`, and mapped OpenCode providers accept `openai` or `messages`.
Custom connections use bearer authorization by default. Set
`auth_header = "x_api_key"` for OpenCode Messages gateways and for Claude Code
gateways that require this header. Loopback HTTP
requires `allow_loopback_http = true` inside the
custom connection. Credentials are selected from registered account
references, never embedded in this file; see the [account registry](account-registry.md).
Codex's Responses provider settings
and Claude's Messages gateway environment are materialized by their later
adapter consumer; this config parser does not launch either CLI. See the
[Codex custom-provider configuration](https://learn.chatgpt.com/docs/config-file/config-advanced)
and [Claude gateway configuration](https://code.claude.com/docs/en/llm-gateway-connect)
for the native wire settings.

### Fixed gateway headers

A custom Claude Code connection may send fixed, non-secret HTTP headers with
every request through an optional `headers` table inside `connection`. This
supports gateways that require a request-correlation header, such as OpenCode
Go:

```toml
[providers.opencode-go]
harness = "claude-code"
connection = { kind = "custom", endpoint = "https://opencode.ai/inference/go/anthropic", protocol = "messages", headers = { "x-opencode-session" = "{launch}" } }
auth_family = "anthropic"
limits_source = "none"

[[providers.opencode-go.models]]
id = "example-model"

[[providers.opencode-go.bindings]]
label = "work"
account = "acct-opencode-go"
```

The launch sets `ANTHROPIC_CUSTOM_HEADERS` from the sorted `Name: Value`
lines; when no headers are configured the variable is removed, so a host value
is never inherited. The only substitution is the exact token `{launch}`, replaced
at each launch by a fresh non-secret identifier; any other `{` or `}` is
rejected. Configuration loading fails closed unless:

- the connection is `custom` and the harness is `claude-code` (Codex custom
  headers are unsupported, and `native` connections accept no headers);
- there are at most 8 headers, names are RFC 7230 tokens of at most 64
  characters and unique ignoring case;
- no name is, case-insensitively, `authorization`, `proxy-authorization`,
  `x-api-key`, `cookie`, `host`, `content-length`, `content-type`,
  `transfer-encoding` or `connection`, starts with `anthropic-` or
  `x-stainless-`, or contains `token`, `secret`, `password`, `key`,
  `credential` or `auth`; credentials belong in the account registry;
- each value is non-empty printable ASCII of at most 256 characters, with no
  CR, LF or NUL and no leading or trailing space.

Headers are part of the sealed provider configuration, so changing them
changes its digest; configurations without headers keep their existing digest.

Historical model aliases such as `fable` → `claude-fable-5-1` and
`glm-5.3` → `glm-5.3[1m]` become explicit `native_model` entries when
migrated. Any model-specific hard policy belongs in typed `restrictions`;
the loader does not infer it from a model name. Existing role and request
constraints remain authoritative.

The quota/session handoff is `ProviderConfig::load_if_changed(home, revision)`
for exact-byte SHA reload, `ProviderConfig::resolve_catalog(account_records)`
for registry-checked provider bindings, and `ProviderConfig::snapshot()`
for a secret-free digest and stable ids. A failed reload returns an error;
the caller retains its last valid cached value. Public starts use schema 2;
the v1 `Config` remains only for historical rows, migration inputs, and shared
operator controls. It is not a public runtime launch alias.
The [provider materialization contract](provider-materialization.md) names
the sealed adapter APIs that consume this configuration.
The [one-time migration plan](provider-migration.md) requires explicit
runtime, model, account, and harness mappings before any later apply step.

## Ordered Claude API and subscription accounts

An explicitly ordered Claude provider can use an API credential first and a
separate native Claude Code login next. Register the accounts before adding the
bindings; the configuration contains references, never credential values.

```toml
[providers.claude]
harness = "claude-code"
connection = { kind = "custom", endpoint = "https://api.anthropic.com", protocol = "messages", auth_header = "x_api_key" }
auth_family = "anthropic"
limits_source = "none"
ordered_accounts = true

[[providers.claude.models]]
id = "example-model"

[[providers.claude.bindings]]
label = "api"
account = "acct-api"
priority_multiplier = 2.0

[[providers.claude.bindings]]
label = "subscription"
account = "acct-subscription"
priority_multiplier = 1.0
connection = { kind = "native" }
```

Register the API account with an explicit file/environment/Keychain reference
and the subscription with `named:claude-code:<label>`. The named login is owned
by the Claude worker's OS account. In a shared system service, authenticate in
that worker's private home; the shared broker's home is not the login store.

Ordered bindings use descending `priority_multiplier`, with declaration order
breaking ties. Known exhausted and disabled accounts are still excluded; an
unknown balance does not move a lower-priority account ahead. This initial
mode is limited to Claude custom Messages providers with
`limits_source = "none"`; native is the only binding connection override. An explicitly pinned
account never switches. Existing executions retain their frozen configuration.

A structured Claude billing error on a custom binding, or an authoritative
quota rejection on an ordered binding, temporarily excludes that provider/account
binding for one hour. New automatic executions select the next eligible binding
immediately. The cooldown survives a broker restart and is separate from quota
measurements: a billing error does not establish a zero balance. After one hour,
the normal priority order applies again, subject to any independently known quota.
Admission can release a quota-exhaustion cooldown earlier if Agent Quota has a
fresh observation newer than the cooldown that shows usable plan capacity for
the exact provider, account and model. Run records the observation time in its
release audit and commits it with admission.
An explicitly pinned account is never redirected; while it is cooling down the
request is refused with `binding_cooldown` and the remaining wait in seconds.
Executions already admitted before the failure are not cancelled or retroactively
moved to another account.

The current execution can advance after verified cleanup and history/input proof.
Generic throttling, authentication and network errors do not authorize a switch
or a cooldown. An unresolved tool call or uncertain history stops continuation;
the original task is not resent. See
[session continuity](session-continuity.md) for evidence and limits.

## MCP selection and tool caps

Declare a stdio server once in the shared catalog. `global` is optional and
defaults to false; when true it joins every new run's profile-selected MCPs.
Only selected servers are materialized. Existing running/resumed sessions keep
their frozen selection rather than importing newly configured global servers.

```toml
[mcp.tracker]
transport = "stdio"
command = "/opt/tracker/connect"
env_from = ["TRACKER_TOKEN"]
global = true
allowed_tools = ["get_context", "update_task"]
```

The profile's Markdown TOML front matter supports both forms:

```toml
mcp = ["codegraph", { name = "tracker", allowed_tools = ["get_context"] }]
```

Omitting `allowed_tools` means all tools; an empty list means none. Exact,
case-sensitive names use 1–128 ASCII letters, digits, underscores, hyphens or
dots, with no wildcard patterns. The profile cap intersects the catalog cap,
so it cannot add permissions. Duplicate server selections, duplicate tool names
and unknown fields are rejected. Selected servers retain profile order, followed
by remaining global servers in catalog order. Existing string-only profiles and
historical snapshot digests remain compatible. These controls require schema 2.

| Harness | Enforcement |
|---|---|
| Codex | Generated `mcp_servers.<name>.enabled_tools` is the native allowlist. |
| Claude Code, including GLM | Before each attempt/resume, Agent Run initializes the selected stdio MCP with the launch environment, reads every `tools/list` page, and passes the complement to native `--disallowedTools`. The harness connects directly to the original server. |

Claude discovery has a 15-second per-server and 30-second total budget, plus
bounded process teardown. A missing allowed name, incomplete/malformed catalog,
catalog change during discovery, authentication failure or timeout refuses the
restricted launch. An empty allowlist uses `mcp__server__*` without discovery.
No filter means no discovery. Temporary discovery processes are cleaned on
success, failure and cancellation; captured identities allow crash recovery.

Claude's inversion is a **launch-time catalog snapshot**, not a permanent
positive allowlist: a tool added after discovery or exposed differently to
another client/connection can escape the generated deny list. Use a stable
catalog for the duration of a run. Restricted discovery currently rejects
`${...}` interpolation in command/arguments and native names containing dots
or other unsupported characters instead of guessing Claude's normalization.
Server names containing `__` or ending in `_` are also rejected for ambiguous
native namespace boundaries. Declared `env_from` values remain supported.

The frozen role records each selection's source (`global`, `profile`, `both`)
and effective cap. Start/resume diagnostics summarize these **selected** servers;
they do not assert live availability. Resume refuses newly revoked server/tool
rights and never expands a previous session's frozen cap. Tool filtering is a
harness feature, not operating-system isolation or server-side authorization
against separate connections made with other granted tools.

## Quota service

Configure collection in Agent Quota and point Run to its local socket as shown
above. The required provider `limits_source` field may be `"none"`; that value
does not disable Agent Quota. Retained `exec` collector settings are compatibility and migration
inputs; Run no longer executes them. Previously installed collection jobs
must be migrated separately; old Run history does not feed new selection.
The former `lua` and `codex_appserver` choices are retired.

## Pool chat v1

Set the Agent Pool resident's private Unix socket:

```toml
[pool_chat]
socket = "/absolute/path/to/pool.sock"
```

Run checks that the connected peer has Run's effective UID. Omitting this
section disables chat. Members use their ordinary profiles. Run fetches the
tool catalog at worker MCP startup and caches the first successful fetch for
the attempt. If startup cannot fetch a catalog, tool discovery retries and
reports the Pool error if it still cannot load the schemas.

## OpenCode v2

OpenCode CLI runs as an owned `serve --stdio --port 0` child. Stdin is
its lifetime lease; commands use authenticated loopback HTTP. Each lineage
retains private config/data/cache/state roots and its own native database.
The selected `native_model` must be an explicit `provider/model` reference.

Qualified versions are exactly **2.6.6**, **2.3.0** and **2.0.28**. `/api/info`
must report one of them and the owned child's PID, otherwise the launch refuses
before any session or input. Each release is admitted by its exact number after
its behaviour has been checked; a newer or in-between number is refused. 2.0.28
stays qualified because its protocol and schema were qualified from a source
build and existing seals name it, but it has no official release binary. A
session sealed under one version resumes only under that same version, so a
session written by 2.3.0 does not continue after the binary is upgraded to
2.6.6; see [session continuity](session-continuity.md#opencode-v2-continuation).

2.6.6 differs from 2.3.0 where Run depends on it:

- It loads a directory's configuration in the background and meanwhile lists no
  models, agents or MCP servers. Run waits up to 30 seconds for the admitted
  model and then for the managed agent before it creates the session.
- A role without edit permission is not offered the write tools at all; 2.3.0
  offers them and denies the call.
- A foreground shell command that outlives its timeout moves to the background
  and keeps running; 2.3.0 terminates it. Cleanup of the run still ends the
  whole process tree.
- Shell commands get additional non-interactive variables, such as `PAGER`,
  `GIT_EDITOR` and `GIT_TERMINAL_PROMPT`.

The worker capability never enters the `serve` environment: OpenCode would pass
it to every local MCP server and to its shell tool. It reaches only the worker
MCP, through a private per-attempt context file; see
[private launch variables](provider-materialization.md#private-launch-variables-and-tool-processes).

```toml
[harnesses.opencode]
binary = "/opt/bin/opencode"
home = "/var/lib/agent-run/opencode"

[providers.opencode-zen]
harness = "opencode"
connection = { kind = "native" }
auth_family = "opencode"
limits_source = "none"
[[providers.opencode-zen.models]]
id = "muse-free"
native_model = "opencode/muse-spark-1.3-contributor-free"
[[providers.opencode-zen.bindings]]
label = "public"
account = "acct-opencode-public"
```

Register `acct-opencode-public` with family `opencode` and reference
`native:opencode` for the isolated native public connection. It imports no
host login/database. Zen API keys may instead use an existing environment,
file or Keychain reference; only the selected value reaches child
`OPENCODE_API_KEY`. Without `opencode_provider`, these existing public and
Zen key paths are unchanged. Named native logins are unsupported.

Set `opencode_provider` to opt in to an explicit OpenCode provider, available
with 2.3.0 and 2.6.6.
Every model must declare `native_model = "provider/model"` with that exact
provider ID. Both parts accept ASCII letters, digits, dots, underscores and
hyphens. Bind an enabled account with an environment, private file or Keychain
key reference. Use the existing account ID and auth family to share the same
physical account with a Claude Code binding. If Agent Quota has no usable
observation for this model and account, it reports unknown capacity.

```toml
[providers.glm-oc]
harness = "opencode"
opencode_provider = "zai-coding-plan"
connection = { kind = "native" }
auth_family = "anthropic"
limits_source = "none"
worker_instructions_file = "/etc/agent-run/glm-worker-rules.md"

[[providers.glm-oc.models]]
id = "glm-5.4"
native_model = "zai-coding-plan/glm-5.4"
params = { effort = "high" }
allowed_params = { effort = ["low", "high", "max"] }

[[providers.glm-oc.bindings]]
label = "work"
account = "acct-glm"
```

Here `acct-glm` is the same registered Z.ai subscription used by the Claude
Code example. A request using model `glm-5.4` and effort `high` selects the
OpenCode model's `high` variant, which enables GLM thinking and sends
`reasoning_effort: "high"`. Run verifies the selected variant in the live
model inventory and in the native session. With no requested or configured
effort, OpenCode uses its model default.

For a custom connection, use an explicit endpoint and `protocol = "openai"`
for OpenAI-compatible Chat Completions with bearer authorization, or
`protocol = "messages"` with `auth_header = "x_api_key"` for
Anthropic-compatible Messages. Run sets `options.baseURL` and uses OpenCode's
built-in provider packages. It adds no SDK download at launch.

The sealed configuration contains the provider mapping and a digest of the
model's bound credential references. A changed mapping or reference refuses
resume. Rotating a key at the same reference does not change the seal. Run
reads the reference at launch and puts the value in
`OPENCODE_AGENT_RUN_PROVIDER_API_KEY`. The generated `opencode.json` contains
only the `{env:OPENCODE_AGENT_RUN_PROVIDER_API_KEY}` reference, and Run redacts
the selected value from captured diagnostics and transcript text.

**Owner-accepted credential exposure.** OpenCode (2.3.0 and 2.6.6) inherits the
`serve` environment into its native shell commands and local MCP servers.
Those processes can read the key. Clients authenticated to OpenCode's
loopback provider API can also read the resolved key. A tool that prints the
key can copy it into OpenCode's own state or logs. The owner accepted this
exposure for each explicitly mapped provider, with token revocation as the
fallback.

The managed role supplies exact MCP caps and skill permissions. Native editor
access is scoped to the workdir; read-only shell asks are rejected. These are
tool filters, not an OS filesystem/network sandbox. Explicit finish is required.
Start, cancel, idle steering and same-account explicit resume use the shared
supervisor. Native shell background completion resumes the same parent through
OpenCode's own notification mechanism; native inputs and synthetic notifications
are journaled by stable native IDs. No second background scheduler is added.

Busy detection uses `session.execution.started` plus fresh native idle proof
(awaitIdle, then an empty inbox); 2.3.0 and 2.6.6 emit no `session.status`
events and answer awaitIdle with 204 and no body. Message types and part types
Run does not journal, such as `idle` messages and `reasoning` parts, are skipped. After
a recorded finish whose native pass is still running, and on cancel, Run
interrupts the pass and awaits fresh idle proof for at most 5 seconds before
stopping `serve`, so the session stays settled and can be sealed for resume.

A configured launch-owned Bridge channel may admit a queued input only after
fresh native idle and empty-inbox proof. The original absolute deadline, logical
admission identity and exact input acknowledgement remain binding; admission is
not a claim that the model consumed the input. Busy/gapped evidence cannot certify
idle. One-shot, research and IPC-isolated launches do not receive this channel.
Declared `plugins` (with optional `plugin_options`) are copied into the
generated home and listed in `opencode.json`; see the `plugins` operator page.
Arbitrary hooks, native tuning, Codex workspace roots, restricted research
and output schemas are still refused. Effort requires an explicit provider mapping. Bridge lifecycle plugin projection
and standalone OpenCode root delivery require their separate trusted integration;
other native background/subagent variants are not advertised as qualified. Larger native responses/snapshots retain the
existing bounded transport and transcript limits.

## Managed attempt selector (experimental)

The `managed_attempt_binding` table is absent by default. An explicit table
selects only the named dedicated role when `enabled = true`; ordinary roles
remain ordinary. It requires `role_name`, `pool_server`, `host_id`, and the
lowercase SHA-256 values `pool_executable_sha256` and `bridge_hook_sha256`;
`codex_code_mode_host_sha256` is optional (see Codex Code Mode below).
The selector refuses plugins, skills, non-stdio or unrestricted MCP servers,
unapproved component binaries, non-explicit completion, research and broader
roles. Of the harness hooks, a managed launch receives exactly one: the
`PreToolUse` declaration whose matcher is `mcp__<pool_server>__.*` (the Bridge
hook, pinned by `bridge_hook_sha256`). Hooks with any other matcher, such as a
pool-leader hook, are delivered only to ordinary launches; a missing or
duplicated Pool-matcher hook, or one on another event, refuses the managed
role. While `[memory_brief]` configures a Pull generation, the launch also
receives the harness's `SessionStart` Bridge hook, pinned by the same digest
([memory brief](memory-brief.md#managed-pool-and-research-launches)). The selected Pool command must be the pinned binary with exactly
`mcp --config <absolute-path>` and an explicit safe tool subset; the private
worker surface is limited to `finish` and `health_reply`: the supervisor sets
`AGENT_RUN_WORKER_MANAGED=1` and the worker MCP then serves only those two
tools and registers a completion-only catalog, which is health-capable but
never satisfies Pool enrollment. A managed Codex thread runs with
`environments: []` and therefore requests and verifies no runtime workspace
roots (codex-cli 0.167.0 echoes `runtimeWorkspaceRoots: []`); cwd, the
read-only profile, approval and network stay as admitted. Its MCP status is
re-read until every server is connected or one failed, within 30 seconds,
then verified exactly once. Codex live configuration
and native inventory are checked before input;
their digests and exact bound launch/kernel identity are recorded by the owning
supervisor. This switch does not itself enable a Pool-managed command or claim
native-provider qualification. Do not point it at unreviewed executables.
Worker capability variables remain in the harness environment in this revision;
the managed native role must therefore exclude shell and unsafe subprocess tools.
Keep the managed role restrictions until worker capabilities are scoped to the worker MCP channel.

A selected managed launch also requires the configured Bridge transport plus
`BRIDGE_NATIVE_OWNER_CHANNEL` and `BRIDGE_NATIVE_OWNER_DIRECTORY` in its selected
environment. Run creates a separate per-launch `BRIDGE_NATIVE_OWNER_SOCKET_V2`
address before exec and suppresses the v1 owner socket. The address does not grant
authority: before exact native qualification is durable it returns the definitive
`qualification_pending` refusal without writing model input. Egress currentness
uses the pinned Bridge `run_actor_lookup_v1` and a fresh exact leader check; a
missing or historical actor cannot be substituted by an ingress observation.
Pool can discover `attempt_egress_actor_recovery_v1` and opt into a correlated
negative hint for that exact launch: retry the same key for `awaiting_root_hook`,
request operator/relaunch action for `relaunch_required`, and fail closed for
`unavailable`. The hint never supplies actor authority or a current receipt.

The Pool resident that connects to `<run-home>/attempt.sock` must run under a
service supervisor such as `systemd --user` (a `[Service]` unit of the same
user), not directly from an interactive login. Run verifies the resident's
complete same-UID kernel ancestry up to PID 1, including each ancestor's
environment for a Run launch marker. A non-dumpable ancestor, such as the
per-session `sshd` child of an SSH login or a process that changed
credentials, denies that read; the connection then fails closed as
`peer_not_authorized` before any request is read. Restart the resident through
its unit after upgrading either component. Exact-key enrollment lookup and abort
do not read the Bridge reader credential; a missing or mismatched credential
refuses only Bridge-backed operations with `recovery_required`/`operator`.

`[[managed_attempt_binding.bridge_custody_readers]]` grants effect recovery to
separately configured same-UID Bridge builds. Each entry pins `reader_id`,
`worker_uid`, `executable`, `executable_sha256`, `run_route`, `bridge_route`,
and one or both of `producer_scopes` and `producer_scope_prefixes`. Prefixes
end in `/` and authorize only nonempty descendants with no empty path segments;
all prefixes are non-overlapping and cannot overlap another reader's literal.
Recovery retains each effect's original run and Bridge routes;
repointing a grant cannot retarget an existing effect or tombstone. Disabling the
switch refuses new delivery while configured readers retain exact-key recovery.
Operator-reviewed builds must be actual native components: interpreter names,
scripts and renamed copies of common installed interpreters are refused.
Doctor reports active-currentness, admission, retirement, qualification,
owner-effect and prepared-enrollment headroom, plus the count of permanent
admitted/aborted enrollment keys, without
exposing identities. A prepared enrollment key retains its complete start
request (including task text) only until it is admitted or aborted; that same
transition discards the body while the fingerprint, transport pin and receipt
or tombstone remain permanent and replayable. Only prepared keys count against
the enrollment bound. Pending/resolved currentness entries count against active
capacity only while their exact launch remains owned and active; historical
entries remain immutable and cannot grant authority. Permanent-key compaction
is not yet implemented: a future numbered migration must first prove Pool and
Run recovery settled, commit Bridge namespace retirement, and retain a permanent
rejecting namespace/key fence before removing any detailed records. Unknown
issuer associations require operator reconciliation; neither age nor TTL is a
proof and existing deletion triggers must not be bypassed. Accepted and unknown
owner effects remain recoverable after retirement and cannot be discarded merely
because their namespace was retired. Doctor warns when the permanent owner-effect
ledger reaches 90% of its capacity; it does not silently evict those effects.
Claude Code 2.1.311 emits `system/init` only after its first user input. Before
that input, Run sends bare `initialize` and `mcp_status` control requests and
requires no slash commands and exactly the configured connected MCP servers.
2.1.311 connects MCP servers asynchronously, so `mcp_status` is repeated
within the same 30-second deadline while any server is `pending`.
The declarative agents list is digested; `--tools ""` disables native tools.
MCP status may omit per-server tool inventories. When present, a server's list
is its raw `tools/list` result before deny rules apply: 2.1.311 reports the
whole Pool catalog, including the tools Run denies. A Pool server's list is
accepted when it equals the allowlist or exactly the catalog Run discovered for
this launch, whose digest is recorded in the config digest, which contains the
allowlist, and whose complement is exactly the `--disallowedTools` argument.
Unknown servers, tools outside that catalog, missing allowed tools and a catalog
digest mismatch are refused; the worker server stays exact. Run then checks the
subsequent `system/init` tool list, which 2.1.311 reports after deny rules, as a
mandatory exact tripwire before durable qualification or v2 owner handoff.
Only the `command_lifecycle` acknowledgements of exactly that input and
session, `queued` then `started`, may precede `system/init`.
Mismatch closes stdin and fails the run. The accepted shape per server
(`allowlist`, `catalog` or `omitted`) is bound into the inventory digest and
journaled as `managed_native_drift_v1`.

Managed Codex launches (only) also write `api_key_cyber_access_programs`,
`api_key_model_discovery`, `auth_elicitation`, `goals`, `mcp_connection_sharing`,
`mcp_lazy_stdio_startup`, `mcp_shared_repl_cwd`, `mentions_v2`, `sleep_tool` and
`view_image` as disabled features: codex-cli reports them enabled by default in
`config/read` (the `mcp_*` three from 0.177.1) and 0.167.0 ignores the
historical `tools.view_image`. The `mcp_*` three would share stdio MCP servers
between threads, start them only on first use and start shared ones in the app
server's launch directories; disabled, each thread starts its servers eagerly.
A build that does not know a key ignores it.
`config/read` must report every pinned feature exactly; any other reported
feature is accepted only while false, null or `{enabled = false}`, and
`view_image` must be reported false through `tools.view_image` or
`features.view_image` (at least one, neither true). 0.167.0 lists every hook
event: events other than `PreToolUse`, `PermissionRequest`, `state` and, when
the home carries the memory brief's hook, `SessionStart` are accepted only
with no handler groups. The pinned hook groups must match every configured
field; the echoed handler fields `commandWindows`, `async` and `statusMessage`
are accepted only at `null`, `false` and `null`, and a `matcher` the home does
not set only at `null`. The
accepted feature values and empty hook events are bound into the config digest
and journaled as `managed_native_drift_v1`. Ordinary Codex launches are
unchanged. Actual provider and hook qualification requires a separate native run on the
target host.

Managed Codex launches also write `goals` and `sleep_tool` disabled (they grant
the goal tools and `clock.sleep`) and `tools.experimental_request_user_input`
and `tools.update_plan` as `{enabled = false}`. 0.167.0 reports no value for
these two tool switches, so `config/read` must report each one's origin as the
same `user` layer as `features.hooks`, the Run-generated file.

#### Codex tool names

codex-cli 0.167.0 names an MCP server's tools `mcp__<segment>__<tool>`, where
`<segment>` is the server id with every character outside `[A-Za-z0-9_]`
replaced by `_` (`agent-pool` becomes `agent_pool`). This name is what model
code calls, what `PreToolUse` hooks receive as `tool_name`, and what their
matcher is tested against. For a managed Codex launch Run writes the declared
Bridge matcher `mcp__<pool_server>__.*` as `mcp__<segment>__.*` and verifies the
pinned group carries exactly that matcher; the declaration in this file keeps
the raw id. The selector refuses an id Codex would rewrite further or that is
not uniquely parseable (anything outside ASCII `[A-Za-z0-9_.-]`, longer than
64 bytes, or whose segment is empty, starts or ends with `_` or contains `__`),
a Pool segment equal to the worker's (`agent_run_worker`), and allowed tool
names that are not already `[A-Za-z0-9_]`, start with `_`, or exceed Codex's
128-byte name bound (beyond which it substitutes a hashed name). The
normalized prefix is journaled in `managed_native_drift_v1` as
`pool_tool_prefix` and bound into the config digest. A Bridge that maps the
raw id must accept the normalized name for Codex calls.

#### Codex Code Mode

Every codex-cli 0.167.0 model reports `tool_mode = "code_mode_only"`: MCP tools
reach the model only through Code Mode's `exec`, which runs model-written
JavaScript in a V8 isolate inside the separate `codex-code-mode-host` process
and dispatches its nested tool calls back through Codex's normal tool path,
including `PreToolUse` hooks and approvals. The isolate has no filesystem,
network, process, `console`, WebAssembly or module import; nested calls are
its only effect. Without a host a `code_mode_only` model has no callable tool.

`codex_code_mode_host_sha256` (optional, lowercase SHA-256) enables Code Mode
for managed Codex launches. The host is the one Codex itself spawns: for the
standalone package layout `<package>/bin/codex` beside
`<package>/codex-package.json`, `<package>/codex-resources/codex-code-mode-host`
if it exists, otherwise `<package>/bin/codex-code-mode-host`. The configured
Codex binary may be a link to that `bin/codex`. Selection refuses any other
layout and a host that is a link, not a regular file owned by Run's user or
root, group/world-writable, larger than 256 MiB or not the pinned build; it is
re-verified at every launch and the verified path is journaled as
`code_mode_host`. The digest is a component build pin like the Bridge hook:
each new launch takes the current value. A Codex upgrade replaces the host, so
update the pin with it; until then new managed Codex launches are refused. `agent-run doctor` reports the host
(`managed_codex_code_mode_host`, or `_invalid`) and warns
(`managed_codex_code_mode_unpinned`) when no host is pinned.

With the pin, the generated configuration and the verified `config/read`
report exactly:

```toml
[features.code_mode]
enabled = false
excluded_tool_namespaces = ["clock", "functions"]

[features.code_mode_host]
enabled = true
disable_in_process_fallback = true
```

Every built-in 0.167.0 tool lives in the `functions` namespace (patch, MCP
resources, goals, plan, user input) or `clock`; excluded tools are neither
nested nor directly visible to a `code_mode_only` model. Model code can
therefore call exactly the enabled Pool tools and `finish`/`health_reply`, and
the model sees only `exec` and `wait`. `code_mode.enabled` stays false, so only
a model whose catalog requires Code Mode uses it. Without the pin Code Mode
stays disabled (`code_mode_host = false`, `code_mode = {enabled = false}`).

After `model/list`, Run reads the selected model's `tool_mode` from Codex's
`models_cache.json` in the runtime home. Without an enabled host, a
`code_mode_only` model or an unreadable mode is refused before any thread
starts (`managed Codex model requires Code Mode; pin the Codex code-mode
host`). The mode is journaled as `managed_native_tool_mode_v1` and bound into
the qualification digest. An unrecognized mode is refused.

### Upgrading Bridge

Stop Pool delivery and the Bridge daemon before atomically replacing Bridge's
binary at its pinned path. Start the new Bridge daemon, update Run's transport
executable SHA-256 and any Bridge reader/custody pins, then restart Run. Update
Pool's Bridge pin and run `agent-pool repin` before restarting Pool delivery.
Verify the daemon actually holds the configured socket and runs the new inode;
replacing a file does not upgrade an already running process.

Resume running managed members as new launches under the new configuration.
Bridge transport (socket, executable, build SHA-256 and routes) is delivery
configuration, not execution identity: every new launch, whether a fresh
start, an explicit resume or an account switch, pins the current validated
`managed_attempt_binding.transport` at spawn, while model, provider, account
and role keep their frozen resume snapshot. A system route keeps its
root-approved admission transport. Each launch freezes that pin for its life;
re-pinning Pool or reloading Run never changes an old launch's authority, and
its destination fence refuses once the current transport differs. The same
split applies to managed role selection: a real Bridge or Pool upgrade also
replaces the Bridge `PreToolUse` hook or the Pool frontend, so update
`bridge_hook_sha256`, `pool_executable_sha256` and the resident pins with the
transport. Each new launch verifies the hook and frontend against the current
pins, both when the launch plan is built and when the role is selected, while
the execution identity keeps its admission snapshot. Role semantics stay frozen: the role payload (and so the role
digest Run attests to Pool), harness kind, explicit finish, the selector's
`role_name`, `pool_server` and `host_id`, the `[mcp.<pool_server>]`
declaration including `allowed_tools`, and the harness hook declarations
carrying the Pool matcher (other current harness hooks never reach a managed
launch, so adding or changing them does not refuse a frozen managed role; the
memory brief's hook comes from the frozen configuration). A
resume whose current configuration changes any of these is refused as
`managed role changed since admission` rather than adopting it; start a new
member instead. System routes keep their admission snapshot. Preserve old
delivery keys and resolve their outcomes before retiring the original
namespace. A new launch must not replay an uncertain native effect under a new
key.

Peer executable proof uses the immutable loaded build, without a wall-clock
freshness comparison or installation delay. Run opens `/proc/PID/exe`, requires
its device/inode to equal the configured path, hashes that open file against
the pin, and checks current ownership and non-writable group/other mode. The
open file's `mnt_id` from `/proc/self/fdinfo` is resolved in
`/proc/self/mountinfo`: only ext2/ext3/ext4 (0xEF53), xfs (0x58465342), btrfs
(0x9123683E), and tmpfs (0x01021994) qualify for kernel executable write
exclusion. Missing mount evidence, unknown filesystems, and overlayfs fail
closed; overlay's visible type does not prove its upper filesystem's exclusion.
PID/start-tick incarnation checks remain unchanged. Metadata timestamps and
clock steps confer no authority; current unsafe permissions still refuse.
A stale frozen launch build pin remains `attempt_mismatch/none`, requiring a
correctly pinned relaunch: on the per-launch owner-v2 endpoint, a live
configured Bridge that passes every other proof but runs another build than
the launch pin receives `known_unsent` with reason `attempt_mismatch`, and no
native input is written. Once the launch is qualified, an effect addressed to
that exact attempt is also recorded durably in `owner_effects` as
`known_unsent`/`attempt_mismatch`, and an identical retry replays it. Such a
launch can no longer be woken, but its explicit finish still settles it: a
Codex finish result that arrives after its turn went idle is the observed
receipt. Other peer authentication failures (including an unsupported
filesystem or replaced inode) are `peer_not_authorized/none`.

## Agent Pool leader profiles (Claude Code)

An Agent Pool leader is an ordinary Run launch, not a managed attempt: it
coordinates a pool through a second Pool MCP server, `agent-pool-leader`,
whose calls Bridge gates with its own `PreToolUse` hook. Declare the server
with the leader tool cap, add the leader hook beside the managed Pool hook on
the `claude-code` harness, and select the server from a dedicated profile:

```toml
[mcp.agent-pool-leader]
transport = "stdio"
command = "/path/to/agent-pool"
args = ["mcp", "--config", "/path/to/leader.toml"]
approval_mode = "approve"
allowed_tools = [
  "pool_create", "pool_list", "pool_get", "pool_update", "pool_close",
  "pool_add", "pool_start_agent", "pool_start_batch", "pool_replace",
  "pool_cancel_replacement", "pool_member_update", "pool_remove",
  "pool_release_history", "pool_post", "pool_send_member", "pool_propose",
  "pool_enrollment_get", "pool_enrollment_resolve",
]

[harnesses.claude-code]
# binary, home, ... as before
hooks = [
  # The managed Pool hook (matcher mcp__<pool_server>__.*), unchanged.
  { event = "PreToolUse", command = ["/path/to/bridge-hook", "<channel>", "claude-code"], matcher = "mcp__agent-pool__.*" },
  # The pool-leader hook.
  { event = "PreToolUse", command = ["/path/to/bridge-hook", "<channel>", "claude-code"], matcher = "mcp__agent-pool-leader__.*" },
]
```

The `pool-leader` profile's front matter selects only that server, for example
`mcp = ["agent-pool-leader"]`, and the leader starts with explicit completion
(the default; do not pass `--legacy-completion`). Run then materializes both
hooks into every ordinary Claude Code launch on that harness; each hook fires
only for calls to its own server. A managed attempt still receives no leader
hook (see Managed attempt selector above), so the selector's hook contract
and pins are unchanged.

Leaders are Claude Code only for now. Run rewrites only the managed Pool
matcher to Codex's native tool names (see Codex tool names); an ordinary Codex
launch receives configured matchers verbatim, and Codex names the leader's
tools `mcp__agent_pool_leader__<tool>`, so the hook above would not gate them.
Do not run a pool leader on Codex.


## Task-record export to Agent Stats

The optional `[stats]` section pushes one task record per terminal execution
to Agent Stats ([task-records.md](task-records.md)). It is off by default and
stays off unless `export = true` names a socket:

```toml
[stats]
socket = "/run/agent-stats/read.sock"
export = true
```

`socket` must be an absolute path without parent traversal; `export = true`
requires it. With the exporter enabled, the broker maintenance loop projects
terminal executions (first backfilling every retained execution without a
record), sends up to 20 `record_task` requests per pass about every 15 s, and
backs off from 5 s to 5 min while Stats is unreachable or busy. Stats must
list the broker's UID in `task_writer_uids`. The same switch enables the
unrated reminder in the orchestrator context (at most three agents, once each).
Omitting the section keeps historical configuration snapshot digests.

## Background waits

The optional `[worker_wait]` section tunes how the idle health check treats a
live harness background task and the `wait` worker tool
([idle health](idle-ping.md)):

```toml
[worker_wait]
grace_seconds = 120      # idle time tolerated after a background task finished
max_wait_seconds = 7200  # longest a task or declared wait suppresses the alarm
```

Both default to the values shown; `grace_seconds` is 1–86400 and
`max_wait_seconds` 1–604800. A default section is omitted from snapshots, so
historical configuration digests are unchanged.

## Project memory brief

The optional `[memory_brief]` section controls the compact project memory
brief Run gives each Codex and Claude Code worker at start, at resume and
after a native context compaction ([memory brief](memory-brief.md)):

```toml
[memory_brief]
enabled = true                           # false turns the brief off
budget_bytes = 1800                      # --budget passed to the tool, 128–16384
binary = "/usr/local/bin/agent-memory"   # absolute path
timeout_ms = 2000                        # bound of one invocation, 100–10000
delivery = "run"                         # "run" (legacy direct path) or "bridge"
# pull_generation = 7                    # --pull-gen of the SessionStart Bridge hook
```

`delivery = "bridge"` requires `pull_generation`. With `delivery = "run"` a
generation renders a shadow pull while Run keeps delivering. Either way every
Codex and Claude Code harness needs exactly one plain `SessionStart` Bridge
hook; [Bridge delivery](memory-brief.md#bridge-delivery) has the hook form,
the switch order and the behaviour of existing lineages.

All other values default to those shown. A default section, and `delivery`
and `pull_generation` at their defaults, are omitted from snapshots, so
historical configuration digests are unchanged.

## Process observation

The optional credential-free section has three independent switches. Their
defaults are false.

```toml
[process_observation]
watch_enabled = true
owner_view_enabled = false
file_output_enabled = false
owner_peer_uids = []
```

`watch_enabled` admits new process watches in eligible explicit-finish Codex
executions. The worker catalog is frozen at admission. Current policy can
disable new registrations without discarding existing observations.

`file_output_enabled` permits screened tails for watch notices and the owner
process view. Disable it to suppress further file reads. Eligible files are
worker-owned, single-link regular files under frozen output roots on a
supported local filesystem.

`owner_view_enabled` enables the versioned process view on the Unix socket.
The private endpoint uses its verified same-UID peer. Linux shared and group
endpoints also require the peer UID in `owner_peer_uids`. The list defaults
to empty and accepts up to 256 UIDs. Assigning a socket group grants transport
access. Process observation additionally requires an owner UID.
