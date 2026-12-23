# Runtime contract

Agent-run gives every child the host PATH, language toolchains, SDK variables,
locale, and ordinary build environment. It changes only the runtime HOME/config
locations and credentials explicitly selected for that runtime or one of its MCP
servers. Claude accounts with a native credential reference preserve host
`HOME` and intentionally do not set `CLAUDE_CONFIG_DIR`; named account references
use an isolated `HOME` and an explicit account-private `CLAUDE_CONFIG_DIR`.
Credential-shaped ambient variables not selected by that contract
are omitted. Exported ``RUSTUP_HOME`` and ``CARGO_HOME`` remain authoritative;
when unset, existing `.rustup` and `.cargo` directories beneath the original
host ``HOME`` are forwarded before the child ``HOME`` is isolated. Agent-run
does not create these directories or provision or probe Python, Node, or Rust
during start.

Codex filters the environment of stdio MCP servers separately from its own
environment. Generated user MCP entries explicitly forward the resolved
`RUSTUP_HOME` and `CARGO_HOME` names so compiler-backed tools use the existing
toolchain and package cache. Values and credentials are not written into the
generated configuration. The internal worker channel retains only its
attempt-specific environment declaration.

Each runtime gets generated lightweight configuration so subagents see only the
skills and MCP servers selected by their role. The generated directory is
configuration separation, not an OS security boundary.

On macOS, Agent Run attempts an APFS copy-on-write clone for selected regular
plugin and skill snapshot files. Each run still has its own file inode, private
directory, account binding, role/MCP configuration, native history, and snapshot
manifest. The clone is published only after its bytes match the captured source
and its mode is restored. Source files with other extended attributes or file
flags, changed bytes, or unsupported filesystems use the existing byte writer.
Historical snapshot/index formats and resume verification are unchanged.
Generated Codex homes disable remote catalog discovery with
`features.remote_plugin = false`; declared local plugins remain enabled.
The harness can still materialize account-installed plugin packages inside
its own `CODEX_HOME`. After a successful independent Codex run and verified
process cleanup, Agent Run attempts to reuse identical plugin-cache blocks
from a completed original run of the same account. It compares bytes before
atomic replacement and preserves the destination's mode, ACL and timestamps.
Personal managed plugins, generated configuration, credentials and native
session history are excluded. Resumed homes are not rewritten by this pass.

Cache reuse examines at most 32 recent account attempts and walks at most
4,096 entries / 128 MiB for two seconds (16 MiB per file, eight directory
levels). Unsupported filesystems, metadata, differing versions, missing files
and incomplete scans leave the remaining files independent. Cache errors do
not change the run's completion verdict. Each clone owns its inode, so ordinary
reference-aware retention can remove either run without invalidating the
other; there is no shared cache directory to retain or garbage-collect.
Reconstructible cache replacements use atomic rename without forcing a disk
flush for each file; a sealed snapshot is durable before its digest is recorded.
APFS clones reduce physical blocks for unchanged files, while per-directory
logical sizes can still count each clone. The `runtime_cache_reuse` event
reports examined files and cloned logical bytes, not physical savings.

Current schema-2 configuration separates `[harnesses.<id>]` launch settings
from `[providers.<id>]` models, connections and account bindings. Historical
schema-1 `runtimes.*`, singular `workspace_root` and `default_account` fields
are not accepted in fresh schema-2 configuration.

Codex write roles normally receive only their assigned workdir. An explicit
`harnesses.codex.workspace_roots` array replaces that scope with operator-authorized
project trees after agent-run proves the workdir is contained by at least one of
them; read-only roles ignore the setting. A write role admitted under one
configured root receives the full configured Projects root set, not only the
tree containing its workdir. MCP declarations preserve native approval modes, and
only servers explicitly set to `approve` receive the generated narrow
PermissionRequest allow hook. Unknown tools and every shell call retain normal
Codex review. The generated profile grants its isolated uv, Cargo, npm, pip, and
Go cache directories write access so normal tests stay sandboxed instead of
requesting a boundary escalation, while the generated auth bridge is denied to
shell tools. A declared DCG `PreToolUse` hook is an additional deny-only layer.

When the host's `/etc/codex/requirements.toml` defines `Projects`, write roles
with configured workspace roots select it, including network roles when
`workspace_network` explicitly permits network. Managed read-only roles select
`:read-only`; managed write roles without configured roots select `:workspace`
and cannot request network. Agent-run sends the native `permissions` selector
and verifies the active profile, roots and network echo before the first turn.
Every configured `workspace_roots` entry must be explicitly granted by that
managed profile and `workspace_network` must agree with it. Agent-run verifies its effective
write roots and uses its granted uv, npm, pip, and Go cache locations; existing
host `CARGO_HOME` forwarding remains unchanged. A mismatched policy fails the
launch rather than silently changing its scope. Without a managed definition,
write roles with configured roots and no network role grant use the generated
`Projects` profile; remaining grants use the explicit sandbox request. Desktop
and phone Remote on the same host can use that same definition. This behavior does not
select Full Access or relax a read-only role.

## Canonical roles

`[profiles].directory` contains one Markdown file per role. A revisioned role is
complete and must declare every field:

```markdown
+++
revision = "1"
write = false
network = false
allow_external_read_roots = true
skills = ["code-reading", "document-code"]
mcp = ["codegraph"]
required_constraints = []
+++
Review the assigned revision and report actionable defects.
```

`[skills].directory` names the single shared skill catalog. MCP definitions
remain in `[mcp.<name>]`. Missing role assets fail before admission. A canonical
role selects its skills and MCP servers; legacy per-runtime lists belong only
to historical schema-1 compatibility profiles.

A catalog entry such as `<skills-directory>/code-reading` may be an absolute or
relative symlink to a skill directory outside the catalog. Agent Run resolves
that declared directory and seals its regular files into the run snapshot; the
runtime does not keep a live link to the source. Editing, retargeting or removing
the catalog link does not change an existing run or its resume snapshot. Broken,
cyclic and non-directory targets fail explicitly. Links and special files inside
a skill remain rejected; runtime destination link protections are unchanged.

## Accounts

Omitting `account` requests automatic allocation among the provider's eligible
registered accounts. An explicit provider-local label pins that account and
disables failover. The selected account's credential reference determines
whether native global or named credential state is used. Codex can replace an
unavailable automatic account during resume and can switch after verified
in-flight quota exhaustion; Claude Code continuation retains its original
account. Credential bytes remain in process memory or their native credential
store; frozen authority and attempt records retain nonsecret identities and
references. See [provider-contract.md](provider-contract.md).

## Native settings

`harnesses.<id>.native_settings` declares tuning values merged into the
generated native preference file (Codex `config.toml` or Claude Code
`settings.json`). Values are strict
scalar/array/table types; TOML has no null and dates, non-finite floats, and
non-string map keys are rejected. Codex's packaged extended-context defaults
(1,000,000-token window, 780,000-token total compaction) remain the baseline;
declared keys override them, omitted keys keep them.

Ownership is explicit: agent-run controls task model/effort, auth/provider
routing, home/cwd, MCP/tools/skills/plugins, hook trust, sandbox/permissions/
reviewer, and protocol/output mode. `native_settings` cannot override or
disable any of these. Known control surfaces — including Codex
`model_providers`/`openai_base_url`/`approvals_reviewer`/`notify`/`features`,
and Claude `apiKeyHelper`/`statusLine`/credential helpers/hook disablement —
fail closed with the generic validation error
`native setting is reserved or has an invalid key`; it does not echo the key.
Accepting an unreserved unknown key is convenience tuning, not
a guarantee that every upstream key is safe to relax.

Changes flow through scoped runtime copies and config snapshots: the snapshot
records the declared settings verbatim — auth and credential sources are never
resolved, but the tree is persisted, so secret values must not be placed in it —
and changed options change snapshot identity for the next fresh start. A
continuation verifies and reuses its frozen files instead of importing edited
settings. Running sessions are unaffected by configuration edits.

## Readiness

`agent-run doctor` checks runtime executables, role syntax, the shared skill
catalog, and selected MCP definitions outside the start path. It does not gate a
launch on repeated language-toolchain subprocesses or require a pre-generated
runtime home.

## Worker launch scope

`start` and each `start_batch` job accept `write_roots`, `needs_git_commit`,
`sockets` and `tmpdir`. Extra write roots, commit permission, sockets, and
a temporary-directory override are optional. Existing `workdir`,
`read_roots`, `write` and role policy still
determine the workspace and native grants. The extra paths are requirements
within those grants. Configure approved Codex `workspace_roots` on the broker
and in a managed Projects policy if the worker needs another writable location.
Each scope list accepts up to 16 absolute paths. The CLI supports
`--write-root`, `--needs-git-commit`, `--socket` and `--tmpdir`.

`resume` keeps the frozen workdir and grants. Omitted scope fields inherit
the parent's values. An explicit empty `write_roots` or `sockets` list, or
`needs_git_commit: false`, clears that requirement. An explicit `tmpdir`
replaces the inherited directory. Existing idempotent receipts can be replayed
after paths disappear.

Before admission the broker checks directory access as the execution UID,
including supplementary groups and ACLs. In shared-service mode the
authenticated account-owned launcher runs the filesystem and local socket
probes. Broker validation also needs search access to canonicalize the workdir
and read roots. The shared worker checks grant containment before opening
requested paths, uses physical paths, and returns path-free refusals. The
authenticated scope request has a 256 KiB frame budget and carries only the
write roots relevant to its paths. Other launcher frames retain their 4 KiB
budget. Requested sockets must be inside the workspace or an authorized
read/write root, accept an empty connection by the worker UID, and be allowed
by the native shell/network grant. Linux connects to the checked socket inode
through `/proc/self/fd`. macOS requires protected socket parents.

A commit requirement checks the linked-worktree Git directories, the initial
object and ref write paths, and the directory for `index.lock`. Codex can
protect `.git` and its resolved target even within a workspace grant. A
passing preflight covers the necessary paths it observed. Git config, hooks,
reflogs, existing object shards, and later changes can still prevent a commit.
The supervisor repeats the checks at launch.

Direct launches run as the caller's UID. Writable roles create
`<workdir>/.scratch` (mkdir mode `0770`, subject to umask) and default to a
per-agent leaf `<workdir>/.scratch/<agent_id>` (same mode). Every execution
of one agent, resumes included, shares the leaf; concurrent agents in one
workdir never share one. Run adds `/.scratch/` to an existing writable local
Git `info/exclude` where possible. Linked metadata outside the workdir stays
with its owner. A scratch conflict is advisory; when the leaf cannot be
prepared (for example an unrecorded directory already uses its name) the
launch warns and uses the shared `.scratch`, which Run does not clean up.
Direct read-only roles retain their native temp environment.

Run records the leaf's creation intent, device and inode in the agent's
private directory before and after creating it. The filesystem retention pass
(hourly) removes the leaf once every execution of the agent is terminal with
released ownership and confirmed cleanup and one hour has passed since the
last finish, so files reported as artifacts under `TMPDIR` stay readable
for that hour. It reopens the leaf without following links, checks the
recorded identity and owner, never crosses a mount, restores owner access on
read-only subdirectories, and drains only that tree; a name now holding a
symlink or another directory is left alone and the record is dropped. A
launch preparing the leaf holds a lineage lock that defers removal. A resume
after removal recreates an empty leaf. `.scratch` itself is removed only when
a launch of the same agent created it and it is empty. History retention
reconciles any remaining record before it removes the agent tree.

Shared-service launches default to a worker-owned `0700` directory at
`<worker-private-home>/.agent-run-tmp-<run-id>`. The worker opens each
ancestor without following links, needs only search access on ancestors, and
verifies who can rename their entries.
An explicit task `tmpdir` must be writable and inside the native grant.
For a shared worker it becomes the base for the same private per-run leaf
and must pass the same ancestor checks. Each run creates its own entry directly
in the base, so workers can share a protected sticky base.

Run leaves shared-service and explicit `tmpdir` directories with the worker
account after exit. Their contents
come from the native harness and may be arbitrarily large. The terminal path
avoids recursive cleanup work, and crash recovery lacks a durable cleanup
record for these paths, including explicit bases. The host can apply retention
after verifying that no worker for the corresponding run is using the leaf.

An explicit task `tmpdir` overrides all three temp variables. Otherwise each
trusted developer environment setting overrides only its own variable. The
launch brief reports the effective source for `TMPDIR`, `TMP`, and `TEMP`.

When an eligible short protected directory is available, Run exposes it as
`AGENT_RUN_TEST_SOCKET_TMP`. It can be provisioned by the host and passed
in the worker service environment. Linux operator-socket tests require
non-writable, searchable ancestors without access ACLs, as described in
[Releasing](releasing.md). If those conditions cannot be met, direct admission
or the shared worker's launch brief can include an advisory warning. New starts and resumes return optional
`warnings`, and new batches key optional warnings by agent ID. Warnings
are advisory responses and do not change durable replay receipts.


## Process completion wakes

A process watch records an exact attempt and kernel incarnation. The broker
settles an observed exit and queues its opaque wake reference in one transaction
when the exact delivery attempt remains eligible. The native supervisor claims
the reference at an idle boundary, checks attempt and cancellation fences again
before input, and renders up to 4096 UTF-8 bytes of untrusted process data.
A pending command survives broker restart. A claim with uncertain native
input is retained as delivery evidence and never replays automatically.
Watch observations and optional markers confer no execution-success evidence.
