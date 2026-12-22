# MCP contract and presentation

The operator `agent-run` and private `agent-run-worker` servers advertise the
Cargo product version. It is independent of rmcp 3.4.0, the negotiated MCP
protocol, state schema 27, and family response profile `rust-minijinja-v1/0.1.0`.
Tool names, resident execution, stable agent IDs and worker capabilities keep
their existing contracts. The worker registration namespace remains
`agent_run_worker`; only the supervisor supplies its attempt context.

## Discovery and registration

`assets/tools.json` and `assets/worker_tools.json` are the schema-first
authorities, parsed by the domain registries. The same definitions drive live
MCP and `cargo xtask contract export|check`; current snapshots are
`schemas/tools.json` and `schemas/worker-tools.json`. Check compares complete
bytes, including descriptions and annotations. Historical Python fixtures stay
unchanged and tests account explicitly for the reviewed compatibility deltas.

Read tools declare read-only hints. Start/resume do not claim unconditional
idempotency: use the same nonempty request_id and unchanged arguments for an
identical retry. Steer is additive: the same request_id and text return the first
command's current receipt, and calls without one enqueue additional commands.
Steer returns once the command is stored, not once the worker has it. The
receipt's `route` names who delivers it; repeating the same request_id reads the
outcome, and `accepted:null` means the worker may have received the text.
Cancel is destructive and is not declared unconditionally idempotent.
Worker reports require a request key scoped to their immutable run context.
Hints are descriptive, never authorization.

`schemas/mcp-registration.json` is host-neutral metadata: actual commands,
server/registration names, protocol/version data and environment names only.
Null startup/tool timeout fields mean no universal server deadline is promised;
hosts choose observation deadlines and the broker has route-specific deadlines.
Cancellation abandons the MCP wait while admitted work continues. No Crew API,
host registration or host qualification is implied by this descriptor.

Unknown tool names return MCP invalid-params (-32602). Malformed supported
requests erased into the SDK's custom-method route also return invalid-params;
unknown protocol methods return method-not-found (-32601). Expected input and
business failures remain tool results with isError=true. SDK framing and
negotiation remain authoritative. The transport retains one bounded complete
input frame before handing it to the SDK and limits the encoded JSON-RPC request
ID to 1024 bytes. Oversized IDs are refused before business dispatch or admission;
normal numeric/string IDs and the existing full-frame body limit are retained.

Modern `2026-07-28` discovery uses per-request metadata and `server/discover`
without a legacy initialize. Catalog replies explicitly include `ttlMs=60000`
and `cacheScope=private`; legacy replies omit those hints. The declared protocol
revisions are recorded independently of host qualification in `family.toml`.

## Presentation policy

`start_batch` returns the durable receipt and replay flag in
`structuredContent` with one line per admitted job. Each line names its stable
agent ID and identifies whether the admission requested binding to this caller. The release credential is
omitted from MCP responses. The operator socket and CLI expose `capabilities`
and `answer_chunk`. Answer chunks are capped at 128 KiB before escaping.

For chunked retrieval, use the SHA-256 of the sealed answer bytes. The worker
finish receipt hashes the canonical finish request instead.

An oversized verified `answer` instead returns bounded metadata, including its
execution sequence and answer SHA-256, and links the existing local artifact
when its managed path is recognizable. The file link requires host filesystem
access. The CLI `agent-run answer-chunk` command and operator socket
`answer_chunk` method retrieve the same verified bytes. No new file
or separate retention policy is introduced. A single oversized transcript block
is marked incomplete and carries a bounded UTF-8 preview and its cursor.

MiniJinja 2.24.0 uses only serde and fuel features. A closed embedded environment
is parsed before forwarding work, with strict undefined values, plain text,
recursion limit 16, 50,000 VM instructions and one explicitly registered pure
optional-field predicate. It has no loader, I/O, secrets, implicit globals or
runtime template selection. Registration failures prevent startup; branch,
fuel and output failures use safe receipt-based fallback.

Dynamic broker JSON is the adapter boundary. Critical shapes/statuses are
validated and explicit typed acknowledgement, agent, page, transcript, answer,
catalog, diagnostics, excerpt and error views whitelist the fields rendered.
Private account/provider envelopes, execution identities, credentials and capabilities are
excluded. Display labels are quoted, controls/ANSI/bidi made visible, and long
friendly labels marked shortened. Actionable values use exact references or
reversible JSON quoting; excerpts retain their bytes, including literal Jinja.

| Tools | Hard UTF-8 text cap | Whole-row cap | Exact content cap |
|---|---:|---:|---:|
| start, resume | 4096 | 8 displayed MCP selections, plus explicit omitted count | none |
| cancel, steer, notify_orchestrator, routine errors | 2048 | 8 | none |
| list_agents | 8192 | 20 | none |
| transcript | 16384 | 100 | 14336 |
| answer, doc, delegation_guide | 16384 | none | 14336 |

Admission replies reserve the original request key, whose existing contract
allows 512 characters; reversible quoting can expand it beyond 2 KiB. These
are text byte limits, not token counts. The presenter also
serializes privately through a bounded writer to check the encoded MCP result,
reserving 4096 bytes within the one-MiB frame for protocol framing. JSON escaping
can exceed the wire budget even when text fits: a read fails safely when no
bounded representation is available. Confirmed writes retain their receipt fallback.
No tokenizer savings are claimed.

Pages are budgeted before projection, then rendered into a bounded private
writer. Every page row is displayed in source order or the entire page is
refused, except for the explicitly marked single-block transcript preview.
No partial buffer, shortened critical value or upstream continuation
for undisplayed rows is published. Narrow delegation guidance with exact
provider/model/profile filters;
request a smaller list or transcript page, or filter list_agents by stable
agent ID. Use CLI/socket for full documents or
answer artifacts. No new detail-reference service is invented.

Semantic execution receipts are captured before presentation. Degradation after
accepted admission, steering or enqueue keeps the confirmed identity, original
request key and no-replay advice with isError=false. A valid admission counter
keeps the tiny agent_id/sequence structured mirror for PostToolUse binding.
Reverse/block transcript pages preserve omission, error and continuation data.
Invalid counters never bind, even when acceptance is known. Unknown writes stay
unknown with isError=true and reconciliation advice; expected business failures
stay errors. Fallback never emits raw JSON, Debug values, context or error chains.

The binding hook reads the tiny structured object directly; legacy protocol and
hook-normalizer tests exercise compact text plus this mirror. This product
compatibility profile does not duplicate the full upstream payload in text and
does not imply formal host-matrix qualification.

Resume currently uses a client error that merges a missing broker before connect
with exhausted reconnects after a possibly lost acknowledgement. MCP deliberately
classifies both as outcome_unknown, retaining the requested stable agent ID and
supplied request_id. Reconcile that same target/request before any retry; a new
replacement or replay without idempotency proof is unsafe. The socket/CLI client
and its existing bounded same-key reconnect behavior are unchanged.

## Compatibility and verification

The prepared pre-1.0 minor 0.21 includes discovery metadata, error channels,
quoted labels, private metadata removal, page refusal and degradation semantics
are intentional MCP changes. CLI/socket business results are retained. The
workspace and generated mirrors use 0.21.0; preparation does not publish it.

Rust tests cover registry drift, typed projection, secret canaries, exact
content/critical values, byte/row boundaries, strict variables, fuel and receipt
fallback. Exact compiled binaries cover operator and worker discovery, calls,
invalid/unknown requests, cancellation notifications and EOF. Cancellation
after durable admission is separately tested with an injected broker. These
checks do not establish real-engine/host qualification or release acceptance;
the coherent native gate and exact release/host acceptance remain separate.

## Broker version and tool discovery

The operator MCP frontend queries the broker's product version and MCP catalog
together at initialization through the authenticated Unix socket. Before
`tools/list` and `tools/call`, it refreshes the snapshot at most once every 30
seconds. Discovery uses the broker's catalog when available, then the last known
snapshot or the compiled catalog. For older brokers that lack `_mcp_info`, the
frontend reads the version from `capabilities` and uses its compiled catalog.

If the versions differ at initialization, the frontend advertises
`tools.listChanged: true`. It sends `notifications/tools/list_changed` once per
session after detecting skew, including upgrades detected after initialization.
Calls to removed tools return both product versions and reconnection guidance.
If a rejection proves the broker changed during the cache window, the next list
request refreshes the catalog immediately.
Tools introduced by a newer broker may require reconnecting with a matching
frontend to get their argument handling and result presentation.

Run `agent-run version --check-frontend` against the same socket used by the
frontend. The JSON includes `frontend_version`, `broker_version` and `matches`.
Matching versions exit 0, skew exits 1, and an unavailable version returns a
command error. Pool, Quota and Stats frontends can mirror these behaviors with
their own product versions, broker catalogs and reconnection guidance.
