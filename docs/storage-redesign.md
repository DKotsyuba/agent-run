# Storage redesign: a 5 GB home that stores each reusable thing once

Status: design proposal (no code changed). Measured on the live dobi home
`/home/agent-mcp/.agent-run` on 2026-12-06, Agent Run 0.38.x (state schema 47),
codex-cli 0.167.1, Claude Code via `~/.local/bin/claude`.

Goal: keep the live home under a **5 GB** budget, store every reusable thing
exactly once, and make per-run homes out of private mutable state plus links
instead of copies, without weakening the integrity, resume or evidence
contracts in `docs/shared-runtime-assets.md`, `docs/runtime-storage-layouts.md`,
`docs/native-tree-cache.md`, `docs/native-cache-storage.md` and
`docs/history-retention.md`.

Evidence tags used below:

- **[measured]** — read-only measurement of the live home (du, a sha256 dedup
  census over every per-run home, read-only SQLite queries).
- **[source]** — read in Agent Run source at this commit or in the Codex source
  at tag `rust-v0.167.1` (the installed version).
- **[experiment]** — reproduced with the installed codex 0.167.1 binary in
  scratch homes inside this worktree, with no credentials (`HOME` and
  `CODEX_HOME` both pointed at the scratch home).
- **[docs]** — vendor documentation.
- **[assumption]** — not verified; each one names the test that must settle it.

## 0. Summary

The live home holds ~15 GB. **Two thirds of it (10.3 GB, 92 % of all Codex
home bytes) is two Codex native caches copied into every retained Codex
home**: the remote-installed plugin bundles
(`plugins/cache/openai-curated-remote`) and the curated plugin marketplace
clone (`.tmp/plugins`). Across 53 Codex homes those caches take 10.3 GB, and
only ~0.3 GB of it is distinct content. The rest of a Codex home (its real,
resumable history) is ~7.6 MB on average.

The caches exist because of three things:

1. The generated Codex config writes `features.remote_plugin = false` with
   the comment "Do not download an unrelated remote catalog into every new
   home". In codex 0.167.1 that flag does the opposite of what the comment
   says. It turns off the *remote* catalog, and with the remote catalog off,
   Codex runs the *local* curated git sync. Both caches are gated only by
   `features.plugins`, which stays on (default true). [source][experiment]
2. The existing dedup machinery (`native_tree_cache` freeze, `native_cache`
   pack) was taken off the live terminal path (stability plan S1). It now runs
   only from `storage compact --apply`, which needs **zero active agents**. A
   busy host never has zero, so it has never run. The live store has no
   `native-cache/` or `plugin-views/` namespace. [measured][source]
3. Retention keeps up to 100 resumable lineages (≈100 homes) for up to 14 days.
   At ~220 MB per Codex home that alone is 11–22 GB.

The target model, in priority order:

1. **Don't create what no run uses.** Write `features.plugins = false` into
   every Codex home that declares no Codex plugins. Verified: no curated clone
   is created, and the remote-bundle sync is gated by the same flag. New Codex
   homes drop from ~220 MB to ~15 MB.
2. **Store immutable things once, link them into homes.** This already works
   for managed skills: 105 shared trees and 170 blobs, 1.9 MB total, with
   10,613 per-run symlinks. Keep that mechanism (`shared-assets/v1`) as the
   single content-addressed store and extend its use, not its kinds.
3. **Evict rebuildable native caches from cold homes online.** Use a per-home
   fence instead of the global zero-active requirement, so legacy and
   plugin-enabled homes shrink without an offline window.
4. **Bound the service state.** About 60 % of `state.db` is
   operation receipts kept 14 days, and another 28 % is free pages that
   compaction never reclaims because it waits for a fully idle broker.
5. **Observe and enforce a budget**: a census, doctor warnings, and an
   automatic GC order that never deletes required evidence.

Expected steady state: **≈1.5 GB** typical (≈1.8 GB while a pre-migration
snapshot exists) and **≈3.8 GB** pessimistic (≈4.5 GB in a migration window),
versus 15 GB today (section 4.5). Step 1 alone removes most of the excess
within days: at the measured ~55 runs/day, the 100-lineage cap retires every
pre-change home within ~2–3 days. Steps 3–5 cover plugin-enabled homes, quiet periods (when the
14-day bound applies instead) and the service state.

## 1. Inventory

### 1.1 Method

All numbers are allocated bytes (`du`, `st_blocks`) unless marked otherwise.
The per-run census walked every regular file under
`service-runtime/{codex,claude}/runs/*` without following symlinks. It counted
each inode once and hashed contents with sha256 to get content-unique bytes per
category. SQLite figures come from a `mode=ro`/`query_only` connection to the
live database, and from `dbstat` on the byte-identical-size manual copy
`state.db.pre-0370` (same 183,679 pages). Nothing in the live home was modified.

### 1.2 Top level [measured]

| Path | Size | Growth | Writer → reader | Needed for |
|---|---|---|---|---|
| `service-runtime/codex/runs/<id>` | 11.15 GB, 53 homes | ~220 MB per new Codex home (p50 232 MB) | Codex harness → Codex, Run seal/verify | resume (history part only), audit (seal) |
| `service-runtime/claude/runs/<id>` | 0.34 GB, 55 homes | p50 4.0 MB, p90 10.2 MB | Claude Code / GLM, worker tools (HOME) → Claude, Run | resume (GLM transcripts), launch control |
| `service-runtime/opencode/runs` | empty | not measured (no live runs) | OpenCode (XDG dirs inside the home) | resume (opencode.db) |
| `accounts/claude/<label>/claude-config` | 0.87 GB (838 MB `projects/`) | ~26 MB/day | Claude Code for named-account runs **and** the agent-mcp orchestrator's own sessions → Claude, Run seal | resume of Claude runs, orchestrator memory |
| `state.db` (+WAL 8.7 MB, shm) | 718 MiB | ~36k receipts/day (26k `append_journal`) | broker writer → all transports | answer, audit, resume admission, everything |
| `state.db.pre-0370` | 718 MiB | manual one-off | operator copy, mode 0644 | nothing automated (not managed by Run) |
| `migrations/<id>-v2-state-upgrade` | 718 MiB | one per paired migration | `config migrate` → `config rollback` | rollback only while no later DB write; disaster copy |
| `agents/<id>` | 4.7 MB, 136 dirs | small | supervisor → answer/transcript readers | answer, audit |
| `shared-assets/v1` | 1.9 MB (105 trees, 170 blobs) | per new skill revision | launch path / compact → harnesses via links | launch, resume verification |
| `tmp/` | 54 MB, 47 entries, oldest 2026-11-13 | unbounded | tools run by harnesses/orchestrator (chromium, pytest, go-build, node compile cache) | nothing; no Run code references it [source] |
| `logs/` | 2.5 MB | ≤4 MiB/component/day | all components | diagnostics |
| `skills/`, `skills-materialized/`, `profiles/`, config + backups, `owner/`, sockets | < 1 MB | static | operator / broker | configuration |

### 1.3 Codex home breakdown [measured]

53 homes. "Unique" is the content-distinct bytes of that category across all
homes.

| Category (path in home) | Allocated | Unique | Writer | Rebuildable? | Needed for resume |
|---|---:|---:|---|---|---|
| `plugins/cache/openai-curated-remote/**` (remote-installed plugin bundles, 19 plugins/home) | 5,651 MB | 113 MB | Codex remote bundle sync (needs ChatGPT auth) | yes (re-downloaded) | no |
| `.tmp/plugins/**` working tree | 3,376 MB | 65 MB | Codex curated git sync | yes | no |
| `.tmp/plugins/.git/objects/pack` | 1,231 MB | 87 MB (12 distinct packs = 12 upstream revisions in ~2.4 days) | same | yes | no |
| `.tmp/plugins/.git` other | 45 MB | 39 MB | same | yes | no |
| `state_5.sqlite*`, `thread_history_1.sqlite*` | 315 MB | 315 MB | Codex | unknown → keep | **yes (keep)** |
| `logs_2.sqlite*` | 221 MB | 221 MB | Codex tracing log DB | yes (created at start, see 2.4) | no |
| `cache/codex_apps_*` metadata | 148 MB | 92 MB | Codex apps connectors | yes (best-effort cold-start cache) | no |
| `sessions/**/rollout-*.jsonl` | 89 MB | 89 MB | Codex | **no** | **yes — this is the sealed native history** |
| `models_cache.json` | 29 MB | 29 MB | Codex | yes | no |
| `skills/.system` | 20 MB | 0.3 MB | Codex embedded system skills | yes (marker-checked re-extract) | no |
| `skills/<managed>` | 2.6 MB + 5,202 symlinks | 0.5 MB | Run (already linked to `shared-assets/v1/trees`) | n/a | launch (indexed) |
| other `*.sqlite` (goals, memories, queue) | 17 MB | 16 MB | Codex | unknown → keep | keep |
| control files (`.agent-run-snapshots.json`, `config.toml`, `provider-launch.json`, rules) | 1.5 MB | 1.0 MB | Run | no | **yes (frozen index)** |
| misc, shell snapshots, tmp | 7.7 MB | 6 MB | Codex/tools | mostly | no |

Per home, excluding the four duplicated cache categories: private p50 15.5 MB,
p90 25.1 MB, max 48.5 MB. Resume-required only (sessions + state/thread DBs):
p50 7.1 MB, p90 11.7 MB, max 28.2 MB, mean 7.6 MB.

### 1.4 Claude-family homes [measured][source]

- **Named-account Claude** (`CredentialRef::Named`): `HOME` = the run home,
  `CLAUDE_CONFIG_DIR` = `accounts/claude/<label>/claude-config` (shared by
  every run of that account and by the orchestrator). The transcripts that
  Run seals (`projects/*/<session>.jsonl`) live in the shared account dir. The run
  home holds settings, the MCP config, launch control files, and skill-plugin dirs
  whose `skills/<name>` are symlinks into the shared store (5,411 links).
- **GLM** (claude-code harness, custom endpoint): `CLAUDE_CONFIG_DIR` =
  `<run home>/claude-config`. All 25 GLM homes carry their own transcripts
  (1.9–9.9 MB) plus a 2.8 MB `plugins/plugin-directory-cache-v2.json`.
- Because `HOME` is the run home, worker tools drop their caches there:
  `.bun/install/cache` in 11 homes (112 MB, 60 MB unique, e.g. `bunx
  typescript`), plus `.npm`, `.docker`, `.gitconfig`.
- Account dir: 838 MB in `projects/` (134 project dirs, 814 JSONL files);
  213 MB is older than 14 days, none older than 30. Claude Code's
  `cleanupPeriodDays` defaults to 30 days; its sweep deletes transcripts and
  other application data in that config dir [docs]. The account
  `settings.json` does not set it [measured].

### 1.5 OpenCode [source]

`HOME` and every `XDG_*` dir point inside the run home (`opencode-data`,
`opencode-cache`, `opencode-state`, `opencode-config`). The native history is
`opencode-data/opencode.db`, which `continuity::seal_sqlite` seals. No live
OpenCode homes exist, so sizes are **unmeasured**. The classification in
section 2 applies once measured.

### 1.6 state.db [measured][source]

- 183,679 pages × 4 KiB (752 MB). **52,148 free pages (214 MB, 28 %)**.
  `auto_vacuum = INCREMENTAL`, but compaction waits until agents, workflows and
  managed services are all idle (`docs/history-retention.md`), which rarely
  happens on this host.
- `operation_receipts`: 507,995 rows. With its indexes it is **≈444 MB of the
  ≈540 MB in use**. 72 % are unscoped `append_journal` receipts (366,279) and
  15 % are `remember_processes`. The oldest receipt is exactly 14 days old: the
  hard-coded cutoff in `prune_receipts_until` is `at - 14 × 86400`.
- An operation identity older than `MAX_OPERATION_AGE_NS` (**7 days**,
  monotonic) is already refused as stale (`OperationId::is_stale`). Receipts
  in the 7–14 day band can therefore only serve a replay that would be refused
  anyway. That claim needs code-review confirmation of check order; see
  section 3.6.
- `messages` 69 MB, `events` 17 MB, everything else < 7 MB per table.

### 1.7 Backups and migrations [measured][source]

- `migrations/<ts>-…-v2-state-upgrade/` with `COMPLETE` and `.applied.json`.
  Housekeeping expires applied snapshots after `STORAGE_SECONDS` (= history
  window, 14 days); this one goes on ≈2026-12-17. Per the migrations guide,
  `config rollback` refuses after **any** later database write. On a live
  broker the snapshot stops being a rollback source within minutes and
  becomes a 718 MiB disaster copy.
- `state.db.pre-0370`: a manual copy. Housekeeping never touches it because
  it is not in a recognised namespace. Note its mode is 0644; the home dir is
  0700, so it is not exposed.
- `config.toml.pre-*`/`.prev`: tiny.

### 1.8 Root causes, restated

| Cause | Bytes today |
|---|---:|
| Codex plugin caches created in every home (flag mismatch) | 10.3 GB |
| No online dedup/eviction (offline compact needs zero active) | (enables the above) |
| Receipts kept 14 d + free pages not reclaimed | ≈0.45 GB + 0.21 GB |
| Unmanaged DB copies (manual backup, applied migration snapshot) | 1.4 GB |
| Per-run tool caches (`HOME` = run home) | 0.11 GB |
| Unbounded `tmp/` | 0.05 GB |

## 2. Target model

### 2.1 Data classes

Every byte under the home belongs to exactly one class. Each class has one
storage rule.

| Class | Examples | Rule |
|---|---|---|
| **Immutable shared** | managed skill trees, declared plugin trees, frozen native trees | once in `shared-assets/v1` (content-addressed, hardlinks *inside* the store), linked into homes by **symlink** |
| **Rebuildable native cache** | Codex curated clone, remote bundles, `logs_2.sqlite`, `models_cache.json`, `cache/codex_apps_*`, `skills/.system`, GLM `plugin-directory-cache-v2.json` | first **not created** (config); otherwise private while hot, **evicted** when cold; never relied on for resume |
| **Per-run mutable state** | Codex `sessions/` + state DBs, Claude/GLM transcripts, OpenCode db, frozen index/config/control files | private to the home, kept for the lineage's retention window, sealed as today |
| **Mutable shared tool cache** (optional) | bun/npm download caches | one per-UID dir outside run homes, LRU-capped, explicitly outside integrity guarantees (owner decision) |
| **Service state** | `state.db`, WAL | bounded by receipt window + incremental vacuum |
| **Recovery material** | pre-migration snapshot, deployment backups | at most one DB snapshot, kept only while it can still serve recovery |
| **Diagnostics** | `logs/`, `tmp/` | age + total-size caps |

### 2.2 One content-addressed store

The single store stays `<home>/shared-assets/v1`. Its namespaces (`trees/`,
`blobs/`, `plugin-views/`, `native-cache/`), publisher, verifier, publish/GC
lock and collector are unchanged. The proposal adds **no new object kind**.

- **Managed skills** are already stored once, with whole-root symlinks per
  skill root. Keep as is.
- **Declared plugins**: Claude/GLM load them in place via `--plugin-dir`, so
  nothing is copied. Codex plugins go through the existing `plugin-views`
  geometry: the whole plugin parent is a symlink, because Codex ignores a
  version dir that is itself a symlink (per `docs/shared-runtime-assets.md`).
- **Tool binaries** (codex, claude, MCP servers such as context7 or obscura)
  live outside the home in their own immutable release dirs
  (`~/.codex/packages/standalone/releases/<ver>`, `/opt/obscura/<ver>`). Each
  already exists exactly once, and runs reference them by absolute path in the
  sealed `provider-launch.json`/MCP config. **Decision: do not import binaries
  into the store.** Copying them in would duplicate what is already single,
  and the budget only covers the Run home. The seal keeps referencing the path.
  If binary identity must become part of the seal, record its digest, not a
  copy (open question Q8).
- **Harness caches** such as the Codex curated clone are **not** placed in
  the store by default. The reason is in 2.4: sharing them is measurably
  short-lived for any home Codex still runs in.

### 2.3 Links: symlink vs hardlink

| Link | Where | Why |
|---|---|---|
| hardlink | blob → tree → plugin view, **inside the store only** | existing. One inode per payload; the census can see every name |
| symlink | home → store (whole root, plugin parent, single cache file) | existing. If a harness replaces the entry by rename, the home silently re-privatizes and the shared object stays untouched [experiment E6] |
| never | hardlink from a home into the store | a harness writing in place (`O_TRUNC`, not rename) would corrupt every run sharing the inode. Mode 0400 does not stop the same UID from `chmod`. The collector cannot see such references without a full inode scan. It also breaks the existing "never an external hardlink" thaw rule |
| never | symlink inside a shared tree | existing rule; the verifier refuses it |

### 2.4 Per-harness decisions

#### Codex

1. **Do not create the plugin caches.** For a home whose sealed runtime
   declares no Codex plugins, write `features.plugins = false` and
   `features.apps = false` next to the existing `remote_plugin = false` (Q1).
   - [source] `PluginsConfigInput.plugins_enabled =
     features.enabled(Feature::Plugins)` (default true). Both the curated sync
     (`maybe_start_curated_repo_sync_for_config`) and the remote bundle sync
     (`maybe_start_remote_installed_plugin_bundle_sync`) return early when it
     is false. The curated sync runs exactly when the *remote* catalog is
     inactive, which is what `remote_plugin = false` (or missing ChatGPT
     auth) causes.
   - [experiment] Fresh scratch homes, `codex app-server` + `initialize`,
     40 s. Default config: 114 MB `.tmp` clone at the same upstream SHA as the
     live homes. `remote_plugin = false` (the live setting): the same 114 MB
     clone. `plugins = false`: **no `.tmp` at all**, home 3.3 MB. The remote
     bundle sync needs ChatGPT auth, so it was not reproduced; its gate is
     verified from source only.
   - [source] The flag does not affect what Run relies on. Config-declared
     `[mcp_servers]` (the worker MCP) are not plugin-gated; only
     plugin-contributed MCP servers/connectors are. `$CODEX_HOME/skills` and
     `skills/.system` are loaded by the skills crate independently of the
     plugin feature. Run's managed and research roles already ship
     `plugins = false`; the managed role does so together with the worker
     MCP (`managed_role.rs`, `codex.rs`).
   - Integrity: `config.toml` is a frozen indexed file, so the flag is sealed
     and verified like every indexed byte. Additionally, require the native
     `config/read` response to report both switches as boolean false before the
     first turn, the same fail-closed pattern `verify_managed_config` uses. A
     future Codex that renames or ignores the flag then fails the launch
     instead of silently refilling the disk.
   - Capability note: the remote bundles are the account's installed ChatGPT
     plugins (19 here: github, gmail, google-drive, …). Disabling plugins
     implements Q1. Codex 0.167.1 uses `Feature::Apps` to gate account app
     connectors (see `features/src/lib.rs` and `core/src/config/mod.rs` at
     the `rust-v0.167.1` tag).

2. **Homes that do declare Codex plugins** keep `plugins = true`. Their
   declared plugins use `plugin-views` (existing). The curated clone and remote
   bundles in those homes are treated as rebuildable caches: private while
   hot, **evicted** when cold (section 3.3). They are not frozen into the store.
   - [experiment E4/E5/E6] A home whose `.tmp/plugins` is a symlink to a
     read-only (0500/0400) shared clone at the **current** upstream SHA: Codex
     leaves the link alone and the shared tree is unchanged. With a
     **stale** clone and a stale `plugins.sha`, Codex's `git fetch` into the
     read-only repo fails (`cannot open '.git/FETCH_HEAD': Permission denied`)
     and the HTTP fallback downloads a zipball. It then replaces the symlink
     with a private 88 MB copy (no `.git`). The shared tree is untouched, but
     the saving is gone. A worse case also exists. If the shared clone's
     `HEAD` is stale but the home's private `plugins.sha` is current, the git
     fetch fails and the HTTP path trusts the SHA file. Codex then keeps
     serving the stale shared clone (E5). Sharing the clone therefore needs
     `HEAD` and `plugins.sha` kept in lockstep, one more reason not to share
     it.
   - The live homes, created over ~2.4 days, hold 12 distinct upstream packs.
     Upstream moves often, so a frozen shared clone stops helping a home soon
       after it next runs. Freezing only pays for homes that are never run
     again. For those, eviction is simpler (no store objects, no thaw, no
     journal) and frees more.
   - Optional system-wide alternative: Codex reads marketplace restrictions
     only from `/etc/codex/requirements.toml` or MDM [source]. A
     `restrict_to_allowed_sources` policy that omits
     `github.com/openai/plugins.git` would stop the curated sync for every
     Codex on the host, including interactive ones (Q2).

3. **Managed skills**: unchanged (whole-root symlinks into `trees/`).
   `skills/.system` (0.42 MB/home) stays private while hot and is evicted when
   cold. Codex re-extracts it when its marker is missing or stale [source].

4. **Metadata caches** (`cache/codex_apps_*` ≈3 MB/home, `models_cache.json`
   0.6 MB): private while hot, evicted when cold. The existing `native_cache`
   packer remains available to offline `storage compact`, but it is not part of
   the budget path. `apps = false` would avoid the apps cache entirely and is
   coupled to Q1.

5. **`logs_2.sqlite*`** (p50 2.9 MB, max 15.9 MB): a Codex tracing-log
   database, not history. Evicted when cold. [experiment] Codex creates
   `logs_2.sqlite` on every fresh start. [assumption] Codex also recreates it
   in an existing home whose other databases are present. Test T5 settles it
   before release B ships the eviction.

6. **Kept private for the lineage window**: `sessions/` (sealed rollout),
   `state_5`/`thread_history_1`/`goals`/`memories`/`queue` SQLite files,
   control files. Codex may be able to rebuild its state DB from rollouts, but
   that is unverified, so they are kept.

#### Claude Code (named account)

- Transcripts stay where Claude writes them (the shared account dir). Run
  already seals them by path.
- New: when Run expires a lineage, it also deletes **the transcripts it
  sealed for that lineage**: `projects/<slug>/<session>.jsonl` and the
  sibling `<session>/` dir holding tool results and subagents. Run never
  touches sessions it did not seal, so the orchestrator's own sessions remain
  governed by Claude's `cleanupPeriodDays` (Q3).
- Run-home tool caches: see the Mutable shared tool cache row in 2.1 and Q4.
  Until Q4 is decided, `.bun`, `.npm` and similar dirs are evicted with the
  cold home.

#### GLM (claude-code harness, custom endpoint)

- The per-run `claude-config/projects` transcripts are history: keep them.
- `claude-config/plugins/plugin-directory-cache-v2.json` (2.8 MB): evicted
  when cold. [assumption] Claude rebuilds it on demand; test T6.

#### OpenCode

- `opencode-data` (sealed db + WAL) is history: keep it.
- `opencode-cache` and similar dirs follow the rebuildable-cache rule after
  measurement on a real run (open item; no live data).

### 2.5 Integrity stays as strong as today

| Existing guarantee | After the change |
|---|---|
| Frozen index bytes and SHA-256 verified at every launch/resume | unchanged; the new `plugins = false` is inside the indexed `config.toml`, plus a fail-closed `config/read` check |
| Shared trees fully verified (topology, hardlink identity, content) through the committed registry layout | unchanged; no new object kinds |
| No symlinks inside shared trees; whole-root links verified exactly | unchanged |
| Native history sealed by path, bytes, sha256 and record check | unchanged; eviction never touches `sessions/`, transcripts, OpenCode db or SQLite state |
| Store modes 0700/0500/0400 + owner checks; detection (not prevention) against the same UID | unchanged; optional shared tool caches are declared *outside* this guarantee and never hold Run-managed assets |
| Collector deletes only on a complete proof; partial census retains everything | reused unchanged by eviction, budget GC and transcript expiry |
| A `prepared` layout row blocks continuation admission atomically | extended with a `maintaining` state that blocks the same way and serves as the per-home maintenance fence (3.3) |

## 3. Retention and GC

### 3.1 Lifecycle of a run home

```
active ──terminal──▶ hot ──T_cold (default 6 h) & no live holder──▶ cold ──lineage expiry──▶ gone
 private, full       private, full (fast resume)      private history only           removed (existing rules)
```

- **Hot** keeps everything, so a quick resume is byte-for-byte what it is
  today. Measured resume gaps over the retained window: 24 resumes,
  p50 1.6 min, p90 30 min, max 103 min, none over 24 h [measured]. The window
  is short because only ~2.4 days of history survive the 100-session cap, so
  this is evidence for a default, not a proof.
- **Cold** keeps the frozen index and control files, the native history and
  the harness state databases. It drops every rebuildable cache listed
  in 2.4.
- **Lineage expiry** is unchanged: 14 days after `finished_at` or outside the
  newest 100 lineages, with every existing protection. The home is removed by
  existing housekeeping. Run-sealed Claude transcripts of that lineage go with
  it (new).

### 3.2 What is kept for finished runs

| Item | Hot | Cold | Why |
|---|---|---|---|
| `.agent-run-snapshots.json`, `config.toml`, `provider-launch.json`, rules | keep | keep | launch/resume verification |
| managed skill links | keep | keep | indexed roots (links cost ~0 bytes) |
| Codex `sessions/` rollout | keep | keep | sealed history, resume, transcript |
| Codex `state_5`, `thread_history_1`, `goals`, `memories`, `queue` DBs | keep | keep | harness state for resume (conservative) |
| Claude/GLM transcripts, OpenCode db | keep | keep | sealed history |
| `agents/<id>` answers | keep | keep | answer/audit |
| Codex curated clone, remote bundles, `logs_2`, `models_cache`, apps cache, `skills/.system`, shell snapshots | keep | **evict** | rebuildable |
| GLM plugin-directory cache, per-run tool caches | keep | **evict** | rebuildable |

### 3.3 Online eviction with a per-home fence

Eviction runs inside the existing housekeeping cycle. It is bounded (for
example ≤16 homes and ≤2 s per pass) and never sits on a terminal path.

1. Select a home only from frozen identities and configured run roots, as
   `storage status` does. The home must be terminal for ≥ `T_cold`, have no
   active or `lost` holder, and have no `prepared` or `maintaining` registry
   row.
2. **Fence.** Move the home's runtime-storage row into a new `maintaining`
   state with a fresh operation token. A home without a row gets the empty
   cache-only anchor first, through the existing `anchor` path. This is a
   schema change: a numbered migration, current-schema update, version bump
   and historical migration tests, per the repository invariants.
   The admission gate treats `maintaining` exactly like `prepared`: it
   refuses a new continuation inside the same `IMMEDIATE` transaction, so a
   concurrent resume can never attach while files move. Unlike `prepared`,
   the resume path waits up to 10 s for the row to return to `committed`
   before refusing with `continuation_unavailable`. Eviction is unlink-only
   and completes well inside that. The collector treats `maintaining` like
   `prepared` (it pins and never ages out).
3. Check each cache tree before acquiring the fence, then recheck the
   home and root identities before moving them. Require exact cache shapes,
   valid remote markers, and no overlap with the frozen index. Refuse malformed
   indexes, foreign entries, and symlinked cache roots or ancestors. Nested
   symlinks are unlinked from the staged cache without following their targets.
4. For each cache path, **atomically rename** it into
   `<home>/.agent-run-evict-<token>/` (one `renameat` per root), then remove
   cache files such as `.tmp/plugins.sha` and `logs_2.sqlite-*`.
   - Order for the curated clone: rename `.tmp/plugins` first, then unlink
     `plugins.sha`. If a crash lands between the two, Codex finds no `.git`
     and re-clones (git path) or finds no dir and re-downloads (HTTP path).
     Both `startup_sync` checks require the repo dir to exist [source], so no
     intermediate state can make Codex trust a half-deleted clone.
5. Compare-and-swap the row back to `committed` with the same layout bytes,
   including after an error partway through the ordered moves. Each cache
   root is moved atomically and can rebuild independently. The curated clone
   moves before its SHA sidecar, so a leftover SHA never makes a missing clone
   usable. Drain the owned stage without per-entry flushes. After an abrupt
   stop, housekeeping or offline recovery can release the outstanding fence
   and drain its proven stage in a cold home.
6. Count reclaimed bytes as unique-inode bytes (the existing `storage status`
   rule).

Why not reuse `storage compact --apply`: it needs the broker and service
startup locks and zero active agents, and this host never has zero.
The registry row gives the same per-home exclusion that the global lock was
standing in for.

### 3.4 Resuming an old run

- **Codex, home created after release A** (plugins off): nothing was
  evicted except caches Codex rebuilds silently (`logs_2`, metadata
  caches, `.system`). The seal verifies the unchanged rollout, and resume
  proceeds as today.
- **Codex legacy home** (sealed with plugins on), resumed after eviction:
  launch verification is unchanged because nothing indexed was touched.
  Codex's startup thread re-clones the curated repo (~114 MB, background
  thread, does not block the turn [source]) and the remote bundle sync
  re-materializes bundles (needs auth). The home is ~220 MB again while hot
  and is evicted again once cold.
- **Claude/GLM/OpenCode**: transcripts and databases are kept until lineage
  expiry, so resume behaves as today.
- **After lineage expiry**: not resumable, exactly as today (history rows and
  home are gone).

### 3.5 Claude account transcripts

- Run-sealed sessions expire with their lineage (new; see 2.4).
- Everything else in the account dir is governed by Claude's own sweep:
  `cleanupPeriodDays`, default 30 days [docs]. Setting it to 14 in the account
  `settings.json` would bound the dir to roughly half its current size. It
  also affects the orchestrator's own sessions in that dir (Q3).

### 3.6 Service database

1. **Receipt window.** Reduce the unscoped receipt cutoff from 14 days to
   `MAX_OPERATION_AGE_NS` + 1 day (8 days). First confirm in code review that a
   replay carrying a stale identity is refused before any receipt lookup
   **[assumption; test T9]**. A larger cut needs a decision on
   `MAX_OPERATION_AGE_NS` itself (Q6): at 48 h, receipts shrink from ≈444 MB to
   ≈65 MB.
2. **Vacuum while busy.** Allow bounded `incremental_vacuum` batches (≤1,024
   pages, the existing 3 s progress deadline, 100 ms busy timeout) while
   agents are active whenever the freelist exceeds 10 % or 64 MiB. Today it
   waits for a fully idle broker. Each batch is one short writer transaction.
   Contention already defers rather than fails (existing classification).
3. **WAL.** Keep the idle checkpoint. Add a bounded passive checkpoint
   whenever the WAL exceeds 64 MiB.

Expected size: ≈320 MB with an 8-day window, ≈160 MB with 48 h, versus 718 MiB
today.

### 3.7 Backups and migration snapshots

- Run owns a single `backups/` namespace for database snapshots. Housekeeping
  only ever expires recognised names in recognised namespaces, so this is
  where retention can apply. Manual copies such as `state.db.pre-0370` are
  reported by the census as `foreign` and never deleted automatically.
- **Pre-migration snapshot policy**: keep it while `config rollback` can still
  succeed, plus a disaster grace period. Concretely, expire it at the
  **earlier** of 14 days (today's rule) or 72 h after the first post-migration
  database write, once doctor reports a clean schema (Q5 sets the grace).
  At most one database snapshot exists at a time. Take it with
  `VACUUM INTO`, which writes no free pages; at today's numbers that is
  ≈540 MB instead of 752 MB, smaller still after 3.6.
- The release dir recorded by a snapshot is kept exactly as long as the
  snapshot (existing requirement).

### 3.8 Logs and tmp

- Logs keep the 4 MiB/component/day cap. Lower expiry from 30 to 14 days
  and add a 64 MiB total cap, enforced oldest-first on dated files only
  (undated legacy and launchd files keep today's rule).
- `tmp/`: nothing in Run creates or cleans it [source]. Either harness
  children get per-run `TMPDIR`s under the run home, removed with the
  home, or housekeeping sweeps `tmp/` entries owned by the UID that have not
  been modified for 7 days (Q7). An open file cannot be proven closed, so the
  sweep is by age only, and that has to be an explicit owner choice.

## 4. Budget

### 4.1 Configuration

```toml
[storage]
budget_bytes = 5_368_709_120   # 5 GiB, counted as unique-inode bytes under the home
warn_ratio   = 0.8
cold_after   = "6h"            # hot → cold eviction threshold
```

Invalid values never replace the last valid configuration (existing reload
rule).

### 4.2 Census

Extend `agent-run storage status` (read-only, bounded, labels a partial walk
`incomplete`) with a `--by-category` table and `--json`. Categories:

- the classes of 2.1;
- per harness: history, kept state, rebuildable caches, tool caches;
- the account dir split into Run-sealed versus other transcripts;
- `state.db`, split into receipts, free pages and other;
- backups and snapshots;
- logs and tmp;
- `foreign`, for anything unrecognised.

The census counts unique-inode bytes and reports filesystem free space
separately, as `storage status` already does. The categories match the
read-only dedup census used for section 1.

### 4.3 Observation

`agent-run doctor` gains:

- `storage_budget_warning` at `warn_ratio`;
- `storage_budget_exceeded` above budget;
- `storage_foreign_bytes` when unmanaged files exceed 256 MiB, such as manual
  DB copies;
- `codex_plugin_caches_present` when a hot home has caches that its config
  says it should not have, which catches Codex flag drift.

Each finding is content-free: categories, byte counts and holder counts, never
paths or run ids (existing doctor rule).

### 4.4 Automatic GC order

Above `warn_ratio`, each housekeeping pass walks this list and stops as soon as
usage is back under the threshold. Every step keeps the complete-proof rule.

1. `tmp/` age sweep, if Q7 allows it, and publisher/evict staging orphans.
2. Evict rebuildable caches from cold homes, oldest first. Then shorten
   `cold_after` stepwise down to 1 h.
3. Shared-store collection (existing).
4. Database: receipt prune at the configured window, then incremental vacuum.
5. Expired backups/snapshots beyond the minimum in 3.7, and logs beyond 14 days.
6. **Only if the owner opted in (Q9)**: lower the lineage cap stepwise
   (100 → 75 → 50). This deletes resumable history, so it is never a default.

Never touched: active or `lost` homes, protected lineages, credentials,
the live database, frozen indexes, sealed history inside the retention window,
or any `prepared` or `maintaining` row's material.

Above budget after a full pass, doctor reports `storage_budget_exceeded` with
the per-category table. Whether new admissions are then refused is Q10. The
default is warn-only, because refusing work is outward-visible and the budget
is a soft target.

### 4.5 Steady-state estimate

Assumptions:

- usage like the measured window: ~55 runs/day, the 100-lineage cap binds, so
  ≈100 retained homes, ~half of them Codex;
- 10 hot homes at any time;
- releases A–C deployed.

| Item | Typical | Pessimistic | Basis |
|---|---:|---:|---|
| Codex homes: 50 cold (mean ≈8 MB kept) + 5 hot (~16 MB) | 0.46 GB | 1.2 GB (all 100 homes Codex, p90 kept size ≈12 MB) | census |
| Claude/GLM run homes (55, minus tool caches when cold) | 0.15 GB | 0.35 GB | census |
| Claude account dir | 0.45 GB (14-day sweep + lineage expiry) | 0.85 GB (today, 30 days) | measured growth |
| `state.db` + WAL | 0.33 GB (8-day receipts) | 0.75 GB (no change) | dbstat |
| One pre-migration snapshot (only during a migration window) | 0 – 0.3 GB | 0.75 GB | 3.7 |
| Shared store (skills, plugin views) | 0.01 GB | 0.3 GB (declared Codex plugins + views) | measured |
| Logs, tmp, `agents/`, config | 0.1 GB | 0.35 GB | caps in 3.8 |
| **Total** | **≈1.5 GB** (≈1.8 GB in a migration window) | **≈3.8 GB** (≈4.5 GB in a migration window) | |

Every legacy Codex home that is still hot adds ≈205 MB until it turns
cold (release B) or expires. 25 such homes at once (a burst of resumes of
pre-A lineages) would add ≈5 GB temporarily. The transient ends when the last
legacy lineage expires: at most 14 days after release A, ~2–3 days at the
measured admission rate.

The pessimistic column is close to the budget only when everything
pessimistic coincides: all homes Codex at p90, a 30-day Claude sweep, no receipt
change and a full-size migration snapshot. That is why release C (receipts,
snapshot policy) is part of the plan and not optional.

## 5. Migration and rollout

All steps are online and never touch a home with a live holder. Each release
ships with the tests listed, plus the existing gate (`cargo xtask check`,
`archive --verify`, doctor clean).

### Phase 0 — operator actions, no code (owner approval required)

- Decide on `state.db.pre-0370` (718 MiB, manual). Recommendation: delete it
  once doctor and `storage status` are clean on the current schema, because
  the applied migration snapshot is a newer copy.
- No action needed for the applied migration snapshot (718 MiB). Existing
  housekeeping expires it ≈2026-12-17.
- Optional: run `agent-run storage compact --dry-run` to get the existing
  report. `--apply` cannot run on a busy host and is not required.

### Release A — stop creating the caches (adapter + verifier only)

- Generated Codex config disables `features.plugins` and `features.apps`
  when the sealed runtime declares no Codex plugins. Launch and resume require
  the native `config/read` reply to confirm both sealed switches.
- Effect: every new Codex home is ~15 MB instead of ~220 MB. Legacy homes are
  untouched (their frozen `config.toml` cannot change), but existing retention
  removes them as their lineages expire. At the measured rate that is within
  ~2–3 days. That takes the live home from ~15 GB to ≈4.2 GB without any
  further release, and to ≈2.7 GB once Phase 0 removes the manual DB copy and
  the migration snapshot expires. Estimate: new Codex homes 50 × ~15 MB,
  Claude homes 0.34 GB, account dir 0.87 GB, `state.db` 0.72 GB, plus the two
  DB copies.
- Tests:
  - T1, adapter unit: generated TOML disables both features exactly when no Codex
    plugin is declared; the index digest covers both.
  - T2, `config/read` verifier: refuses a response missing either switch.
  - T3, real-engine qualification on the candidate: a new Codex run and one
    resume leave no `.tmp/plugins` and no `plugins/cache`. Codex has no
    fixture; this repeats experiment E3 inside a real run. Worker MCP and
    managed skills must still be listed by the engine.
  - T4: a declared-plugin Codex home still loads its plugin (plugins stay on).

Manual T3 qualification uses the candidate binary and Codex 0.167.1 with a
fresh, isolated Agent Run home and a scratch worktree. Configure a usable test
account, an ordinary Codex role with one known managed skill and the worker
MCP, and no plugins on the Codex harness. Point the worker MCP at the candidate
binary. Use a fresh worktree without a local Codex feature override.

1. With `AGENT_RUN_HOME` set to the isolated home, start a Codex run in the
   scratch worktree and wait for successful completion. Capture the native
   `config/read` evidence for that cwd and check that
   `result.config.features.plugins` and `result.config.features.apps` are both
   boolean false. Check native `skills/list` (for the scratch cwd) and
   `mcpServerStatus/list` for the expected skill and worker server. Use an
   attempt-bound worker invocation during the turn to confirm the MCP works.
2. Locate the run's actual `CODEX_HOME` and check that both `.tmp/plugins` and
   `plugins/cache` are absent after the engine exits.
3. Resume the completed run once and wait for successful completion. Repeat the
   native config and inventory checks and check the same two paths in the
   resumed execution's actual `CODEX_HOME` after exit.

### Release B — online cold-home eviction

- Housekeeping eviction (3.3): registry `maintaining` state (numbered
  migration 048), wait-on-fence resume admission, atomic rename + drain.
  `storage status` counts `maintaining` homes and `evicted` homes whose latest
  terminal execution predates their completed eviction. Filesystem free space
  still comes from the filesystem. The housekeeping diagnostic counts logical
  bytes by inode when the last link is removed.
- An anchor created by eviction preserves the original private layout, including any
  managed roots still stored privately. It does not relocate those roots. Offline
  compaction may consolidate native caches, but converting an anchored home's private
  managed layout needs a separate layout replacement operation.
- Housekeeping releases interrupted fences before scanning new homes. Offline
  `storage recover` can also release a fence and drain its proven stage. A missing,
  aliased, or unverified home is reported without touching its files.
- Effect: any legacy or plugin-enabled Codex home still retained shrinks from
  ~220 MB to ~8–15 MB a few hours after it turns cold, bounded to 16 homes per
  pass. If release B lands while legacy homes still exist, that is up to
  ≈10 GB at once. It also keeps the budget during quiet periods, when homes
  live the full 14 days.
- Tests:
  - T5: delete `logs_2.sqlite*`, `models_cache.json`, `cache/codex_apps_*`
    and `skills/.system` from a finished scratch home with a real thread, then
    resume. Codex recreates them and the turn succeeds.
  - T6: the GLM plugin-directory cache is rebuilt after eviction.
  - T7: fault injection at every step (before rename, after rename, after
    removal of `plugins.sha`, before commit, before drain). An abrupt stop
    leaves a fence that recovery releases. A recoverable error releases it
    immediately, even when only some roots moved. A racing resume waits for
    release or gets the typed refusal after 10 s. It can see either state of
    each rebuildable root, with the frozen index and history intact.
  - T8: eviction refuses an index overlap, a symlinked cache path, a foreign
    owner, a missing or invalid remote marker, or a protected or `lost`
    holder. `storage status` never reports logical savings as free space.
  - Resume after eviction of a legacy home: the seal verifies, the curated
    clone and bundles come back, and the answer hash is unchanged.
  - Schema: historical migration tests for the new registry state. Older
    binaries must refuse a newer schema (existing rule), so a downgrade cannot
    misread `maintaining` as unknown.

### Release C — budget, database, retention

- Census categories, doctor findings, `[storage]` config, GC order (4.4).
- Receipt window (3.6, item 1) after T9:
  - T9: a store test proving that a replay with a stale identity is refused
    before the receipt lookup, at 7 d − ε, 7 d + ε and 8 d.
  - Historical migration tests if any index changes. A cutoff constant needs
    no schema change.
- Busy-time incremental vacuum and WAL size checkpoint. Covered by the existing
  contention tests plus a new one: vacuum batches while a writer holds the lock
  defer and never fail a writer.
- Run-sealed Claude transcript expiry with lineage expiry. Tests:
  - only sealed `(root, relative)` paths are removed;
  - a transcript modified after its seal is retained and reported;
  - unsealed sessions in the account dir are never touched.
- Backup namespace and snapshot policy (3.7). Tests: rollback still works
  inside the window, and expiry never removes a snapshot while
  `migrations/in-progress.json` exists.
- Log total cap; `tmp/` handling per Q7.

### Release D — optional, after owner decisions

- Shared per-UID tool caches (Q4): `BUN_INSTALL_CACHE_DIR`,
  `npm_config_cache` and similar point to `<home>/tool-cache/<tool>` with an
  LRU cap.
- System `requirements.toml` marketplace restriction (Q2), if the owner wants
  the curated sync off host-wide.

### Risks

| Risk | Mitigation | Test |
|---|---|---|
| A future Codex ignores or renames `features.plugins` and caches return | fail-closed `config/read` check; doctor `codex_plugin_caches_present` | T2, T3 on each Codex upgrade |
| Workers lose a capability someone relied on (account plugins/apps) | owner decision Q1 before release A; plugins stay on for declared-plugin homes | T4 |
| Eviction races a resume | registry fence inside the admission transaction; wait-on-fence | T7 |
| Codex mistakes a half-evicted clone for a valid one | rename whole root first; both sync paths require the dir to exist | T7 + E6 reasoning |
| Codex cannot run without an evicted SQLite file | only `logs_2` is evicted; state DBs are kept | T5 |
| Re-download cost or offline resume of a legacy home | only legacy homes (pre-A) pay it; network failure leaves Codex without curated plugins, not without history | T5 variant with network off |
| Deleting a transcript someone resumes outside Run | only Run-sealed sessions of expired lineages; changed-since-seal files retained | release C tests |
| Shorter receipt window enables a duplicate replay | window never below the identity lifetime + 1 day; T9 first | T9 |
| Busy-time vacuum adds writer latency | 1,024-page batches, 100 ms busy timeout, deferral not failure | contention test |
| Budget GC deletes resumable history | lineage-cap reduction is opt-in only (Q9) | GC order unit tests |

## 6. Open questions for the owner

1. **Codex account plugins/apps for workers.** Should Run-launched Codex
   workers see the account's ChatGPT plugins (github, gmail, drive, …) and
   apps connectors? Recommendation: no. That is `plugins = false`, and
   optionally `apps = false`, for homes without declared Codex plugins. It
   matches the existing config comment and the managed/research roles.
2. **Host-wide curated sync.** Also block the curated marketplace for every
   Codex on dobi via `/etc/codex/requirements.toml`? It needs root and affects
   interactive Codex. Recommendation: not needed if Q1 = no.
3. **Claude account transcript retention.** Set `cleanupPeriodDays` (default
   30) to 14 in `accounts/claude/<label>/claude-config/settings.json`? It
   also prunes the orchestrator's own sessions in that dir. Should Run delete
   the transcripts it sealed when their lineage expires?
4. **Shared mutable tool caches.** Share bun/npm download caches across runs
   (saves ~60–110 MB per day of tool use; any run can poison what the next run
   executes, same UID) or keep them per run and evict when cold?
5. **Disaster grace for pre-migration snapshots.** 72 h after the first
   post-migration write (proposal), keep today's 14 days, or something else?
   And: delete `state.db.pre-0370` now?
6. **Operation identity lifetime.** Keep `MAX_OPERATION_AGE_NS` at 7 days
   (receipts ≈ 8 days, DB ≈320 MB) or lower it to 48 h (DB ≈160 MB)? Shorter
   means a broker paused longer than that refuses its own stale operations.
7. **`tmp/` policy.** Per-run `TMPDIR`s, or a 7-day age sweep of
   `<home>/tmp` that cannot prove files are closed?
8. **Binary identity.** Is referencing harness/MCP binaries by absolute path
   enough, or should seals record their digests (no copies either way)?
9. **History vs budget.** May the budget GC lower the 100-lineage cap when
   everything else is exhausted, or must resumable history always win over
   the 5 GB target?
10. **Over-budget behaviour.** Warn only (proposal), or refuse new admissions
    while above budget after a full GC pass?
11. **`cold_after` default.** 6 h, based on measured resume gaps (p90 30 min,
    max 103 min), or longer?

## Appendix A — verification log

| Claim | How |
|---|---|
| 15 GB total, per-path sizes, 53/55 homes | [measured] `du` on the live home |
| 11,153 MB Codex homes, 10,302 MB duplicated caches, 1,254 MB unique overall | [measured] sha256 census of every regular file, one count per inode, no symlink following |
| curated sync gated by `plugins`, runs when the remote catalog is inactive; remote bundle sync gated by `plugins` + auth | [source] codex `core-plugins/src/manager.rs` (`maybe_start_curated_repo_sync_for_config`, `maybe_start_remote_installed_plugin_bundle_sync`), `core/src/config/mod.rs` (`plugins_config_input`), `features/src/lib.rs` (defaults), tag `rust-v0.167.1` |
| `plugins = false` stops the clone; `remote_plugin = false` does not | [experiment] E1/E2/E3 scratch homes, codex 0.167.1 `app-server`, 40 s |
| symlinked read-only clone: unchanged upstream → link kept (E4); stale `HEAD` with a current `plugins.sha` → git fetch fails, the HTTP path trusts the SHA file and keeps the stale link (E5); stale `HEAD` and stale SHA → HTTP fallback replaces the link with a private 88 MB copy (E6); shared tree untouched in all three | [experiment] |
| both sync paths require the repo dir to exist before trusting a SHA | [source] `startup_sync.rs` `sync_openai_plugins_repo_via_git` / `_via_http` |
| config `[mcp_servers]` and `$CODEX_HOME/skills` not gated by `plugins` | [source] `core/src/mcp.rs`, `skills/src/lib.rs` |
| marketplace restriction only via system `requirements.toml`/MDM | [source] `config/src/loader/mod.rs` |
| Codex seal = `sessions/**/rollout-*-<id>.jsonl`; Claude = `projects/*/<id>.jsonl`; OpenCode = sqlite | [source] `agent-run-core/src/continuity.rs` |
| `config.toml` is a frozen indexed file | [measured] `.agent-run-snapshots.json` `files` |
| receipts 14-day cutoff; identity lifetime 7 days | [source] `agent-run-store/src/ops/apply.rs`, `agent-run-domain/src/storage.rs` |
| receipts ≈444 MB, 214 MB free pages | [measured] `dbstat` on the copy, `pragma freelist_count` live |
| resume gaps p50 1.6 min / p90 30 min / max 103 min | [measured] parent `finished_at` → child `created_at`, 24 resumes |
| `cleanupPeriodDays` default 30, sweeps transcripts | [docs] code.claude.com settings reference |
| Codex recreates `logs_2.sqlite` in an existing home; Claude rebuilds the plugin-directory cache; Codex state DB rebuildable | **[assumption]** — T5, T6; state DBs are kept regardless |
| a stale-identity replay is refused before receipt lookup | **[assumption]** — T9 before release C changes the window |
| OpenCode home sizes | **unmeasured** — no live OpenCode homes |

## 7. Owner decisions (2026-12-06)

1. Q1: no account plugins/apps for workers — `plugins = false` (and `apps = false`) for homes without declared Codex plugins.
2. Q2: no host-wide `requirements.toml` change.
3. Q3: do NOT change `cleanupPeriodDays` — the owner's own Claude sessions must never be deleted. Run may delete only transcripts of its own worker runs that it sealed, when their lineage expires; anything unsealed or not created by Run stays.
4. Q4: tool caches stay per run and are evicted when cold (no shared mutable caches).
5. Q5: 72 h disaster grace after the first post-migration write; `state.db.pre-0370` deleted now (Phase 0).
6. Q6: keep `MAX_OPERATION_AGE_NS` at 7 days.
7. Q7: per-run `TMPDIR`s.
8. Q8: absolute paths are enough; no binary digests in seals.
9. Q9: resumable history always wins; the budget GC never lowers the lineage cap.
10. Q10: over budget = warn only.
11. Q11: `cold_after = 6h`.
