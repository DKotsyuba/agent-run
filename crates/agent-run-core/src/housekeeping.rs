//! Bounded filesystem retention for recognized disposable agent-run storage.
//!
//! Database history retention (`agent_run_store::retention`) expires durable
//! runs fourteen days after they finish and keeps only the newest bounded set
//! of logical sessions. This module reclaims the files those runs leave
//! behind, plus a fixed set of other agent-run-owned disposable artifacts. It
//! never sweeps by modification time alone: every candidate must be a
//! recognized, named, currently effective-user-owned shape inside the
//! configured home or a declared harness home. Run trees require the store to prove no
//! retained row still owns or references them. Unknown names, foreign
//! ownership, unreadable metadata and unrecognized categories are always
//! retained (fail closed). Permanent configuration, accounts, credentials,
//! skills, plugins, tools, installed releases and probes are not expiring user
//! data and are never candidates.

use crate::{Result, error::invalid, fs, logging, state::Store};
use agent_run_config::{config::Config, provider_config::ProviderConfig};
use agent_run_domain::domain::AgentId;
use agent_run_store::retention::StorageProtection;
use fs2::FileExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs::OpenOptions,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

/// Disposable storage expires with its durable history: fourteen days.
pub const STORAGE_SECONDS: f64 = agent_run_store::retention::HISTORY_SECONDS;
/// Operational component and daemon log files are kept for thirty days.
///
/// This is deliberately longer than [`STORAGE_SECONDS`]: a per-run model
/// transcript or journal is execution history and follows the fourteen-day
/// rule with its run directories, while component/daemon logs describe the
/// service itself and stay useful for a longer operational window.
pub const LOG_SECONDS: f64 = 30.0 * 24.0 * 3600.0;
/// Maximum tree roots one pass may begin removing.
const TREE_ROOTS_PER_PASS: usize = 16;
/// Maximum descendant unlinks one pass performs, in addition to the bounded tree roots.
const ENTRY_UNLINKS_PER_PASS: usize = 256;
/// Maximum log/config backup files one pass removes.
const FILE_REMOVALS_PER_PASS: usize = 64;
/// Maximum remembered namespaces in one unfinished scan round.
const ROUND_KEYS_LIMIT: usize = 20_000;
/// Component labels this codebase uses for direct UTC-daily files.
const LOG_COMPONENTS: [&str; 6] = ["cli", "api", "api-serve", "mcp", "services", "supervisor"];

/// The effective user id; retention only ever touches its own entries.
fn euid() -> u32 {
    // SAFETY: geteuid inspects process identity and takes no pointers.
    unsafe { libc::geteuid() }
}

/// Creation time encoded in one canonical run id (`ag-YYYYMMDD-HHMMSS-hex`).
///
/// Returns the UTC creation instant in Unix seconds, or `None` when the name
/// is not a canonical id with a sane timestamp. The id is immutable, so this
/// stays correct across partial removals and restarts, unlike directory
/// modification times which any unlink refreshes.
fn run_id_created(id: &str) -> Option<f64> {
    id.parse::<AgentId>().ok()?;
    let year: i32 = id[3..7].parse().ok()?;
    if !(2020..=2100).contains(&year) {
        return None;
    }
    let date = chrono::NaiveDate::parse_from_str(&id[3..11], "%Y%m%d").ok()?;
    let hour: u32 = id[12..14].parse().ok()?;
    let minute: u32 = id[14..16].parse().ok()?;
    let second: u32 = id[16..18].parse().ok()?;
    Some(
        date.and_hms_opt(hour, minute, second)?
            .and_utc()
            .timestamp() as f64,
    )
}

/// Creation time encoded in an all-digit timestamp directory name.
///
/// Accepts second, millisecond, microsecond and nanosecond stamps by dividing
/// until the value is plausibly seconds; returns `None` for other shapes.
fn stamp_created(name: &str) -> Option<f64> {
    if !(9..=19).contains(&name.len()) || !name.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut value: u64 = name.parse().ok()?;
    while value > 100_000_000_000 {
        value /= 1000;
    }
    if !(1_000_000_000..100_000_000_000).contains(&value) {
        return None;
    }
    Some(value as f64)
}

/// Creation time encoded in one migration snapshot name (`<seconds>-<hex>-<kind>`).
fn migration_created(name: &str) -> Option<f64> {
    let (seconds, rest) = name.split_once('-')?;
    let (uuid, kind) = rest.split_once('-')?;
    if uuid.len() != 32
        || !uuid.bytes().all(|byte| byte.is_ascii_hexdigit())
        || !matches!(kind, "v1-to-v2" | "v2-state-upgrade")
    {
        return None;
    }
    if seconds.len() < 9 || seconds.len() > 11 {
        return None;
    }
    stamp_created(seconds)
}

/// One bounded sweep's remaining budgets and removed-entry counter.
struct Pass {
    /// Remaining directory roots that may begin draining.
    roots: usize,
    /// Remaining file and nested-directory unlinks inside approved trees.
    unlinks: usize,
    /// Remaining standalone file unlinks.
    files: usize,
    /// Number of entries actually removed this pass.
    removed: usize,
    /// Remaining directory entries that may be inspected this pass.
    scans: usize,
    /// A live scan has more entries, so broker maintenance should retry soon.
    pending: bool,
    /// A namespace scan failed; the pass needs the broker's error retry.
    failed: bool,
    /// Home path and inode prefix that prevents cross-home cursor reuse.
    home_key: String,
    /// Two-second cooperative deadline for this filesystem pass.
    deadline: Instant,
}

/// One retained live scan, rejected when its directory's inode changes.
struct LiveScan {
    /// Directory identity captured before opening the stream.
    identity: (u64, u64),
    /// Exclusively owned live directory offset.
    scan: fs::DirScan,
    /// Last access used to evict the oldest stream at the descriptor ceiling.
    last_used: Instant,
}

/// Live offsets and completed namespaces for one in-memory scan round.
#[derive(Default)]
struct ScanRegistry {
    /// Open streams still traversing a directory.
    active: BTreeMap<String, LiveScan>,
    /// Namespaces whose EOF was seen this round; later passes may revisit them
    /// to reach child scans without making their size hold the round open.
    done: BTreeSet<String>,
    /// Namespaces skipped or still scanning because a pass exhausted its budget.
    needed: BTreeSet<String>,
}

/// Broker-local scan rounds only; restart begins at the start of each directory.
static SCANS: OnceLock<Mutex<ScanRegistry>> = OnceLock::new();

/// Returns the shared bounded scan registry without opening directories.
fn scans() -> &'static Mutex<ScanRegistry> {
    SCANS.get_or_init(|| Mutex::new(ScanRegistry::default()))
}

impl Pass {
    /// Starts a pass with finite work budgets and a home-scoped live-scan key.
    fn new(home: &Path, root: &fs::Dir) -> Result<Self> {
        let identity = root.entry(None)?;
        Ok(Self {
            roots: TREE_ROOTS_PER_PASS,
            unlinks: ENTRY_UNLINKS_PER_PASS,
            files: FILE_REMOVALS_PER_PASS,
            removed: 0,
            scans: 1024,
            pending: false,
            failed: false,
            home_key: format!("{}:{}:{}", home.display(), identity.device, identity.inode),
            deadline: Instant::now() + Duration::from_secs(2),
        })
    }

    /// Scans a namespace, preserving pass-level failure for unreadable listings.
    fn list(&mut self, dir: &fs::Dir, key: &str) -> Option<Vec<OsString>> {
        match self.scan_batch(dir, key) {
            Ok(names) => names,
            Err(_) => {
                self.failed = true;
                None
            }
        }
    }

    /// Advances a live stream; budget exhaustion defers, while scan errors are local.
    fn scan_batch(
        &mut self,
        dir: &fs::Dir,
        key: &str,
    ) -> std::result::Result<Option<Vec<OsString>>, &'static str> {
        let full_key = format!("{}:{key}", self.home_key);
        if Instant::now() >= self.deadline || self.scans == 0 {
            self.pending = true;
            scans()
                .lock()
                .expect("scan lock is not poisoned")
                .needed
                .insert(full_key);
            return Ok(None);
        }
        // Match the tree-root budget so an undeletable first batch cannot
        // consume every removal slot and reset the scan cursor at EOF.
        let limit = self.scans.min(TREE_ROOTS_PER_PASS);
        let entry = dir.entry(None).map_err(|_| "directory_stat_failed")?;
        let identity = (entry.device, entry.inode);
        let mut registry = scans().lock().expect("scan lock is not poisoned");
        if registry
            .active
            .get(&full_key)
            .is_some_and(|scan| scan.identity != identity)
        {
            registry.active.remove(&full_key);
            registry.done.remove(&full_key);
            registry.needed.insert(full_key.clone());
        }
        let completed_before = registry.done.contains(&full_key);
        if !registry.active.contains_key(&full_key) {
            if registry.active.len() >= 64
                && let Some(oldest) = registry
                    .active
                    .iter()
                    .min_by_key(|(_, scan)| scan.last_used)
                    .map(|(name, _)| name.clone())
            {
                registry.active.remove(&oldest);
                // A vanished directory must not leave an orphaned needed
                // key holding the round open forever. Its parent will be
                // rechecked in the next round if the path still exists.
                if !registry.done.contains(&oldest) {
                    registry.needed.remove(&oldest);
                    self.pending = true;
                }
            }
            let scan = match dir.scan() {
                Ok(scan) => scan,
                Err(_) => {
                    registry.needed.remove(&full_key);
                    return Err("directory_open_failed");
                }
            };
            registry.active.insert(
                full_key.clone(),
                LiveScan {
                    identity,
                    scan,
                    last_used: Instant::now(),
                },
            );
        }
        let current = registry.active.get_mut(&full_key).expect("inserted scan");
        current.last_used = Instant::now();
        let result = current.scan.next_batch(limit);
        match result {
            Ok((names, done)) => {
                self.scans -= names.len().max(1);
                if done {
                    registry.active.remove(&full_key);
                    registry.done.insert(full_key.clone());
                    registry.needed.remove(&full_key);
                } else if !completed_before {
                    registry.needed.insert(full_key.clone());
                    self.pending = true;
                }
                Ok(Some(names))
            }
            Err(_) => {
                registry.active.remove(&full_key);
                registry.needed.remove(&full_key);
                Err("directory_read_failed")
            }
        }
    }

    /// Reports whether this directory still has entries in its live scan.
    fn pending_for(&self, key: &str) -> bool {
        scans()
            .lock()
            .expect("scan lock is not poisoned")
            .active
            .contains_key(&format!("{}:{key}", self.home_key))
    }

    /// Forgets a completed tree after its verified directory inode was removed.
    fn forget_tree(&self, device: u64, inode: u64) {
        let key = format!("{}:tree:{device}:{inode}", self.home_key);
        let mut registry = scans().lock().expect("scan lock is not poisoned");
        registry.active.remove(&key);
        registry.done.remove(&key);
        registry.needed.remove(&key);
    }

    /// Completes the round after EOF, or errors on a namespace failure or registry overflow.
    fn finish(&self) -> Result<bool> {
        let prefix = format!("{}:", self.home_key);
        let mut registry = scans().lock().expect("scan lock is not poisoned");
        if registry.done.len() + registry.needed.len() > ROUND_KEYS_LIMIT {
            registry.active.retain(|key, _| !key.starts_with(&prefix));
            registry.done.retain(|key| !key.starts_with(&prefix));
            registry.needed.retain(|key| !key.starts_with(&prefix));
            return Err(invalid("filesystem retention round exceeds bound"));
        }
        if self.failed {
            return Err(invalid("filesystem retention scan incomplete"));
        }
        let unfinished = self.pending
            || registry.needed.iter().any(|key| key.starts_with(&prefix))
            || registry
                .active
                .keys()
                .any(|key| key.starts_with(&prefix) && !registry.done.contains(key));
        if !unfinished {
            registry.active.retain(|key, _| !key.starts_with(&prefix));
            registry.done.retain(|key| !key.starts_with(&prefix));
            registry.needed.retain(|key| !key.starts_with(&prefix));
        }
        Ok(unfinished)
    }
}

/// Runs one bounded filesystem retention pass for `home` at Unix time `now`.
///
/// Returns the removed-entry count, or one when traversal needs another pass
/// without having removed an entry. Zero means the pass found no actionable work. Each
/// pass removes at most a fixed number of tree roots and unlinks, so a huge
/// tree drains over successive passes instead of blocking one call; partially
/// removed trees stay eligible because eligibility comes from immutable names
/// and durable markers, never from timestamps the removal itself refreshes.
/// The store is only read with short bounded queries between filesystem work,
/// never inside a write transaction. The same pass runs one bounded
/// reference-aware collection over the shared managed-asset store, under its
/// own nonblocking publish lock, so a busy publisher never delays the rest of
/// retention. Callers should rerun after one second while work remains and
/// hourly when idle; database expiry keeps its own independent schedule.
pub async fn sweep_on<B: crate::runtime_storage::LayoutBackend>(
    home: &Path,
    now: f64,
    store: &mut B,
) -> Result<usize> {
    sweep_inner(home, now, store, false).await
}

/// Runs the same retention proof for group-shared execution artifacts, letting
/// the filesystem decide whether files created by another account are removable.
pub async fn sweep_shared_on<B: crate::runtime_storage::LayoutBackend>(
    home: &Path,
    now: f64,
    store: &mut B,
) -> Result<usize> {
    sweep_inner(home, now, store, true).await
}

/// Reclaims expired run homes owned by this worker using shared-store evidence.
///
/// `configured_paths` comes from the current validated broker configuration;
/// resolving it again under this account protects private symlink targets.
/// Invalid path evidence or incomplete store evidence stops the pass.
pub fn sweep_account_runtime(
    home: &Path,
    now: f64,
    store: &mut Store,
    configured_paths: &[PathBuf],
) -> Result<usize> {
    if !now.is_finite() || now < STORAGE_SECONDS {
        return Err(invalid("filesystem retention requires a finite Unix time"));
    }
    let root = fs::Dir::open(home)?;
    let identity = root.entry(None)?;
    if identity.kind != fs::EntryType::Directory || identity.uid != euid() {
        return Err(invalid("runtime retention requires an owned directory"));
    }
    let mut proof = store.storage_protection_snapshot()?;
    for path in configured_paths {
        let Some(text) = path.to_str().filter(|path| Path::new(path).is_absolute()) else {
            return Err(invalid("invalid configured path evidence"));
        };
        proof.protect_path(text);
        protect_existing_ancestor(&mut proof, path);
    }
    let mut pass = Pass::new(home, &root)?;
    if let Some(runs) = open_owned(&root, "runs")
        && let Some(names) = pass.list(&runs, "account-runs")
    {
        for name in names {
            if pass.roots == 0 {
                break;
            }
            let Some(id) = name.to_str() else { continue };
            let Some(created) = run_id_created(id) else {
                continue;
            };
            if !older_than(created, now, STORAGE_SECONDS)
                && !count_retired(store, proof.count_boundary(), id, created)
            {
                continue;
            }
            let candidate = home.join("runs").join(id);
            if proof.retains(id, &candidate) {
                continue;
            }
            remove_root(&runs, id, false, &mut pass, false, None);
        }
    }
    let more = pass.finish()?;
    Ok(pass.removed + usize::from(more && pass.removed == 0))
}

/// Protects a missing configured leaf through its nearest resolvable ancestor.
fn protect_existing_ancestor(proof: &mut StorageProtection, path: &Path) {
    let mut ancestor = path;
    let mut suffix = Vec::new();
    loop {
        match ancestor.canonicalize() {
            Ok(mut resolved) => {
                for component in suffix.into_iter().rev() {
                    resolved.push(component);
                }
                if let Some(path) = resolved.to_str() {
                    proof.protect_path(path);
                }
                return;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (Some(name), Some(parent)) = (ancestor.file_name(), ancestor.parent()) else {
                    return;
                };
                suffix.push(name.to_os_string());
                ancestor = parent;
            }
            Err(_) => return,
        }
    }
}

/// Runs one bounded retention pass with its selected execution-artifact policy.
async fn sweep_inner<B: crate::runtime_storage::LayoutBackend>(
    home: &Path,
    now: f64,
    store: &mut B,
    shared: bool,
) -> Result<usize> {
    if !now.is_finite() || now < LOG_SECONDS {
        return Err(invalid("filesystem retention requires a finite Unix time"));
    }
    let root = fs::Dir::open(home)?;
    let identity = root.entry(None)?;
    if identity.kind != fs::EntryType::Directory || identity.uid != euid() {
        return Err(invalid(
            "filesystem retention requires an owned home directory",
        ));
    }
    let mut proof = store.storage_protection()?;
    let (config, harness_homes) = current_config(home, &root)
        .ok_or_else(|| invalid("current configuration cannot prove filesystem retention safety"))?;
    collect_config_paths(&config, &mut proof);
    for base in &harness_homes {
        if let Some(path) = base.to_str() {
            proof.protect_path(path);
        }
    }
    let mut pass = Pass::new(home, &root)?;
    run_directories(home, &root, now, &proof, store.reader(), &mut pass, shared);
    let mut seen = BTreeSet::new();
    default_runtime_directories(
        home,
        &root,
        now,
        &proof,
        store.reader(),
        &mut pass,
        &mut seen,
    );
    let mut eviction_roots: Vec<_> = harness_homes.iter().map(|base| base.join("runs")).collect();
    if let Some(runtimes) = config.get("runtimes").and_then(toml::Value::as_table) {
        eviction_roots.extend(runtimes.values().filter_map(|runtime| {
            runtime
                .get("home")
                .and_then(toml::Value::as_str)
                .map(|base| Path::new(base).join("runs"))
        }));
    }
    let protected: Vec<_> = proof.protected_paths().collect();
    let (evicted, eviction_backlog) =
        crate::cold_home::sweep(store, home, now, &eviction_roots, &protected)
            .await
            .unwrap_or_else(|error| {
                crate::cold_home::log_failure(&home.to_string_lossy(), &error);
                (0, false)
            });
    pass.removed += evicted;
    for base in harness_homes {
        if let Ok(dir) = fs::Dir::open_searchable(&base) {
            sweep_runtime_runs(
                &base,
                &dir,
                now,
                &proof,
                store.reader(),
                &mut pass,
                &mut seen,
            );
        }
    }
    standalone_backups(home, &root, now, &proof, &mut pass);
    migration_snapshots(home, &root, now, &proof, &mut pass);
    config_profile_backups(home, &root, now, &config, &proof, &mut pass);
    aged_logs(home, &root, now, &proof, &mut pass);
    // Shared-store collection reports its own backlog and never fails the
    // retention pass: a busy publish lock or incomplete evidence simply
    // retries on the next cycle, while everything above still makes progress.
    let collected = crate::storage_gc::sweep_on(store, home, crate::storage_gc::Mode::Apply)
        .await
        .map(|outcome| (outcome.removed(), outcome.backlog()))
        .unwrap_or((0, true));
    pass.removed += collected.0;
    if pass.removed > 0
        && let Some(logger) = logging::configured()
    {
        logger.log(
            logging::Level::Debug,
            &format!("housekeeping removed={}", pass.removed),
        );
    }
    let more = pass.finish()?;
    Ok(pass.removed + usize::from((more || collected.1 || eviction_backlog) && pass.removed == 0))
}

/// True when one canonical run id's encoded creation is older than the cutoff.
fn older_than(created: f64, now: f64, window: f64) -> bool {
    created.is_finite() && now - created > window
}

/// Reads the current configuration and its expanded harness homes through the home descriptor.
/// Absence, invalid TOML, or an oversized file gives no deletion proof.
fn current_config(home: &Path, root: &fs::Dir) -> Option<(toml::Value, BTreeSet<PathBuf>)> {
    let bytes = root
        .optional(Path::new("config.toml"), 1024 * 1024)
        .ok()??;
    let text = std::str::from_utf8(&bytes).ok()?;
    let raw: toml::Value = toml::from_str(text).ok()?;
    if let Ok(config) = ProviderConfig::parse(text, home) {
        let homes = config
            .harnesses
            .into_values()
            .map(|harness| harness.home)
            .collect();
        Some((raw, homes))
    } else {
        // Match the schema-1 loader's retired runtime handling and validate
        // the same bytes before they can authorize filesystem deletion.
        let mut parsed = raw.clone();
        if let Some(runtimes) = parsed
            .get_mut("runtimes")
            .and_then(toml::Value::as_table_mut)
        {
            runtimes.remove("opencode");
        }
        let rewritten = toml::to_string(&parsed).ok()?;
        let mut legacy: Config = toml::from_str(&rewritten).ok()?;
        legacy.validate(home).ok()?;
        Some((raw, BTreeSet::new()))
    }
}

/// Adds absolute paths and file credential references from the parsed live configuration.
fn collect_config_paths(value: &toml::Value, proof: &mut StorageProtection) {
    match value {
        toml::Value::String(text) => proof.protect_path(text),
        toml::Value::Array(values) => {
            for value in values {
                collect_config_paths(value, proof);
            }
        }
        toml::Value::Table(values) => {
            for value in values.values() {
                collect_config_paths(value, proof);
            }
        }
        _ => {}
    }
}

/// Returns every absolute path the current configuration names.
///
/// Shared-store collection shares this evidence with retention: a service
/// command, working directory or credential file may point directly into a
/// shared tree or payload, so the live configuration pins those objects
/// exactly as the frozen identities and service definitions do. A home with
/// no configuration file has no configuration references, which is proof; a
/// configuration that exists but cannot be read or parsed is **not** proof of
/// an empty set — it is uncertainty, returned as an error so the caller
/// retains everything and retries.
pub fn config_paths(home: &Path) -> Result<Vec<PathBuf>> {
    let root = fs::Dir::open(home)?;
    let bytes = root
        .optional(Path::new("config.toml"), 1024 * 1024)?
        .ok_or_else(|| invalid("current configuration cannot prove store safety"))?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| invalid("current configuration is not valid UTF-8"))?;
    let _raw: toml::Value = toml::from_str(text)
        .map_err(|_| invalid("current configuration cannot prove store safety"))?;
    let (config, _) = current_config(home, &root)
        .ok_or_else(|| invalid("current configuration cannot prove store safety"))?;
    let mut proof = agent_run_store::retention::StorageProtection::empty();
    collect_config_paths(&config, &mut proof);
    Ok(proof.protected_paths().map(Path::to_path_buf).collect())
}

/// Reports an exact live configuration string or path-basename reference.
fn config_references(value: &toml::Value, name: &str) -> bool {
    match value {
        toml::Value::String(text) => {
            text == name
                || Path::new(text.strip_prefix("file:").unwrap_or(text))
                    .file_name()
                    .is_some_and(|part| part == name)
        }
        toml::Value::Array(values) => values.iter().any(|value| config_references(value, name)),
        toml::Value::Table(values) => values.values().any(|value| config_references(value, name)),
        _ => false,
    }
}

/// True when the pass-wide count boundary proves a tree's lineage ranks
/// outside the protected set and a fresh indexed read finds no admitted row
/// owning it.
///
/// `boundary` is the snapshot's newest-hundredth session boundary (`None`
/// below the cap proves nothing), `created` is the tree's encoded creation,
/// and the row check runs only after the tree was observed on disk, so an
/// admission landing after the snapshot still wins. Any store error counts
/// as "not retired": the tree stays and the next pass retries.
fn count_retired(store: &Store, boundary: Option<f64>, id: &str, created: f64) -> bool {
    boundary.is_some_and(|boundary| created < boundary)
        && matches!(store.run_admitted(id), Ok(false))
}

/// Removes orphan `agents/<id>` trees.
///
/// A tree qualifies only when its canonical id encodes a creation older than
/// fourteen days, or when the pass can prove it count-retired: the snapshot's
/// count boundary exists (see [`StorageProtection::count_boundary`]), the id
/// predates it, and no agents row for the id exists as of a fresh indexed
/// read taken after this pass observed the tree (see [`Store::run_admitted`]).
/// That fresh row check is what makes the decision admission-safe — a run
/// admitted in the same wall-clock second as the pass, an id generated before
/// its admission, or a rolled-back clock all still resolve through the
/// durable row rather than the id's second-resolution timestamp — and the
/// pass-wide boundary is what keeps the per-tree check to one primary-key
/// lookup instead of a ranking scan per candidate. Together they let
/// count-expired trees of any age reclaim, at or after the database has
/// converged to exactly the newest hundred sessions, instead of waiting out
/// the fourteen-day orphan window. Either way the protection snapshot must
/// also prove no retained row owns the id or references the exact path
/// (covering resumed children and identities that embed `runtime_home`).
/// A tree whose recency the store cannot prove keeps the age rule. Read
/// failures fail closed and retain the tree.
fn run_directories(
    home: &Path,
    root: &fs::Dir,
    now: f64,
    proof: &StorageProtection,
    store: &Store,
    pass: &mut Pass,
    shared: bool,
) {
    let boundary = proof.count_boundary();
    let Some(agents) = open_owned(root, "agents") else {
        return;
    };
    let Some(names) = pass.list(&agents, "agents") else {
        return;
    };
    for name in names {
        if pass.roots == 0 {
            return;
        }
        let Some(id) = name.to_str() else { continue };
        let Some(created) = run_id_created(id) else {
            continue;
        };
        if pass.unlinks > 0
            && let Ok(removed) = compact_process_artifacts(home, &store.conn, id, pass.unlinks)
        {
            pass.unlinks -= removed;
            pass.removed += removed;
        }
        let expired = older_than(created, now, STORAGE_SECONDS)
            || count_retired(store, boundary, id, created);
        if !expired {
            // A finished lineage releases its workdir scratch long before its history expires.
            if let Some(agent) = open_owned(&agents, id) {
                collect_workdir_scratch(&agent, id, now, false, store, pass);
            }
            continue;
        }
        if proof.retains(id, &home.join("agents").join(id)) {
            continue;
        }
        let Some(agent) = open_owned(&agents, id) else {
            warn_run_retention(id, "root_open_or_owner");
            continue;
        };
        if collect_worker_temp(&agent, id, proof, store, pass)
            && collect_workdir_scratch(&agent, id, now, true, store, pass)
        {
            remove_root(&agents, id, false, pass, shared, None);
        }
    }
}

/// Discovers default runtime namespaces within the shared pass budget.
fn default_runtime_directories(
    home: &Path,
    root: &fs::Dir,
    now: f64,
    proof: &StorageProtection,
    store: &Store,
    pass: &mut Pass,
    seen: &mut BTreeSet<(u64, u64)>,
) {
    let Ok(identity) = root.entry(None) else {
        return;
    };
    let device = identity.device;
    let Some(runtimes) = open_owned(root, "runtimes") else {
        return;
    };
    if runtimes.check_worker_temp_mount(device).is_err() {
        return;
    }
    let Some(names) = pass.list(&runtimes, "runtimes") else {
        return;
    };
    for runtime in names {
        let Some(runtime) = runtime.to_str() else {
            continue;
        };
        let Some(runtime_dir) = open_owned(&runtimes, runtime) else {
            continue;
        };
        if runtime_dir.check_worker_temp_mount(device).is_err() {
            continue;
        }
        let Some(bases) = pass.list(&runtime_dir, &format!("runtime:{runtime}")) else {
            continue;
        };
        for base in bases {
            let Some(base) = base.to_str() else { continue };
            if !is_runtime_base(base) {
                continue;
            }
            let Some(base_dir) = open_owned(&runtime_dir, base) else {
                continue;
            };
            if base_dir.check_worker_temp_mount(device).is_err() {
                continue;
            }
            let path = home.join("runtimes").join(runtime).join(base);
            sweep_runtime_runs(&path, &base_dir, now, proof, store, pass, seen);
        }
    }
}

/// Reclaims direct run children once per namespace, using fresh admission evidence.
fn sweep_runtime_runs(
    base_path: &Path,
    base: &fs::Dir,
    now: f64,
    proof: &StorageProtection,
    store: &Store,
    pass: &mut Pass,
    seen: &mut BTreeSet<(u64, u64)>,
) {
    if pass.roots == 0 || pass.unlinks == 0 {
        return;
    }
    let Ok(identity) = base.entry(None) else {
        return;
    };
    if identity.uid != euid() || base.check_worker_temp_mount(identity.device).is_err() {
        return;
    }
    let Some(runs) = open_owned(base, "runs") else {
        return;
    };
    let Ok(entry) = runs.entry(None) else {
        return;
    };
    if runs.check_worker_temp_mount(identity.device).is_err()
        || !seen.insert((entry.device, entry.inode))
    {
        return;
    }
    let key = format!("runtime-runs:{}:{}", entry.device, entry.inode);
    let Some(names) = pass.list(&runs, &key) else {
        return;
    };
    let path = base_path.join("runs");
    for name in names {
        let Some(id) = name.to_str() else { continue };
        let Some(created) = run_id_created(id) else {
            continue;
        };
        if !older_than(created, now, STORAGE_SECONDS)
            && !proof
                .count_boundary()
                .is_some_and(|boundary| created < boundary)
        {
            continue;
        }
        if proof.retains(id, &path.join(id)) || !matches!(store.run_admitted(id), Ok(false)) {
            continue;
        }
        remove_root(&runs, id, false, pass, false, Some(entry.device));
    }
}

/// Collects the account-owned external leaves recorded under shared agent
/// homes. The broker retains those marker files until the owning worker runs.
pub fn sweep_account_worker_temps(
    home: &Path,
    store: &mut Store,
    configured_paths: &[PathBuf],
) -> Result<usize> {
    let root = fs::Dir::open_searchable(home)?;
    let agents = match root.subdir(Path::new("agents")) {
        Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(0);
        }
        result => result?,
    };
    let mut proof = store.storage_protection_snapshot()?;
    for path in configured_paths {
        if let Some(text) = path.to_str() {
            proof.protect_path(text);
        }
        protect_existing_ancestor(&mut proof, path);
    }
    let mut pass = Pass::new(home, &root)?;
    if let Some(names) = pass.list(&agents, "account-worker-temp") {
        for name in names {
            let Some(id) = name.to_str() else { continue };
            if let Ok(agent) = agents.subdir(Path::new(id)) {
                collect_worker_temp(&agent, id, &proof, store, &mut pass);
            }
        }
    }
    // A scan with more entries needs another pass even if none qualified yet.
    Ok(pass.removed.max(usize::from(pass.finish()?)))
}

/// Returns true when the external temp record is absent or reclamation is complete.
fn collect_worker_temp(
    agent: &fs::Dir,
    id: &str,
    proof: &StorageProtection,
    store: &Store,
    pass: &mut Pass,
) -> bool {
    let record = match crate::worker_temp::recorded(agent) {
        Ok(Some(record)) => record,
        Ok(None) => return true,
        Err(_) => return false,
    };
    let Ok(agent_id) = id.parse() else {
        return false;
    };
    if pass.roots == 0
        || pass.unlinks == 0
        || proof.retains(id, &record.path)
        || !matches!(store.run_admitted(id), Ok(false))
    {
        return false;
    }
    let name = Path::new(id);
    match record.open_leaf(&agent_id, true) {
        Ok(Some((parent, leaf))) => {
            let Ok(entry) = leaf.entry(None) else {
                return false;
            };
            pass.roots -= 1;
            let device = parent.entry(None).map_or(u64::MAX, |entry| entry.device);
            if leaf.check_worker_temp_mount(device).is_err() {
                warn_run_retention(id, "worker_temp_mount_boundary");
                return false;
            }
            if leaf.restore_owner_access().is_err() {
                warn_run_retention(id, "worker_temp_permissions");
                return false;
            }
            match drain(
                &leaf,
                false,
                0,
                pass,
                false,
                DrainBoundary::WorkerTemp(entry.device),
            ) {
                Ok(true) => {}
                Ok(false) => return false,
                Err(reason) => {
                    warn_run_retention(id, reason);
                    return false;
                }
            }
            if !parent.entry(Some(name)).is_ok_and(|current| {
                record.matches(&current)
                    && (current.device, current.inode) == (entry.device, entry.inode)
            }) || parent.remove_directory(name).is_err()
            {
                return false;
            }
            pass.removed += 1;
            pass.forget_tree(entry.device, entry.inode);
        }
        Ok(None) => {}
        Err(_) => {
            warn_run_retention(id, "worker_temp_identity_or_access");
            return false;
        }
    }
    if agent.remove(Path::new(crate::worker_temp::RECORD)).is_err() {
        return false;
    }
    pass.removed += 1;
    true
}

/// Removes the per-agent scratch leaf Run created in a workdir.
///
/// Returns true when no record remains (absent, removed, or nothing of ours
/// left at the recorded name) and false on deferral. Before history expiry the
/// leaf goes only once the whole lineage is terminal with confirmed cleanup
/// and [`crate::workdir_scratch::GRACE_SECONDS`] have passed since its last
/// finish; a launch preparing the leaf holds the lineage lock and defers it.
/// At expiry (`retired`) a refused leaf is abandoned so the agent tree can go.
/// Only the recorded identity is drained, without crossing mounts or
/// following links; the emptied `.scratch` is removed only when this lineage
/// created it.
fn collect_workdir_scratch(
    agent: &fs::Dir,
    id: &str,
    now: f64,
    retired: bool,
    store: &Store,
    pass: &mut Pass,
) -> bool {
    use crate::workdir_scratch as scratch;
    let record = match scratch::recorded(agent) {
        Ok(Some(record)) => record,
        Ok(None) => return true,
        Err(_) => {
            warn_run_retention(id, "workdir_scratch_record");
            return retired;
        }
    };
    let Ok(agent_id) = id.parse::<AgentId>() else {
        return false;
    };
    let Ok(Some(_lock)) = scratch::lock(agent, false) else {
        return false;
    };
    if !retired {
        match scratch::lineage_idle_since(&store.conn, id) {
            Ok(Some(finished)) if now - finished >= scratch::GRACE_SECONDS => {}
            _ => return false,
        }
    }
    if pass.roots == 0 || pass.unlinks == 0 {
        return false;
    }
    match record.open_for_retention(&agent_id) {
        Ok(Some(target)) => {
            pass.roots -= 1;
            let name = Path::new(id);
            let device = target.entry.device;
            match drain(
                &target.leaf,
                false,
                0,
                pass,
                false,
                DrainBoundary::WorkerTemp(device),
            ) {
                Ok(true) => {}
                Ok(false) => return false,
                Err(reason) => {
                    warn_run_retention(id, reason);
                    return retired && agent.remove(Path::new(scratch::RECORD)).is_ok();
                }
            }
            if !target.scratch.entry(Some(name)).is_ok_and(|current| {
                record.matches(&current)
                    && (current.device, current.inode) == (device, target.entry.inode)
            }) || target.scratch.remove_directory(name).is_err()
            {
                return false;
            }
            pass.removed += 1;
            pass.forget_tree(device, target.entry.inode);
            let parent = Path::new(scratch::SCRATCH);
            if target
                .scratch
                .entry(None)
                .is_ok_and(|entry| record.created(&entry))
                && target.root.entry(Some(parent)).is_ok_and(|entry| {
                    target.scratch.entry(None).is_ok_and(|opened| {
                        (opened.device, opened.inode) == (entry.device, entry.inode)
                    })
                })
                && target.root.remove_directory(parent).is_ok()
            {
                pass.removed += 1;
            }
        }
        Ok(None) => {}
        Err(_) => {
            warn_run_retention(id, "workdir_scratch_identity_or_access");
            if !retired {
                return false;
            }
        }
    }
    if agent.remove(Path::new(scratch::RECORD)).is_err() {
        return false;
    }
    pass.removed += 1;
    true
}

/// Recognizes runtime home bases: `home` and labelled `home@<account>` forms.
fn is_runtime_base(name: &str) -> bool {
    match name.strip_prefix("home") {
        None => false,
        Some("") => true,
        Some(rest) => match rest.strip_prefix('@') {
            Some(label) => !label.is_empty() && !label.contains('@'),
            None => false,
        },
    }
}

/// Expires timestamped `standalone/backups` entries after fourteen days.
///
/// The persistent installer lock is acquired nonblocking and held for the
/// pass. A missing, corrupt, pending or unknown deployment journal blocks
/// deletion; completed backups may expire, including the latest completed
/// backup. Installed releases and `current` are never touched.
fn standalone_backups(
    home: &Path,
    root: &fs::Dir,
    now: f64,
    proof: &StorageProtection,
    pass: &mut Pass,
) {
    let Some(standalone) = open_owned(root, "standalone") else {
        return;
    };
    // The install lock persists after installation: hold the same advisory lock
    // while judging backups instead of treating its mere presence as activity.
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(home.join("standalone/.install.lock"));
    let Ok(lock) = lock else { return };
    if lock.try_lock_exclusive().is_err() {
        return;
    }
    let deploy_lock = match standalone.entry(Some(Path::new("deploy.lock"))) {
        Ok(_) => {
            let Ok(file) = OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
                .open(home.join("standalone/deploy.lock"))
            else {
                return;
            };
            if file.try_lock_exclusive().is_err() {
                return;
            }
            Some(file)
        }
        Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return,
    };
    let _guards = (lock, deploy_lock);
    match standalone.optional(Path::new("deploy.json"), 8192) {
        Ok(None) => {}
        Ok(Some(bytes)) => {
            let Ok(journal) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
                return;
            };
            let Some(phase) = journal.get("phase").and_then(serde_json::Value::as_str) else {
                return;
            };
            if !matches!(
                phase,
                "committed" | "recovered" | "rolled_forward" | "rolled_back"
            ) {
                return;
            }
        }
        Err(_) => return,
    }
    let Some(backups) = open_owned(&standalone, "backups") else {
        return;
    };
    let Some(names) = pass.list(&backups, "standalone/backups") else {
        return;
    };
    for name in names {
        if pass.roots == 0 {
            return;
        }
        let Some(name) = name.to_str() else { continue };
        let Some(created) = stamp_created(name) else {
            continue;
        };
        if !older_than(created, now, STORAGE_SECONDS) {
            continue;
        }
        if proof.retains("", &home.join("standalone/backups").join(name)) {
            continue;
        }
        remove_root(&backups, name, false, pass, false, None);
    }
}

/// Applied migration snapshots kept regardless of age; older applied ones are
/// removed by the next retention pass (the first runs at broker startup).
pub const MIGRATION_SNAPSHOTS_KEPT: usize = 2;

/// Expires completed migration snapshots and their applied markers.
///
/// Eligibility requires the sibling `<snapshot>.applied.json` marker; while
/// `migrations/in-progress.json` exists nothing in the category is touched, so
/// neither an unapplied snapshot nor one an unfinished migration, recovery or
/// rollback references is ever eligible. An applied snapshot expires after
/// [`STORAGE_SECONDS`] or once [`MIGRATION_SNAPSHOTS_KEPT`] newer applied
/// snapshots exist. A bounded listing can only see fewer newer snapshots than
/// exist, so it never removes one of the newest.
/// A snapshot directory must carry `COMPLETE`, or be empty after a prior
/// COMPLETE-last partial drain. Snapshots are
/// owner-read-only (`0500`/`0400`); write permission is restored only on the
/// descriptor of the already-judged-disposable directory. If a crash removes
/// the snapshot but not its marker, a later pass unlinks just the marker, so
/// partial passes always resume safely.
fn migration_snapshots(
    home: &Path,
    root: &fs::Dir,
    now: f64,
    proof: &StorageProtection,
    pass: &mut Pass,
) {
    let Some(migrations) = open_owned(root, "migrations") else {
        return;
    };
    if migrations
        .entry(Some(Path::new("in-progress.json")))
        .is_ok()
    {
        return;
    }
    let Some(names) = pass.list(&migrations, "migrations") else {
        return;
    };
    let mut applied: Vec<(f64, &str)> = names
        .iter()
        .filter_map(|name| name.to_str()?.strip_suffix(".applied.json"))
        .filter_map(|marker| Some((migration_created(marker)?, marker)))
        .collect();
    applied.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.cmp(a.1)));
    let newest: BTreeSet<&str> = applied
        .iter()
        .take(MIGRATION_SNAPSHOTS_KEPT)
        .map(|(_, marker)| *marker)
        .collect();
    for name in &names {
        let Some(name) = name.to_str() else { continue };
        let Some(marker) = name.strip_suffix(".applied.json") else {
            continue;
        };
        if pass.files == 0 {
            return;
        }
        let Some(created) = migration_created(marker) else {
            continue;
        };
        if !older_than(created, now, STORAGE_SECONDS) && newest.contains(marker) {
            continue;
        }
        if proof.retains("", &home.join("migrations").join(marker))
            || proof.retains("", &home.join("migrations").join(name))
        {
            continue;
        }
        let snapshot = PathBuf::from(marker);
        match migrations.entry(Some(&snapshot)) {
            Ok(entry) => {
                let empty_after_partial = migrations
                    .subdir(&snapshot)
                    .ok()
                    .and_then(|dir| dir.list_batch(1).ok())
                    .is_some_and(|(names, done)| done && names.is_empty());
                if entry.kind == fs::EntryType::Directory
                    && entry.uid == euid()
                    && (empty_after_partial
                        || migrations
                            .entry(Some(&snapshot.join("COMPLETE")))
                            .is_ok_and(|complete| {
                                complete.kind == fs::EntryType::File && complete.uid == euid()
                            }))
                {
                    remove_root(&migrations, marker, true, pass, false, None);
                }
            }
            // The snapshot is already gone; finish by removing its marker.
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                remove_owned_file(&migrations, name, now, STORAGE_SECONDS, pass);
            }
            // Unknown snapshot state fails closed and retains the marker.
            Err(_) => {}
        }
    }
}

/// Expires recognized obsolete configuration and profile backups after fourteen days.
///
/// Recognized shapes are `config.toml.bak[.<suffix>]`, `config.toml.orig`,
/// `config.toml.target-<suffix>` at the home root and `*.md.bak[.<suffix>]`
/// inside `profiles`/`profiles-v2`. A candidate whose name the current
/// `config.toml` still references is retained, protecting active
/// configuration and account credential wiring; live configuration,
/// profiles and account data never match these shapes.
fn config_profile_backups(
    home: &Path,
    root: &fs::Dir,
    now: f64,
    config: &toml::Value,
    proof: &StorageProtection,
    pass: &mut Pass,
) {
    let Some(names) = pass.list(root, "config-home") else {
        return;
    };
    for name in names {
        if pass.files == 0 {
            return;
        }
        let Some(name) = name.to_str() else { continue };
        if !is_config_backup(name)
            || config_references(config, name)
            || proof.retains("", &home.join(name))
        {
            continue;
        }
        remove_owned_file(root, name, now, STORAGE_SECONDS, pass);
    }
    for profiles in ["profiles", "profiles-v2"] {
        let Some(dir) = open_owned(root, profiles) else {
            continue;
        };
        let Some(names) = pass.list(&dir, &format!("profiles:{profiles}")) else {
            continue;
        };
        for name in names {
            if pass.files == 0 {
                return;
            }
            let Some(name) = name.to_str() else { continue };
            if !is_profile_backup(name)
                || config_references(config, name)
                || proof.retains("", &home.join(profiles).join(name))
            {
                continue;
            }
            remove_owned_file(&dir, name, now, STORAGE_SECONDS, pass);
        }
    }
}

/// Recognizes profile backup names: `<profile>.md.bak[.<suffix>]`.
fn is_profile_backup(name: &str) -> bool {
    match name.find(".md.bak") {
        Some(at) => {
            let suffix = &name[at + ".md.bak".len()..];
            suffix.is_empty()
                || ((suffix.starts_with('.') || suffix.starts_with('-'))
                    && suffix.len() > 1
                    && suffix[1..]
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'))
        }
        None => false,
    }
}

/// Recognizes home-root configuration backup names this codebase creates.
fn is_config_backup(name: &str) -> bool {
    (name == "config.toml.bak"
        || name.starts_with("config.toml.bak.")
        || name.starts_with("config.toml.bak-"))
        || name == "config.toml.orig"
        || name.starts_with("config.toml.target-")
}

/// Expires aged operational log files after thirty days.
///
/// Only direct UTC-daily files are eligible. The logger reopens the current
/// day's file before its next write, so an old dated inode cannot receive a
/// future line. Undated legacy component and launchd stdout/stderr files are
/// retained: age or an advisory lock cannot prove a writer closed them.
fn aged_logs(home: &Path, root: &fs::Dir, now: f64, proof: &StorageProtection, pass: &mut Pass) {
    let Some(logs) = open_owned(root, "logs") else {
        return;
    };
    let Some(names) = pass.list(&logs, "logs") else {
        return;
    };
    for name in names {
        if pass.files == 0 {
            return;
        }
        let Some(name) = name.to_str() else { continue };
        let Some(created) = daily_log_created(name) else {
            continue;
        };
        if !older_than(created, now, LOG_SECONDS) {
            continue;
        }
        if proof.retains("", &home.join("logs").join(name)) {
            continue;
        }
        remove_owned_file(&logs, name, now, LOG_SECONDS, pass);
    }
}

/// Parses one recognized daily component filename into its UTC midnight timestamp.
fn daily_log_created(name: &str) -> Option<f64> {
    let stem = name.strip_suffix(".log")?;
    let (component, date) = stem.rsplit_once('.')?;
    if !LOG_COMPONENTS.contains(&component) || !date.is_ascii() {
        return None;
    }
    let day = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
    Some(day.and_hms_opt(0, 0, 0)?.and_utc().timestamp() as f64)
}

/// Opens one direct child of `root` when it is an effective-user-owned directory.
fn open_owned(root: &fs::Dir, name: &str) -> Option<fs::Dir> {
    let rel = Path::new(name);
    let entry = root.entry(Some(rel)).ok()?;
    if entry.kind != fs::EntryType::Directory || entry.uid != euid() {
        return None;
    }
    let dir = root.subdir(rel).ok()?;
    match dir.entry(None) {
        Ok(current) if current.device == entry.device && current.inode == entry.inode => Some(dir),
        _ => None,
    }
}

/// Removes one recognized owned regular file older than `window` by last write.
fn remove_owned_file(dir: &fs::Dir, name: &str, now: f64, window: f64, pass: &mut Pass) {
    let rel = Path::new(name);
    let Ok(entry) = dir.entry(Some(rel)) else {
        return;
    };
    if entry.kind != fs::EntryType::File || entry.uid != euid() || entry.modified > now - window {
        return;
    }
    match dir.entry(Some(rel)) {
        Ok(current)
            if current.device == entry.device
                && current.inode == entry.inode
                && dir.remove(rel).is_ok() =>
        {
            pass.files -= 1;
            pass.removed += 1;
        }
        _ => {}
    }
}

/// Removes one judged-disposable directory tree through its parent, bounded by the pass.
///
/// The root's identity is re-verified on the opened descriptor; every entry is
/// then unlinked through no-follow parent descriptors with a fresh ownership
/// check, recursing only into owned real directories. A supplied device also
/// limits the traversal to the original mount. Special entries (FIFOs,
/// devices, sockets) inside a tree are left in place, so a tree holding one
/// stays recognizable but harmless. When the unlink budget runs out the tree
/// remains partially removed and eligible again on the next pass, because
/// eligibility never depends on timestamps this removal changes.
fn remove_root(
    parent: &fs::Dir,
    name: &str,
    preserve_complete: bool,
    pass: &mut Pass,
    shared: bool,
    device: Option<u64>,
) {
    if let Err(reason) = try_remove_root(parent, name, preserve_complete, pass, shared, device) {
        warn_run_retention(name, reason);
    }
}

/// Attempts a single eligible root and returns only static refusal categories.
fn try_remove_root(
    parent: &fs::Dir,
    name: &str,
    preserve_complete: bool,
    pass: &mut Pass,
    shared: bool,
    device: Option<u64>,
) -> std::result::Result<(), &'static str> {
    if pass.roots == 0 || pass.unlinks == 0 {
        return Ok(());
    }
    let rel = Path::new(name);
    let entry = parent.entry(Some(rel)).map_err(|_| "root_stat_failed")?;
    if entry.kind != fs::EntryType::Directory || entry.uid != euid() {
        return Err("root_type_or_owner");
    }
    let dir = parent.subdir(rel).map_err(|_| "root_open_failed")?;
    match dir.entry(None) {
        Ok(current) if current.device == entry.device && current.inode == entry.inode => {}
        _ => return Err("root_identity_changed"),
    }
    if device.is_some_and(|device| dir.check_worker_temp_mount(device).is_err()) {
        return Err("mount_boundary");
    }
    pass.roots -= 1;
    // Owner-read-only snapshot directories need write permission to unlink
    // their contents; this fchmod can only ever affect this owned descriptor.
    if !shared && dir.permit_owner_write().is_err() {
        return Err("root_permissions");
    }
    let boundary = device.map_or(DrainBoundary::Unrestricted, DrainBoundary::Runtime);
    if !drain(&dir, preserve_complete, 0, pass, shared, boundary)? {
        return Ok(());
    }
    if !parent.entry(Some(rel)).is_ok_and(|current| {
        current.device == entry.device
            && current.inode == entry.inode
            && current.uid == entry.uid
            && current.kind == fs::EntryType::Directory
    }) {
        return Err("root_identity_changed");
    }
    parent
        .remove_directory(rel)
        .map_err(|_| "root_unlink_failed")?;
    pass.removed += 1;
    pass.forget_tree(entry.device, entry.inode);
    Ok(())
}

/// Logs a refused run using only a canonical run id and a static category.
fn warn_run_retention(id: &str, reason: &'static str) {
    if let Some(logger) = logging::configured()
        && id.parse::<AgentId>().is_ok()
    {
        logger.log(
            logging::Level::Warning,
            &format!("housekeeping skipped run_id={id} reason={reason}"),
        );
    }
}

/// Mount and permission policy for recursively draining a tree.
#[derive(Clone, Copy)]
enum DrainBoundary {
    Unrestricted,
    Runtime(u64),
    WorkerTemp(u64),
}

impl DrainBoundary {
    /// Returns the device that bounds this tree, if one is required.
    fn device(self) -> Option<u64> {
        match self {
            Self::Unrestricted => None,
            Self::Runtime(device) | Self::WorkerTemp(device) => Some(device),
        }
    }
}

/// Drains one tree, returning true when empty, false on deferral, or a safe refusal category.
/// A device boundary forbids crossing mounts. Worker temp leaves also allow special entries.
fn drain(
    dir: &fs::Dir,
    preserve_complete: bool,
    depth: usize,
    pass: &mut Pass,
    shared: bool,
    boundary: DrainBoundary,
) -> std::result::Result<bool, &'static str> {
    let worker_temp = matches!(boundary, DrainBoundary::WorkerTemp(_));
    if depth >= 32 {
        return Err("tree_depth_limit");
    }
    let identity = dir.entry(None).map_err(|_| "directory_stat_failed")?;
    let key = format!("tree:{}:{}", identity.device, identity.inode);
    let Some(names) = pass.scan_batch(dir, &key)? else {
        return Ok(false);
    };
    let mut empty = true;
    let mut refused = None;
    for name in names {
        let rel = PathBuf::from(name);
        if preserve_complete && rel == Path::new("COMPLETE") {
            continue;
        }
        let entry = dir.entry(Some(&rel)).map_err(|_| "entry_stat_failed")?;
        if boundary
            .device()
            .is_some_and(|device| entry.device != device)
        {
            return Err("mount_boundary");
        }
        if entry.uid != euid()
            && !(shared && matches!(entry.kind, fs::EntryType::File | fs::EntryType::Symlink))
        {
            return Err("entry_owner");
        }
        match entry.kind {
            fs::EntryType::Special if !worker_temp => {
                refused.get_or_insert("special_entry");
            }
            fs::EntryType::File | fs::EntryType::Symlink | fs::EntryType::Special => {
                if pass.unlinks == 0 {
                    return Ok(false);
                }
                match dir.entry(Some(&rel)) {
                    Ok(current)
                        if current.device == entry.device
                            && current.inode == entry.inode
                            && current.kind == entry.kind => {}
                    _ => return Err("entry_identity_changed"),
                }
                dir.remove(&rel).map_err(|_| "entry_unlink_failed")?;
                pass.unlinks -= 1;
                pass.removed += 1;
            }
            fs::EntryType::Directory => {
                if pass.unlinks == 0 {
                    return Ok(false);
                }
                let child = if let DrainBoundary::WorkerTemp(device) = boundary {
                    dir.open_worker_temp_for_retention(&rel, &entry, device)
                } else {
                    dir.subdir(&rel)
                };
                let child = child.map_err(|_| "directory_open_or_mount_refused")?;
                match child.entry(None) {
                    Ok(current)
                        if current.device == entry.device && current.inode == entry.inode => {}
                    _ => return Err("entry_identity_changed"),
                }
                if let DrainBoundary::Runtime(device) = boundary
                    && child.check_worker_temp_mount(device).is_err()
                {
                    return Err("mount_boundary");
                }
                // Nested owner-read-only directories relax the same narrow way.
                let restored = if worker_temp {
                    child.restore_owner_access()
                } else if !shared {
                    child.permit_owner_write()
                } else {
                    Ok(())
                };
                restored.map_err(|_| "directory_permissions")?;
                match drain(&child, false, depth + 1, pass, shared, boundary) {
                    Ok(true) => {}
                    Ok(false) => {
                        empty = false;
                        continue;
                    }
                    Err(reason) => {
                        refused.get_or_insert(reason);
                        continue;
                    }
                }
                match dir.entry(Some(&rel)) {
                    Ok(current)
                        if current.device == entry.device
                            && current.inode == entry.inode
                            && current.kind == fs::EntryType::Directory => {}
                    _ => return Err("entry_identity_changed"),
                }
                if pass.unlinks == 0 {
                    return Ok(false);
                }
                if dir.remove_directory(&rel).is_err() {
                    refused.get_or_insert("directory_unlink_failed");
                } else {
                    pass.unlinks -= 1;
                    pass.removed += 1;
                    pass.forget_tree(entry.device, entry.inode);
                }
            }
        }
    }
    if let Some(reason) = refused {
        return Err(reason);
    }
    if pass.pending_for(&key) || !empty {
        return Ok(false);
    }
    if preserve_complete {
        // Earlier pages may have contained a retained special entry. A fresh
        // independent scan must prove the whole directory now contains only
        // COMPLETE before that recovery marker may be removed.
        let only_marker = dir.list_batch(2).is_ok_and(|(names, done)| {
            done && (names.is_empty() || (names.len() == 1 && names[0] == "COMPLETE"))
        });
        if !only_marker {
            return Ok(false);
        }
        let rel = Path::new("COMPLETE");
        match dir.entry(Some(rel)) {
            Ok(entry) if entry.kind == fs::EntryType::File && entry.uid == euid() => {
                if pass.unlinks == 0 {
                    return Ok(false);
                }
                match dir.entry(Some(rel)) {
                    Ok(current)
                        if current.device == entry.device && current.inode == entry.inode => {}
                    _ => return Err("entry_identity_changed"),
                }
                dir.remove(rel).map_err(|_| "marker_unlink_failed")?;
                pass.unlinks -= 1;
                pass.removed += 1;
            }
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err("entry_identity_changed"),
        }
    }
    Ok(true)
}

/// [`sweep_on`] over a raw store held under the caller's offline authority.
pub fn sweep(home: &Path, now: f64, store: &mut Store) -> Result<usize> {
    crate::runtime_storage::ready(sweep_on(home, now, store))
}

/// Drops recognized per-attempt process recovery details only after a committed compact summary.
/// Read-only database guards and descriptor-relative owned-file checks fail closed. Other artifacts,
/// including candidate answers, transcripts and unresolved command receipts, are retained.
/// Any active pin on the canonical root retains recovery details for the whole lineage.
/// A crash or removal failure leaves files for the next collection pass without changing outcome.
/// Handles at most budget files and returns the number removed or compacted; zero does nothing.
/// A failed execution's sealed candidate proof is retained in a receipt without the ownership list.
/// Invalid agent IDs are rejected before filesystem access.
pub fn compact_process_artifacts(
    home: &Path,
    conn: &rusqlite::Connection,
    id: &str,
    budget: usize,
) -> Result<usize> {
    let _: AgentId = id.parse()?;
    // A pin is committed atomically with its new root, before process evidence
    // exists, and release is permanent. Thus an unpinned existing lineage cannot
    // become pinned between this read and unlink. A future pin-existing operation
    // must revisit that filesystem race; a read-only guard would no longer suffice.
    let safe: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM events e JOIN agents a ON a.id=e.agent_id
        WHERE a.id=? AND e.kind='process_summary_v1' AND a.status IN ('succeeded','failed','cancelled','lost','timed_out')
        AND NOT EXISTS(SELECT 1 FROM history_pins hp WHERE hp.root_agent_id=COALESCE(NULLIF(a.root_agent_id,''),a.id) AND hp.released=0)
        AND NOT EXISTS(SELECT 1 FROM attempts t WHERE t.agent_id=a.id AND (t.ownership_active=1 OR t.phase IS NOT 'cleanup_complete' OR (COALESCE(json_extract(t.cleanup_proof_json,'$.confirmed'),0)!=1 AND NOT (COALESCE(json_extract(t.cleanup_proof_json,'$.never_spawned'),0)=1 AND t.process_identity IS NULL)))))",
        [id], |row| row.get(0))?;
    if !safe || budget == 0 {
        return Ok(0);
    }
    let failed: bool = conn.query_row(
        "SELECT status != 'succeeded' FROM agents WHERE id=?",
        [id],
        |row| row.get(0),
    )?;
    let directory = match fs::Dir::open(&home.join("agents").join(id)) {
        Ok(directory) => directory,
        Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(0);
        }
        Err(error) => return Err(error),
    };
    let attempts = conn
        .prepare("SELECT id FROM attempts WHERE agent_id=?")?
        .query_map([id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut removed = 0;
    for attempt in attempts {
        if removed == budget {
            break;
        }
        // Attempt IDs come from the database but must still be single filename components.
        if attempt.contains(['/', '\\']) || attempt == "." || attempt == ".." {
            continue;
        }
        let name = PathBuf::from(format!("recovery.{attempt}.json"));
        match directory.entry(Some(&name)) {
            Ok(entry) if entry.kind == fs::EntryType::File && entry.uid == euid() => {
                if failed {
                    let mut receipt: serde_json::Value =
                        serde_json::from_reader(directory.open_file(&name)?)?;
                    if !receipt["candidate"].is_null() {
                        if let Some(object) = receipt.as_object_mut()
                            && object.remove("ownership").is_some()
                        {
                            directory.write(&name, &fs::canonical_json(&receipt)?, 0o600)?;
                            removed += 1;
                        }
                        continue;
                    }
                }
                directory.remove(&name)?;
                removed += 1;
            }
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => {}
        }
    }
    Ok(removed)
}

#[cfg(test)]
/// Retention uses private fixtures and never launch a model process.
mod tests {
    use super::*;

    /// An admission committed after protection capture keeps its same-second
    /// tree through the real collector, even though the stale count boundary
    /// makes the name eligible and the old proof has no reference to it.
    #[test]
    fn count_collection_rechecks_admission_after_protection_capture() {
        let home = tempfile::tempdir().unwrap();
        agent_run_store::fixture::initialize(home.path()).unwrap();
        let mut store = agent_run_store::fixture::open(home.path()).unwrap();
        let at = 2_000_000_000.0;
        for index in 0..100 {
            let id = format!("ag-20330518-040000-{index:010x}");
            store
                .conn
                .execute(
                    "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,
                 request_json,status,created_at,finished_at,config_revision,root_agent_id)
                 VALUES(?1,'mock','fixture','review','fixture','fixture','/tmp','{}',
                        'succeeded',?2,?2,'fixture',?1)",
                    rusqlite::params![id, at + 1_000.0 + index as f64],
                )
                .unwrap();
        }
        let stale = store.storage_protection_snapshot().unwrap();
        assert_eq!(stale.count_boundary(), Some(at + 1_000.0));
        let id = "ag-20330518-033320-ffffffffff";
        let tree = home.path().join("agents").join(id);
        assert!(!stale.retains(id, &tree));
        store
            .conn
            .execute(
                "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,
             request_json,status,created_at,config_revision,root_agent_id)
             VALUES(?1,'mock','fixture','review','fixture','fixture','/tmp','{}',
                    'running',?2,'fixture',?1)",
                rusqlite::params![id, at + 0.8],
            )
            .unwrap();
        fs::private_dir(&tree).unwrap();
        std::fs::write(tree.join("live"), "fixture").unwrap();
        let root = fs::Dir::open(home.path()).unwrap();
        let mut pass = Pass::new(home.path(), &root).unwrap();
        run_directories(
            home.path(),
            &root,
            at + 0.9,
            &stale,
            &store,
            &mut pass,
            false,
        );
        assert!(
            tree.join("live").exists(),
            "fresh admission wins over stale protection"
        );
    }

    /// Retention removes a recorded leaf and refuses an external symlink replacement.
    #[test]
    fn worker_temp_gc_checks_recorded_leaf() {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir().unwrap();
        let store = agent_run_store::fixture::initialize(home.path()).unwrap();
        let root = fs::Dir::open(home.path()).unwrap();
        let temps = home.path().canonicalize().unwrap().join("temps");
        std::fs::create_dir(&temps).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&temps, std::fs::Permissions::from_mode(0o700)).unwrap();
        if fs::Dir::open_worker_temp_root(&temps, &fs::TempAuthority::new(&[], &[]).unwrap())
            .is_err()
        {
            eprintln!("worker temp GC integration requires trusted TMPDIR ancestors");
            return;
        }
        let agent = root
            .create_directory_exclusive(Path::new("agent"), 0o700)
            .unwrap();
        let project = Path::new("project");
        let id = agent_run_domain::domain::AgentId::new();
        let destination =
            crate::worker_temp::prepare(&temps, project, &id, &agent, &[], &[]).unwrap();
        let sibling = temps.join(project).join("sibling");
        std::fs::create_dir(&sibling).unwrap();
        std::fs::write(destination.join("output"), "temp").unwrap();
        // Simulate a crash after mkdir and before publishing its identity.
        let record = Path::new(crate::worker_temp::RECORD);
        let mut intent: serde_json::Value =
            serde_json::from_slice(&agent.read_private(record, 16 * 1024).unwrap()).unwrap();
        intent.as_object_mut().unwrap().remove("device");
        intent.as_object_mut().unwrap().remove("inode");
        let intent = serde_json::to_vec(&intent).unwrap();
        agent.write(record, &intent, 0o600).unwrap();
        let mut pass = Pass::new(home.path(), &root).unwrap();
        let mut protected = StorageProtection::empty();
        protected.protect_path(destination.to_str().unwrap());
        assert!(!collect_worker_temp(
            &agent,
            id.as_str(),
            &protected,
            &store,
            &mut pass
        ));
        assert!(destination.join("output").is_file());
        assert!(collect_worker_temp(
            &agent,
            id.as_str(),
            &StorageProtection::empty(),
            &store,
            &mut pass
        ));
        assert!(!destination.exists());
        assert!(sibling.is_dir());
        agent.write(record, &intent, 0o600).unwrap();
        assert!(collect_worker_temp(
            &agent,
            id.as_str(),
            &StorageProtection::empty(),
            &store,
            &mut pass
        ));
        assert!(crate::worker_temp::recorded(&agent).unwrap().is_none());

        let destination =
            crate::worker_temp::prepare(&temps, project, &id, &agent, &[], &[]).unwrap();
        let original = destination.with_extension("original");
        std::fs::rename(&destination, &original).unwrap();
        std::fs::write(original.join("keep"), "temp").unwrap();
        symlink(&original, &destination).unwrap();
        assert!(!collect_worker_temp(
            &agent,
            id.as_str(),
            &StorageProtection::empty(),
            &store,
            &mut pass
        ));
        assert!(destination.is_symlink());
        assert!(original.join("keep").is_file());
    }

    /// Inserts one execution row of a lineage for workdir scratch retention.
    fn scratch_row(store: &Store, id: &AgentId, root: &AgentId, status: &str, at: Option<f64>) {
        store
            .conn
            .execute(
                "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,
                 request_json,status,created_at,finished_at,config_revision,root_agent_id)
                 VALUES(?1,'mock','fixture','review','fixture','fixture','/tmp','{}',
                        ?2,1.0,?3,'fixture',?4)",
                rusqlite::params![id.as_str(), status, at, root.as_str()],
            )
            .unwrap();
    }

    /// Runs the workdir scratch collector for one agent with a fresh pass.
    fn scratch_collect(home: &Path, id: &AgentId, now: f64, store: &Store) -> bool {
        let root = fs::Dir::open(home).unwrap();
        let agent = fs::Dir::open(&home.join("agents").join(id.as_str())).unwrap();
        let mut pass = Pass::new(home, &root).unwrap();
        collect_workdir_scratch(&agent, id.as_str(), now, false, store, &mut pass)
    }

    /// A finished lineage loses its leaf only after the grace period; a
    /// concurrent agent's leaf and a running resume keep theirs, and a resume
    /// after removal gets a fresh leaf.
    #[test]
    fn workdir_scratch_waits_for_lineage_and_spares_other_agents() {
        use crate::workdir_scratch::{GRACE_SECONDS, prepare, recorded};
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        let store = agent_run_store::fixture::initialize(home).unwrap();
        let workdir = home.canonicalize().unwrap().join("work");
        std::fs::create_dir(&workdir).unwrap();
        let created = fs::Dir::open_searchable(&workdir)
            .unwrap()
            .scratch_directory(Path::new(".scratch"))
            .unwrap();
        let (first, second, resume) = (AgentId::new(), AgentId::new(), AgentId::new());
        let agent_dir = |id: &AgentId| {
            let dir = home.join("agents").join(id.as_str());
            fs::private_dir(&dir).unwrap();
            dir
        };
        let one = prepare(&workdir, created, &agent_dir(&first), &first).unwrap();
        let two = prepare(&workdir, false, &agent_dir(&second), &second).unwrap();
        std::fs::write(two.join("theirs"), "keep").unwrap();
        std::fs::create_dir(one.join("readonly")).unwrap();
        std::fs::write(one.join("readonly/out"), "x").unwrap();
        std::fs::set_permissions(one.join("readonly"), std::fs::Permissions::from_mode(0o500))
            .unwrap();
        let finished = 2_000_000_000.0;
        scratch_row(&store, &first, &first, "succeeded", Some(finished));
        scratch_row(&store, &resume, &first, "running", None);
        scratch_row(&store, &second, &second, "running", None);
        let late = finished + 10.0 * GRACE_SECONDS;
        assert!(
            !scratch_collect(home, &first, late, &store),
            "resume is running"
        );
        assert!(one.join("readonly/out").is_file());
        store
            .conn
            .execute(
                "UPDATE agents SET status='succeeded',finished_at=?1 WHERE id=?2",
                rusqlite::params![finished + 5.0, resume.as_str()],
            )
            .unwrap();
        assert!(!scratch_collect(
            home,
            &first,
            finished + GRACE_SECONDS,
            &store
        ));
        assert!(one.is_dir(), "grace for reported artifacts");
        // The lineage lock held by a preparing launch defers retention.
        let first_agent = fs::Dir::open(&home.join("agents").join(first.as_str())).unwrap();
        let held = crate::workdir_scratch::lock(&first_agent, true).unwrap();
        assert!(!scratch_collect(home, &first, late, &store));
        drop(held);
        assert!(!scratch_collect(home, &second, late, &store));
        assert!(scratch_collect(home, &first, late, &store));
        assert!(!one.exists());
        assert!(recorded(&first_agent).unwrap().is_none());
        assert_eq!(std::fs::read(two.join("theirs")).unwrap(), b"keep");
        assert!(
            workdir.join(".scratch").is_dir(),
            "still holds another leaf"
        );
        // A resume after removal recreates an empty leaf for the same lineage.
        assert_eq!(
            prepare(&workdir, false, &agent_dir(&first), &first).unwrap(),
            one
        );
        assert!(std::fs::read_dir(&one).unwrap().next().is_none());
        store
            .conn
            .execute(
                "UPDATE agents SET status='succeeded',finished_at=?1 WHERE id=?2",
                rusqlite::params![finished, second.as_str()],
            )
            .unwrap();
        assert!(scratch_collect(home, &second, late, &store));
        assert!(!two.exists());
        assert!(one.is_dir(), "another lineage's leaf is never touched");
        assert!(workdir.join(".scratch").is_dir());
    }

    /// A Run-created, emptied `.scratch` goes with the last leaf; a leaf
    /// replaced by a symlink is abandoned without following it.
    #[test]
    fn workdir_scratch_removes_created_parent_and_refuses_symlinks() {
        use crate::workdir_scratch::{GRACE_SECONDS, prepare, recorded};
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        let store = agent_run_store::fixture::initialize(home).unwrap();
        let workdir = home.canonicalize().unwrap().join("work");
        std::fs::create_dir(&workdir).unwrap();
        let scratch = |workdir: &Path| {
            fs::Dir::open_searchable(workdir)
                .unwrap()
                .scratch_directory(Path::new(".scratch"))
                .unwrap()
        };
        let (owner, linked) = (AgentId::new(), AgentId::new());
        let agent_dir = |id: &AgentId| {
            let dir = home.join("agents").join(id.as_str());
            fs::private_dir(&dir).unwrap();
            dir
        };
        let leaf = prepare(&workdir, scratch(&workdir), &agent_dir(&owner), &owner).unwrap();
        std::fs::write(leaf.join("report.md"), "done").unwrap();
        let late = 2_000_000_000.0 + 2.0 * GRACE_SECONDS;
        scratch_row(&store, &owner, &owner, "failed", Some(2_000_000_000.0));
        assert!(scratch_collect(home, &owner, late, &store));
        assert!(!workdir.join(".scratch").exists());

        let outside = home.canonicalize().unwrap().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("keep"), "keep").unwrap();
        let leaf = prepare(&workdir, scratch(&workdir), &agent_dir(&linked), &linked).unwrap();
        std::fs::remove_dir(&leaf).unwrap();
        symlink(&outside, &leaf).unwrap();
        scratch_row(&store, &linked, &linked, "cancelled", Some(2_000_000_000.0));
        assert!(scratch_collect(home, &linked, late, &store));
        assert!(leaf.is_symlink());
        assert_eq!(std::fs::read(outside.join("keep")).unwrap(), b"keep");
        let agent = fs::Dir::open(&home.join("agents").join(linked.as_str())).unwrap();
        assert!(recorded(&agent).unwrap().is_none());
    }

    /// A verified temp tree drains read-only children without changing group or other bits.
    #[test]
    fn worker_temp_retention_restores_owner_access() {
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        let leaf = fs::Dir::open(home.path()).unwrap();
        let child = leaf
            .create_directory_exclusive(Path::new("nested"), 0o700)
            .unwrap();
        std::fs::write(home.path().join("nested/output"), "fixture").unwrap();
        std::fs::set_permissions(
            home.path().join("nested"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o550)).unwrap();
        let device = leaf.entry(None).unwrap().device;
        assert!(leaf.check_worker_temp_mount(device).is_ok());
        leaf.restore_owner_access().unwrap();
        assert_eq!(leaf.entry(None).unwrap().mode & 0o777, 0o750);
        let nested = Path::new("nested");
        let expected = leaf.entry(Some(nested)).unwrap();
        assert!(
            leaf.open_worker_temp_for_retention(nested, &expected, device ^ 1)
                .is_err()
        );
        assert_eq!(child.entry(None).unwrap().mode & 0o777, 0);
        let mut pass = Pass::new(home.path(), &leaf).unwrap();
        assert!(
            drain(
                &leaf,
                false,
                0,
                &mut pass,
                false,
                DrainBoundary::WorkerTemp(device)
            )
            .unwrap()
        );
        assert_eq!(child.entry(None).unwrap().mode & 0o777, 0o700);
        assert!(!home.path().join("nested").exists());
    }

    /// An elapsed tree budget leaves the pass retryable without an error.
    #[test]
    fn tree_deadline_defers_without_failing_pass() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join("state"), "fixture").unwrap();
        let root = fs::Dir::open(home.path()).unwrap();
        let mut pass = Pass::new(home.path(), &root).unwrap();
        pass.deadline = Instant::now();
        assert!(
            !drain(
                &root,
                false,
                0,
                &mut pass,
                false,
                DrainBoundary::Unrestricted
            )
            .unwrap()
        );
        assert!(pass.finish().unwrap());
        assert!(home.path().join("state").is_file());

        let mut retry = Pass::new(home.path(), &root).unwrap();
        assert!(
            drain(
                &root,
                false,
                0,
                &mut retry,
                false,
                DrainBoundary::Unrestricted
            )
            .unwrap()
        );
        assert!(!retry.finish().unwrap());
        assert!(!home.path().join("state").exists());
    }

    /// Evicting the least recently used stream resets only that traversal and allows progress.
    #[test]
    fn scan_registry_pressure_recovers_after_eviction() {
        *scans().lock().unwrap() = ScanRegistry::default();
        let home = tempfile::tempdir().unwrap();
        for index in 0..20 {
            std::fs::write(home.path().join(format!("entry-{index:02}")), "x").unwrap();
        }
        let root = fs::Dir::open(home.path()).unwrap();
        let original = Pass::new(home.path(), &root).unwrap();
        let first_key = format!("{}:first", original.home_key);
        for index in 0..260 {
            let mut pass = Pass::new(home.path(), &root).unwrap();
            let key = if index == 0 {
                "first".to_owned()
            } else {
                format!("key-{index}")
            };
            assert_eq!(pass.list(&root, &key).unwrap().len(), 16);
        }
        assert_eq!(scans().lock().unwrap().active.len(), 64);
        assert!(!scans().lock().unwrap().active.contains_key(&first_key));
        assert!(!scans().lock().unwrap().needed.contains(&first_key));
        let mut resumed = Pass::new(home.path(), &root).unwrap();
        assert_eq!(resumed.list(&root, "first").unwrap().len(), 16);
        let mut resumed = Pass::new(home.path(), &root).unwrap();
        assert_eq!(resumed.list(&root, "first").unwrap().len(), 4);
        assert!(!resumed.pending_for("first"));
        // A failed traversal must still enforce the round's memory ceiling.
        let prefix = format!("{}:", resumed.home_key);
        scans()
            .lock()
            .unwrap()
            .needed
            .extend((0..=ROUND_KEYS_LIMIT).map(|index| format!("{prefix}excess-{index}")));
        resumed.failed = true;
        assert!(resumed.finish().is_err());
        assert!(
            !scans()
                .lock()
                .unwrap()
                .needed
                .iter()
                .any(|key| key.starts_with(&prefix))
        );
        *scans().lock().unwrap() = ScanRegistry::default();
    }
}
