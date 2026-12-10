//! Broker-side eviction of rebuildable caches from retained terminal homes.

use crate::{Error, Result, fs, native_tree_cache, runtime_storage::LayoutBackend};
use agent_run_domain::error::invalid;
use agent_run_store::{
    ops::MaintainRuntimeHome,
    runtime_storage::{ColdHome, LayoutState, RuntimeStorageLayoutRecord},
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

const HOMES_PER_PASS: u32 = 16;
const STAGE_PREFIX: &str = ".agent-run-evict-";
const DEADLINE_ERROR: &str = "cold cache pass reached its deadline";

/// One scan position and the home currently eligible for a quick deadline retry.
#[derive(Clone, Default)]
struct ScanPosition {
    after: String,
    deadline_home: Option<String>,
}

static CURSORS: OnceLock<Mutex<BTreeMap<PathBuf, ScanPosition>>> = OnceLock::new();

/// Returns an entry without following links and distinguishes absence from refusal.
fn optional_entry(dir: &fs::Dir, path: &Path) -> Result<Option<fs::Entry>> {
    match dir.entry(Some(path)) {
        Ok(entry) => Ok(Some(entry)),
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Refuses a foreign owner, mount crossing, or unexpected cache shape.
fn require_entry(entry: fs::Entry, owner: fs::Entry, kind: fs::EntryType) -> Result<()> {
    if entry.uid != owner.uid || entry.device != owner.device || entry.kind != kind {
        return Err(invalid(
            "cold cache owner, device or entry type is unexpected",
        ));
    }
    Ok(())
}

/// Opens a real cache directory and checks its ownership and mount.
fn directory(dir: &fs::Dir, path: &Path, owner: fs::Entry) -> Result<fs::Dir> {
    let child = dir.subdir(path)?;
    require_entry(child.entry(None)?, owner, fs::EntryType::Directory)?;
    child.check_worker_temp_mount(owner.device)?;
    Ok(child)
}

/// Checks the work budget between filesystem operations.
fn check_deadline(deadline: Instant) -> Result<()> {
    if Instant::now() >= deadline {
        return Err(invalid(DEADLINE_ERROR));
    }
    Ok(())
}

/// Walks a cache tree without following links. In drain mode it unlinks without
/// per-entry flushes and counts logical bytes only on the last inode link.
fn walk(
    dir: &fs::Dir,
    owner: fs::Entry,
    deadline: Instant,
    depth: usize,
    mut drained: Option<&mut u64>,
) -> Result<()> {
    check_deadline(deadline)?;
    if depth >= 64 {
        return Err(invalid("cold cache tree exceeds the depth limit"));
    }
    if drained.is_some() {
        dir.permit_owner_write()?;
    }
    let mut scan = dir.scan()?;
    while let Some(name) = scan.next_batch(1)?.0.pop() {
        check_deadline(deadline)?;
        let path = Path::new(&name);
        let entry = dir.entry(Some(path))?;
        match entry.kind {
            fs::EntryType::Directory => {
                let child = directory(dir, path, owner)?;
                walk(&child, owner, deadline, depth + 1, drained.as_deref_mut())?;
                if drained.is_some() {
                    dir.discard_directory(path)?;
                }
            }
            fs::EntryType::File | fs::EntryType::Symlink => {
                require_entry(entry, owner, entry.kind)?;
                if let Some(bytes) = drained.as_deref_mut() {
                    dir.discard(path)?;
                    if entry.kind == fs::EntryType::File && entry.links == 1 {
                        *bytes += entry.size;
                    }
                }
            }
            fs::EntryType::Special => {
                return Err(invalid("unexpected special entry in cold cache"));
            }
        }
    }
    Ok(())
}

/// Adds the known native cache paths, with the clone ordered before its SHA sidecar.
fn roots(
    home: &fs::Dir,
    owner: fs::Entry,
    harness: &str,
    deadline: Instant,
) -> Result<Vec<(PathBuf, fs::EntryType)>> {
    use fs::EntryType::{Directory, File};
    let mut roots = vec![
        (".bun/install/cache".into(), Directory),
        (".npm/_cacache".into(), Directory),
        (".npm/_npx".into(), Directory),
    ];
    if matches!(harness, "glm" | "claude-code" | "claude") {
        roots.push((
            "claude-config/plugins/plugin-directory-cache-v2.json".into(),
            File,
        ));
    }
    if harness != "codex" {
        return Ok(roots);
    }
    roots.extend([
        (".tmp/plugins".into(), Directory),
        (".tmp/plugins.sha".into(), File),
        ("models_cache.json".into(), File),
        ("logs_2.sqlite".into(), File),
        ("logs_2.sqlite-shm".into(), File),
        ("logs_2.sqlite-wal".into(), File),
        ("logs_2.sqlite-journal".into(), File),
        ("skills/.system".into(), Directory),
        ("shell_snapshots".into(), Directory),
        (crate::native_cache::TOOLS_CACHE_DIR.into(), Directory),
        (crate::native_cache::SERVER_INFO_CACHE_DIR.into(), Directory),
    ]);
    let cache = Path::new("plugins/cache");
    if optional_entry(home, cache)?.is_some() {
        let cache_dir = directory(home, cache, owner)?;
        let mut markets = cache_dir.scan()?;
        while let Some(market) = markets.next_batch(1)?.0.pop() {
            check_deadline(deadline)?;
            if market == "personal" {
                continue;
            }
            let market_path = Path::new(&market);
            if cache_dir.entry(Some(market_path))?.kind == File {
                continue;
            }
            let market_dir = directory(&cache_dir, market_path, owner)?;
            let mut plugins = market_dir.scan()?;
            while let Some(plugin) = plugins.next_batch(1)?.0.pop() {
                check_deadline(deadline)?;
                if market_dir.entry(Some(Path::new(&plugin)))?.kind == File {
                    continue;
                }
                let path = cache.join(&market).join(plugin);
                let key = path
                    .to_str()
                    .ok_or_else(|| invalid("invalid remote cache name"))?;
                native_tree_cache::classify(key)?;
                directory(home, &path, owner)?;
                if !native_tree_cache::valid_remote_marker(home, key)? {
                    return Err(invalid("remote plugin cache marker is missing or invalid"));
                }
                roots.push((path, Directory));
            }
        }
    }
    Ok(roots)
}

/// Preflights every present cache before any rename, including all ancestors.
fn plan(
    home: &fs::Dir,
    path: &Path,
    owner: fs::Entry,
    harness: &str,
    protected: &[&Path],
    deadline: Instant,
) -> Result<Vec<(PathBuf, fs::Entry)>> {
    let mut planned = Vec::new();
    for (relative, kind) in roots(home, owner, harness, deadline)? {
        check_deadline(deadline)?;
        let Some(entry) = optional_entry(home, &relative)? else {
            continue;
        };
        native_tree_cache::refuse_index_overlap(home, relative.to_str().expect("classified path"))?;
        let absolute = path.join(&relative);
        if protected
            .iter()
            .any(|reference| reference.starts_with(&absolute))
        {
            return Err(invalid("cold cache overlaps a protected path"));
        }
        let mut parent = relative.parent();
        while let Some(ancestor) = parent.filter(|parent| !parent.as_os_str().is_empty()) {
            directory(home, ancestor, owner)?;
            parent = ancestor.parent();
        }
        require_entry(entry, owner, kind)?;
        if kind == fs::EntryType::Directory {
            let child = directory(home, &relative, owner)?;
            if relative == Path::new(".tmp/plugins")
                && !optional_entry(&child, Path::new(".git"))?
                    .is_some_and(|entry| entry.kind == fs::EntryType::Directory)
                && !optional_entry(&child, Path::new("plugins"))?
                    .is_some_and(|entry| entry.kind == fs::EntryType::Directory)
            {
                return Err(invalid(
                    "curated plugin cache has no Git or HTTP working tree",
                ));
            }
            walk(&child, owner, deadline, 0, None)?;
        }
        planned.push((relative, entry));
    }
    Ok(planned)
}

/// Returns the reserved private stage name only for a broker-issued eviction token.
fn stage_name(token: &str) -> Option<PathBuf> {
    let hex = token.strip_prefix("ev_")?;
    (hex.len() == 32 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| PathBuf::from(format!("{STAGE_PREFIX}{token}")))
}

/// Requires an owned private stage containing only the hashed names used by cache moves.
fn stage_directory(
    home: &fs::Dir,
    stage: &Path,
    owner: fs::Entry,
    deadline: Instant,
) -> Result<fs::Dir> {
    let dir = directory(home, stage, owner)?;
    if dir.entry(None)?.mode & 0o777 != 0o700 {
        return Err(invalid("cold cache stage is not private"));
    }
    let mut scan = dir.scan()?;
    while let Some(name) = scan.next_batch(1)?.0.pop() {
        check_deadline(deadline)?;
        let bytes = name.as_encoded_bytes();
        if bytes.len() != 64 || !bytes.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(invalid("cold cache stage contains an unexpected root"));
        }
    }
    Ok(dir)
}

/// Unlinks a proven stage without flushing each entry, then durably removes its root.
fn drain(
    home: &fs::Dir,
    stage: &Path,
    owner: fs::Entry,
    deadline: Instant,
    bytes: &mut u64,
) -> Result<()> {
    if optional_entry(home, stage)?.is_some() {
        let dir = stage_directory(home, stage, owner, deadline)?;
        walk(&dir, owner, deadline, 0, Some(bytes))?;
        home.remove_directory(stage)?;
    }
    Ok(())
}

/// Crash-injection boundaries around the ordered switch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    BeforeRename,
    AfterCloneRename,
    AfterShaRemoval,
    BeforeCommit,
    BeforeDrain,
}

/// Filesystem authority and budget shared by the homes in one pass.
struct Pass<'a> {
    allowed: &'a [PathBuf],
    protected: &'a [&'a Path],
    deadline: Instant,
    bytes: u64,
}

/// Releases only the recorded fence. Its stage stays associated with the committed token.
async fn release(store: &mut impl LayoutBackend, runtime_home: &str, token: &str) -> Result<()> {
    if !store
        .maintain(MaintainRuntimeHome {
            runtime_home: runtime_home.to_owned(),
            token: token.to_owned(),
            finish_token: Some(token.to_owned()),
            anchor_json: None,
        })
        .await?
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

/// Releases a crashed fence before inspecting the path. Only an owned, cold home
/// can have its proven stage drained, so missing or replaced homes remain untouched.
pub(crate) async fn recover(
    store: &mut impl LayoutBackend,
    app_home: &Path,
    record: &RuntimeStorageLayoutRecord,
    deadline: Instant,
    bytes: &mut u64,
) -> Result<()> {
    release(store, &record.runtime_home, &record.operation_token).await?;
    if !store
        .reader()
        .runtime_home_is_cold(&record.runtime_home, crate::domain::now())?
    {
        return Ok(());
    }
    let Some(stage) = stage_name(&record.operation_token) else {
        return Err(invalid("invalid cold cache maintenance token"));
    };
    let path = Path::new(&record.runtime_home);
    let (home, owner) = owned_home(path)?;
    crate::runtime_storage::verify(store.reader(), app_home, path, &record.index_sha256)?;
    native_tree_cache::refuse_index_overlap(&home, stage.to_str().expect("ASCII stage"))?;
    drain(&home, &stage, owner, deadline, bytes)
}

/// Opens a canonical owned home without following any ancestor links.
fn owned_home(path: &Path) -> Result<(fs::Dir, fs::Entry)> {
    if path.canonicalize()? != path {
        return Err(invalid("cold cache home is no longer canonical"));
    }
    let home = fs::Dir::open_searchable(path)?;
    let owner = home.entry(None)?;
    // SAFETY: geteuid has no preconditions.
    if owner.uid != unsafe { libc::geteuid() } {
        return Err(invalid("cold cache home has a foreign owner"));
    }
    Ok((home, owner))
}

/// Moves the deeply checked roots into the stage while the fence is held.
fn stage_roots(
    home: &fs::Dir,
    owner: fs::Entry,
    stage: &Path,
    planned: &[(PathBuf, fs::Entry)],
    deadline: Instant,
    mut checkpoint: impl FnMut(Step) -> Result<()>,
) -> Result<()> {
    native_tree_cache::refuse_index_overlap(home, stage.to_str().expect("ASCII stage"))?;
    home.create_directory_exclusive(stage, 0o700)?;
    stage_directory(home, stage, owner, deadline)?;
    checkpoint(Step::BeforeRename)?;
    for (root, checked) in planned {
        check_deadline(deadline)?;
        if home.entry(Some(root))? != *checked {
            return Err(Error::ExecutionChanged);
        }
        let destination = stage.join(fs::sha256(root.as_os_str().as_encoded_bytes()));
        if !home.rename_entry_no_replace(root, &destination)? {
            return Err(invalid("cold cache stage already contains this root"));
        }
        if root == Path::new(".tmp/plugins") {
            checkpoint(Step::AfterCloneRename)?;
        } else if root == Path::new(".tmp/plugins.sha") {
            checkpoint(Step::AfterShaRemoval)?;
        }
    }
    home.sync()?;
    checkpoint(Step::BeforeCommit)
}

/// Qualifies a frozen home, fences new admission while moving its caches, and drains its stage.
async fn evict(
    store: &mut impl LayoutBackend,
    app_home: &Path,
    candidate: &ColdHome,
    pass: &mut Pass<'_>,
    mut checkpoint: impl FnMut(Step) -> Result<()>,
) -> Result<bool> {
    let path = Path::new(&candidate.runtime_home);
    if !path
        .parent()
        .is_some_and(|parent| pass.allowed.iter().any(|root| root == parent))
        || !store
            .reader()
            .runtime_home_is_cold(&candidate.runtime_home, crate::domain::now())?
    {
        return Ok(false);
    }
    let (home, owner) = owned_home(path)?;
    let existing = store
        .reader()
        .runtime_storage_layout(&candidate.runtime_home)?;
    if existing
        .as_ref()
        .is_some_and(|record| record.state != LayoutState::Committed)
    {
        return Ok(false);
    }
    // Old staging and relocation backups are eligible only in the proven-cold branch.
    if let Some(record) = &existing {
        if let Some(stage) = stage_name(&record.operation_token) {
            native_tree_cache::refuse_index_overlap(&home, stage.to_str().expect("ASCII stage"))?;
            drain(&home, &stage, owner, pass.deadline, &mut pass.bytes)?;
        } else {
            crate::runtime_storage::recover_on(store, app_home, path).await?;
        }
    }
    let planned = plan(
        &home,
        path,
        owner,
        &candidate.harness,
        pass.protected,
        pass.deadline,
    )?;
    if planned.is_empty() {
        return Ok(false);
    }
    let anchor = if existing.is_some() {
        crate::runtime_storage::verify(store.reader(), app_home, path, &candidate.index_sha256)?;
        None
    } else {
        let layout = crate::runtime_storage::verified_anchor(path, &candidate.index_sha256)?;
        Some(String::from_utf8(layout.canonical_bytes()?).expect("JSON is UTF-8"))
    };
    check_deadline(pass.deadline)?;
    let token = format!("ev_{}", uuid::Uuid::new_v4().simple());
    let stage = stage_name(&token).expect("generated eviction token");
    let acquired = store
        .maintain(MaintainRuntimeHome {
            runtime_home: candidate.runtime_home.clone(),
            token: token.clone(),
            finish_token: None,
            anchor_json: anchor,
        })
        .await;
    match acquired {
        Ok(true) => {}
        Ok(false) => return Ok(false),
        Err(error) => {
            // An unknown writer outcome may have committed the fresh token.
            let _ = release(store, &candidate.runtime_home, &token).await;
            return Err(error);
        }
    }

    // Deep validation ran before fencing. Give the ordered moves their own
    // budget, and attempt the CAS even if a check or syscall fails.
    let moved = (|| {
        let current = fs::Dir::open_searchable(path)?.entry(None)?;
        if (current.device, current.inode) != (owner.device, owner.inode) {
            return Err(Error::ExecutionChanged);
        }
        stage_roots(
            &home,
            owner,
            &stage,
            &planned,
            Instant::now() + Duration::from_secs(2),
            &mut checkpoint,
        )
    })();
    release(store, &candidate.runtime_home, &token).await?;
    moved?;
    checkpoint(Step::BeforeDrain)?;
    drain(&home, &stage, owner, pass.deadline, &mut pass.bytes)?;
    Ok(true)
}

/// Logs a bounded digest of the affected home and a closed error class at most
/// once per home per hour. Paths and error strings may contain sensitive data.
pub(crate) fn log_failure(home: &str, error: &Error) {
    static REPORTED: OnceLock<Mutex<BTreeMap<String, Instant>>> = OnceLock::new();
    let Some(logger) = crate::logging::configured() else {
        return;
    };
    let key = fs::sha256(home.as_bytes());
    let mut reported = REPORTED
        .get_or_init(Mutex::default)
        .lock()
        .expect("cold cache log lock");
    let now = Instant::now();
    reported.retain(|_, at| now.duration_since(*at) < Duration::from_secs(3600));
    if reported.contains_key(&key) || reported.len() >= 1024 {
        return;
    }
    reported.insert(key.clone(), now);
    logger.log(
        crate::logging::Level::Warning,
        &format!(
            "cold cache eviction failed home_sha256={key} kind={}",
            error.public().kind
        ),
    );
}

/// Visits at most sixteen frozen homes in each two-second cooperative pass.
pub(crate) async fn sweep(
    store: &mut impl LayoutBackend,
    app_home: &Path,
    at: f64,
    allowed: &[PathBuf],
    protected: &[&Path],
) -> Result<(usize, bool)> {
    sweep_with_checkpoint(store, app_home, at, allowed, protected, |_, _| Ok(())).await
}

/// Runs a pass with an injectable checkpoint, retaining progress between passes.
async fn sweep_with_checkpoint(
    store: &mut impl LayoutBackend,
    app_home: &Path,
    at: f64,
    allowed: &[PathBuf],
    protected: &[&Path],
    mut checkpoint: impl FnMut(&str, Step) -> Result<()>,
) -> Result<(usize, bool)> {
    let cursors = CURSORS.get_or_init(Mutex::default);
    let mut position = cursors
        .lock()
        .expect("cold home cursor lock")
        .get(app_home)
        .cloned()
        .unwrap_or_default();
    let mut pass = Pass {
        allowed,
        protected,
        deadline: Instant::now() + Duration::from_secs(2),
        bytes: 0,
    };
    let recovering = store.reader().maintaining_runtime_homes(HOMES_PER_PASS)?;
    let capacity = HOMES_PER_PASS - recovering.len() as u32;
    let mut more = capacity == 0;
    for record in recovering {
        // Release all selected fences before starting new work, even if a prior drain spent the budget.
        if let Err(error) = recover(store, app_home, &record, pass.deadline, &mut pass.bytes).await
        {
            log_failure(&record.runtime_home, &error);
            more = true;
        }
    }
    let candidates = store
        .reader()
        .cold_runtime_homes(&position.after, at, capacity)?;
    let full_page = capacity > 0 && candidates.len() == capacity as usize;
    let mut completed = 0;
    let mut failed = false;
    for candidate in candidates {
        if Instant::now() >= pass.deadline {
            more = true;
            break;
        }
        let home = &candidate.runtime_home;
        match evict(store, app_home, &candidate, &mut pass, |step| {
            checkpoint(home, step)
        })
        .await
        {
            Ok(evicted) => completed += usize::from(evicted),
            Err(error) => {
                log_failure(home, &error);
                failed = true;
                let deadline = matches!(&error, Error::Validation(message) if message == DEADLINE_ERROR)
                    || Instant::now() >= pass.deadline;
                if deadline && position.deadline_home.as_ref() != Some(home) {
                    // Hold the cursor for one quick retry. A second deadline on
                    // this home advances the scan and defers it to the next wrap.
                    position.deadline_home = Some(home.clone());
                    more = true;
                    break;
                }
            }
        }
        position.after = candidate.runtime_home;
        position.deadline_home = None;
    }
    more |= full_page;
    if failed {
        more |= !store.reader().maintaining_runtime_homes(1)?.is_empty();
    }
    let mut cursors = cursors.lock().expect("cold home cursor lock");
    if more {
        cursors.insert(app_home.to_owned(), position);
    } else {
        cursors.remove(app_home);
    }
    if pass.bytes > 0
        && let Some(logger) = crate::logging::configured()
    {
        logger.log(
            crate::logging::Level::Debug,
            &format!("cold cache eviction logical_unlinked_bytes={}", pass.bytes),
        );
    }
    Ok((completed, more))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_run_domain::{
        catalog::HarnessId,
        domain::{AgentId, now},
    };
    use std::{fs as disk, os::unix::fs::symlink};
    use tempfile::TempDir;

    /// A sealed scratch runtime home with a terminal frozen holder.
    struct Fixture {
        _root: TempDir,
        app: PathBuf,
        run_roots: Vec<PathBuf>,
        store: agent_run_store::Store<'static>,
        candidate: ColdHome,
    }

    /// Seals a fixture with optional cache data included in the frozen index.
    fn fixture(harness: &str, indexed_cache: bool) -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let app = temp.path().canonicalize().unwrap();
        let runs = app.join("runtime/runs");
        let path = runs.join("fixture");
        disk::create_dir_all(&path).unwrap();
        disk::write(path.join("config.toml"), "[features]\nplugins = true\n").unwrap();
        let mut files = vec!["config.toml".into()];
        if indexed_cache {
            put(&path, "models_cache.json", b"indexed");
            files.push("models_cache.json".into());
        }
        let digest = agent_run_platform::snapshot_tree::finalize_runtime_snapshots(
            &path,
            "fixture",
            &files,
            &[],
        )
        .unwrap();
        let store = agent_run_store::fixture::initialize(&app).unwrap();
        let id = AgentId::new().to_string();
        let identity = serde_json::json!({"runtime_home": path, "snapshot_sha256": digest});
        store.conn.execute(
            "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,
             status,created_at,finished_at,config_revision,identity_json)
             VALUES(?1,?2,'fixture','review','fixture','fixture','/','{}',
                    'succeeded',1,?3,'fixture',?4)",
            rusqlite::params![id, harness, now() - 7.0 * 3600.0, identity.to_string()],
        ).unwrap();
        let candidate = store
            .cold_runtime_homes("", now(), 16)
            .unwrap()
            .pop()
            .unwrap();
        Fixture {
            _root: temp,
            app,
            run_roots: vec![runs],
            store,
            candidate,
        }
    }

    /// Writes a cache or history fixture relative to the runtime home.
    fn put(path: &Path, relative: &str, bytes: &[u8]) {
        let file = path.join(relative);
        disk::create_dir_all(file.parent().unwrap()).unwrap();
        disk::write(file, bytes).unwrap();
    }

    /// Runs one home with the supplied checkpoint behavior.
    async fn attempt(
        fixture: &mut Fixture,
        checkpoint: impl FnMut(Step) -> Result<()>,
    ) -> Result<(bool, u64)> {
        let mut pass = Pass {
            allowed: &fixture.run_roots,
            protected: &[],
            deadline: Instant::now() + Duration::from_secs(10),
            bytes: 0,
        };
        let completed = evict(
            &mut fixture.store,
            &fixture.app,
            &fixture.candidate,
            &mut pass,
            checkpoint,
        )
        .await?;
        Ok((completed, pass.bytes))
    }

    /// Every crash boundary recovers using the persisted token and preserves both seals.
    #[tokio::test]
    async fn cold_home_crash_windows_roll_forward_and_preserve_legacy_seals() {
        for step in [
            Step::BeforeRename,
            Step::AfterCloneRename,
            Step::AfterShaRemoval,
            Step::BeforeCommit,
            Step::BeforeDrain,
        ] {
            let mut fixture = fixture("codex", false);
            let path = PathBuf::from(&fixture.candidate.runtime_home);
            let history = "sessions/2026/09/23/rollout-2026-09-23T00-00-00-s1.jsonl";
            put(
                &path,
                history,
                b"{\"type\":\"session_meta\",\"payload\":{\"id\":\"s1\"}}\n",
            );
            let seal = crate::continuity::seal(HarnessId::Codex, &path, "s1").unwrap();
            let answer = fixture.app.join("answer.json");
            disk::write(&answer, b"sealed answer").unwrap();
            let answer_digest = fs::sha256(&disk::read(&answer).unwrap());
            let caches = [
                ".tmp/plugins/.git/HEAD",
                ".tmp/plugins.sha",
                "logs_2.sqlite",
                "logs_2.sqlite-wal",
                "logs_2.sqlite-shm",
                "models_cache.json",
                "cache/codex_apps_tools/cache.json",
                "cache/codex_apps_server_info/cache.json",
                "skills/.system/SKILL.md",
                "shell_snapshots/shell.sh",
                ".npm/_cacache/cache",
                "plugins/cache/openai-curated-remote/fixture/.codex-remote-plugin-install.json",
            ];
            for cache in caches {
                put(
                    &path,
                    cache,
                    br#"{"schema_version":1,"remote_plugin_id":"fixture"}"#,
                );
            }
            put(&path, "state_5.sqlite-wal", b"state");
            put(&path, "thread_history_1.sqlite", b"history");
            let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                crate::runtime_storage::ready(attempt(&mut fixture, |current| {
                    assert_ne!(current, step, "injected abrupt interruption");
                    Ok(())
                }))
            }));
            assert!(crash.is_err(), "{step:?}");
            let record = fixture
                .store
                .runtime_storage_layout(&fixture.candidate.runtime_home)
                .unwrap()
                .unwrap();
            let check = agent_run_store::runtime_storage::check_maintenance_fence(
                &fixture.store.conn,
                &path,
            );
            if step == Step::BeforeDrain {
                assert_eq!(record.state, LayoutState::Committed);
                check.unwrap();
                assert!(caches.iter().all(|cache| !path.join(cache).exists()));
            } else {
                assert_eq!(record.state, LayoutState::Maintaining);
                assert!(matches!(check, Err(Error::Unsupported(message))
                    if message == agent_run_store::runtime_storage::MAINTENANCE_REFUSAL));
            }
            if step == Step::AfterCloneRename {
                assert!(!path.join(".tmp/plugins").exists());
                assert!(path.join(".tmp/plugins.sha").exists());
            }
            let stage = path.join(stage_name(&record.operation_token).unwrap());
            assert!(stage.exists());
            let mut reopened = agent_run_store::fixture::open(&fixture.app).unwrap();
            std::mem::swap(&mut fixture.store, &mut reopened);
            drop(reopened);
            if record.state == LayoutState::Maintaining {
                let mut bytes = 0;
                recover(
                    &mut fixture.store,
                    &fixture.app,
                    &record,
                    Instant::now() + Duration::from_secs(10),
                    &mut bytes,
                )
                .await
                .unwrap();
            }
            attempt(&mut fixture, |_| Ok(())).await.unwrap();
            assert!(!stage.exists());
            assert!(caches.iter().all(|cache| !path.join(cache).exists()));
            assert_eq!(
                disk::read(path.join("state_5.sqlite-wal")).unwrap(),
                b"state"
            );
            assert_eq!(
                disk::read(path.join("thread_history_1.sqlite")).unwrap(),
                b"history"
            );
            assert_eq!(fs::sha256(&disk::read(&answer).unwrap()), answer_digest);
            crate::runtime_storage::verify(
                &fixture.store,
                &fixture.app,
                &path,
                &fixture.candidate.index_sha256,
            )
            .unwrap();
            crate::continuity::verify(&seal, HarnessId::Codex, "s1").unwrap();
            assert_eq!(
                fixture
                    .store
                    .runtime_storage_layout(&fixture.candidate.runtime_home)
                    .unwrap()
                    .unwrap()
                    .state,
                LayoutState::Committed
            );
        }
    }

    /// The GLM plugin directory cache and Bun's cache are separate from retained transcripts.
    #[tokio::test]
    async fn cold_home_glm_keeps_transcripts_and_tool_controls() {
        let mut fixture = fixture("claude-code", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        let cache = "claude-config/plugins/plugin-directory-cache-v2.json";
        let transcript = "claude-config/projects/work/session.jsonl";
        put(&path, cache, b"catalog");
        put(&path, transcript, b"transcript");
        put(&path, ".bun/install/cache/package", b"package");
        put(&path, ".npmrc", b"config");
        assert!(attempt(&mut fixture, |_| Ok(())).await.unwrap().0);
        assert!(!path.join(cache).exists());
        assert!(!path.join(".bun/install/cache").exists());
        assert_eq!(disk::read(path.join(transcript)).unwrap(), b"transcript");
        assert_eq!(disk::read(path.join(".npmrc")).unwrap(), b"config");
    }

    /// The normal housekeeping entrypoint advances past a permanent refusal through more than one bounded page.
    #[tokio::test]
    async fn cold_home_housekeeping_pages_past_permanent_failure() {
        let mut fixture = fixture("codex", false);
        let runs = &fixture.run_roots[0];
        let configuration = format!(
            "schema_version = 1\n[runtimes.mock]\nenabled = true\nadapter = 'claude'\nbinary = '/usr/bin/true'\nhome = {:?}\nmodels = ['fixture']\nlimits_source = 'none'\n",
            runs.parent().unwrap().to_str().unwrap(),
        );
        disk::write(fixture.app.join("config.toml"), configuration).unwrap();
        let finished = now() - 7.0 * 3600.0;
        for index in 0..18 {
            let path = runs.join(format!("cold-{index:02}"));
            put(&path, "logs_2.sqlite", b"fixture");
            let digest = agent_run_platform::snapshot_tree::finalize_runtime_snapshots(
                &path,
                "fixture",
                &[],
                &[],
            )
            .unwrap();
            let identity = serde_json::json!({"runtime_home": path, "snapshot_sha256": digest});
            fixture.store.conn.execute(
                "INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,
                 status,created_at,finished_at,config_revision,identity_json)
                 VALUES(?1,'codex','fixture','review','fixture','fixture','/','{}',
                        'succeeded',1,?2,'fixture',?3)",
                rusqlite::params![AgentId::new().to_string(), finished, identity.to_string()],
            ).unwrap();
        }
        let refused = runs.join("cold-00");
        put(&refused, ".agent-run-snapshots.json", b"malformed");
        let remaining = || {
            (1..18)
                .filter(|index| runs.join(format!("cold-{index:02}/logs_2.sqlite")).exists())
                .count()
        };
        crate::housekeeping::sweep_on(&fixture.app, now(), &mut fixture.store)
            .await
            .unwrap();
        assert!((1..17).contains(&remaining()));
        for _ in 0..17 {
            if remaining() == 0 {
                break;
            }
            crate::housekeeping::sweep_on(&fixture.app, now(), &mut fixture.store)
                .await
                .unwrap();
        }
        assert_eq!(remaining(), 0);
        assert!(refused.join("logs_2.sqlite").exists());
    }

    /// Discarding two cache names for one inode counts the bytes just once.
    #[tokio::test]
    async fn cold_home_counts_only_last_inode_links() {
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        put(&path, "logs_2.sqlite", b"abcd");
        disk::hard_link(path.join("logs_2.sqlite"), path.join("logs_2.sqlite-wal")).unwrap();
        put(&path, "state_5.sqlite", b"history");
        disk::hard_link(path.join("state_5.sqlite"), path.join("models_cache.json")).unwrap();
        let (evicted, bytes) = attempt(&mut fixture, |_| Ok(())).await.unwrap();
        assert!(evicted);
        assert_eq!(bytes, 4);
        assert_eq!(disk::read(path.join("state_5.sqlite")).unwrap(), b"history");
    }

    /// Repeated deadline errors request only one quick retry before the scan wraps.
    #[tokio::test]
    async fn cold_home_repeated_deadline_stops_requesting_fast_passes() {
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        put(&path, "logs_2.sqlite", b"fixture");
        let mut attempts = 0;
        for expected_more in [true, false] {
            let result = sweep_with_checkpoint(
                &mut fixture.store,
                &fixture.app,
                now(),
                &fixture.run_roots,
                &[],
                |_, step| {
                    assert_eq!(step, Step::BeforeRename);
                    attempts += 1;
                    check_deadline(Instant::now())
                },
            )
            .await
            .unwrap();
            assert_eq!(result, (0, expected_more));
        }
        assert_eq!(attempts, 2);
        assert!(path.join("logs_2.sqlite").exists());
    }

    /// A recoverable error after an ordered rename releases the fence before returning.
    #[tokio::test]
    async fn cold_home_deadline_after_rename_releases_fence() {
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        put(&path, ".tmp/plugins/.git/HEAD", b"fixture");
        put(&path, ".tmp/plugins.sha", b"fixture");
        let failure = attempt(&mut fixture, |step| {
            if step == Step::AfterCloneRename {
                check_deadline(Instant::now())?;
            }
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(failure.to_string().contains("reached its deadline"));
        let row = fixture
            .store
            .runtime_storage_layout(&fixture.candidate.runtime_home)
            .unwrap()
            .unwrap();
        assert_eq!(row.state, LayoutState::Committed);
        assert!(
            path.join(stage_name(&row.operation_token).unwrap())
                .is_dir()
        );
        assert!(!path.join(".tmp/plugins").exists());
        assert!(path.join(".tmp/plugins.sha").exists());
        agent_run_store::runtime_storage::check_maintenance_fence(&fixture.store.conn, &path)
            .unwrap();
        assert!(attempt(&mut fixture, |_| Ok(())).await.unwrap().0);
        assert!(!path.join(".tmp/plugins.sha").exists());
    }

    /// Recovery considers the registry before the cursor, even for a missing home.
    #[tokio::test]
    async fn cold_home_sweep_releases_missing_fence_behind_cursor() {
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        put(&path, "logs_2.sqlite", b"fixture");
        let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::runtime_storage::ready(attempt(&mut fixture, |_| {
                panic!("injected interruption")
            }))
        }));
        assert!(crash.is_err());
        let relocated = path.with_file_name("relocated");
        disk::rename(&path, &relocated).unwrap();
        CURSORS.get_or_init(Mutex::default).lock().unwrap().insert(
            fixture.app.clone(),
            ScanPosition {
                after: "zz".into(),
                deadline_home: None,
            },
        );
        let (_, more) = sweep(
            &mut fixture.store,
            &fixture.app,
            now(),
            &fixture.run_roots,
            &[],
        )
        .await
        .unwrap();
        assert!(more, "recovery errors request a fast follow-up");
        let row = fixture
            .store
            .runtime_storage_layout(&fixture.candidate.runtime_home)
            .unwrap()
            .unwrap();
        assert_eq!(row.state, LayoutState::Committed);
        assert!(relocated.join("logs_2.sqlite").exists());
    }

    /// Relocation recovery and idempotent install accept a cache anchor's eviction token.
    #[tokio::test]
    async fn cold_home_eviction_token_does_not_name_relocation_backups() {
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        put(&path, "logs_2.sqlite", b"cache");
        attempt(&mut fixture, |_| Ok(())).await.unwrap();
        let row = fixture
            .store
            .runtime_storage_layout(&fixture.candidate.runtime_home)
            .unwrap()
            .unwrap();
        crate::runtime_storage::recover_on(&mut fixture.store, &fixture.app, &path)
            .await
            .unwrap();
        crate::runtime_storage::install_on(&mut fixture.store, &fixture.app, row.layout(), None)
            .await
            .unwrap();
    }

    /// Drain uses no-follow stat for unreadable files and unlinks nested symlinks only.
    #[tokio::test]
    async fn cold_home_drains_unreadable_files_and_unlinks_nested_symlinks() {
        use std::os::unix::fs::PermissionsExt;
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        let outside = fixture.app.join("outside");
        disk::write(&outside, "retain").unwrap();
        for (file, mode) in [("no-access", 0), ("write-only", 0o200)] {
            let relative = format!(".npm/_npx/{file}");
            put(&path, &relative, b"abc");
            disk::set_permissions(path.join(relative), disk::Permissions::from_mode(mode)).unwrap();
        }
        symlink(&outside, path.join(".npm/_npx/link")).unwrap();
        let (evicted, bytes) = attempt(&mut fixture, |_| Ok(())).await.unwrap();
        assert!(evicted);
        assert_eq!(bytes, 6);
        assert!(!path.join(".npm/_npx").exists());
        assert_eq!(disk::read_to_string(outside).unwrap(), "retain");
    }

    /// A stale cold candidate cannot drain a committed stage when a holder is now lost.
    #[tokio::test]
    async fn cold_home_stale_stage_waits_for_cold_holder_proof() {
        let mut fixture = fixture("codex", false);
        let path = PathBuf::from(&fixture.candidate.runtime_home);
        put(&path, "logs_2.sqlite", b"cache");
        assert!(
            attempt(&mut fixture, |step| {
                if step == Step::BeforeDrain {
                    return Err(invalid("drain interrupted"));
                }
                Ok(())
            })
            .await
            .is_err()
        );
        let row = fixture
            .store
            .runtime_storage_layout(&fixture.candidate.runtime_home)
            .unwrap()
            .unwrap();
        let stage = path.join(stage_name(&row.operation_token).unwrap());
        for status in ["running", "lost"] {
            fixture
                .store
                .conn
                .execute("UPDATE agents SET status=?1", [status])
                .unwrap();
            assert!(!attempt(&mut fixture, |_| Ok(())).await.unwrap().0);
            assert!(stage.exists());
        }
    }

    /// A preflight refusal leaves every candidate untouched and never creates a fence.
    #[tokio::test]
    async fn cold_home_refuses_unsafe_cache_shapes() {
        for unsafe_kind in [
            "index",
            "symlink",
            "missing marker",
            "invalid marker",
            "malformed index",
        ] {
            let mut fixture = fixture("codex", unsafe_kind == "index");
            let path = PathBuf::from(&fixture.candidate.runtime_home);
            put(&path, "logs_2.sqlite", b"cache");
            match unsafe_kind {
                "symlink" => symlink("logs_2.sqlite", path.join("models_cache.json")).unwrap(),
                "missing marker" | "invalid marker" => {
                    put(
                        &path,
                        "plugins/cache/remote/fixture/data",
                        b"private plugin",
                    );
                    if unsafe_kind == "invalid marker" {
                        put(
                            &path,
                            "plugins/cache/remote/fixture/.codex-remote-plugin-install.json",
                            b"{\"schema_version\":2}",
                        );
                    }
                }
                "malformed index" => put(&path, ".agent-run-snapshots.json", b"malformed"),
                _ => {}
            }
            assert!(
                attempt(&mut fixture, |_| Ok(())).await.is_err(),
                "{unsafe_kind}"
            );
            assert!(path.join("logs_2.sqlite").exists(), "{unsafe_kind}");
            assert!(
                fixture
                    .store
                    .runtime_storage_layout(&fixture.candidate.runtime_home)
                    .unwrap()
                    .is_none()
            );
        }
        let fixture = fixture("codex", false);
        let dir = fs::Dir::open(Path::new(&fixture.candidate.runtime_home)).unwrap();
        let owner = dir.entry(None).unwrap();
        let mut foreign = owner;
        foreign.uid = owner.uid.wrapping_add(1);
        assert!(require_entry(foreign, owner, fs::EntryType::Directory).is_err());
    }
}
