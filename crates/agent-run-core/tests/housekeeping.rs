//! Disposable-home checks for bounded filesystem retention.

use crate::common;

use agent_run_core::housekeeping::sweep;
use agent_run_platform::fs;
use rusqlite::params;
use std::{ffi::CString, os::unix::fs::PermissionsExt};

/// Fixed future timestamp makes 2023–2026 fixtures safely older than retention.
const NOW: f64 = 2_000_000_000.0;

/// Creates one private orphan run tree with a content file.
fn run_tree(home: &common::Home, id: &str) {
    let dir = home.path.join("agents").join(id);
    fs::private_dir(&dir).unwrap();
    std::fs::write(dir.join("answer.md"), "fixture").unwrap();
}

/// Per-account runtime cleanup needs both durable and current-config proof.
#[test]
fn account_runtime_retains_live_and_configured_runs() {
    let home = common::Home::new();
    let base = home.path.join("private-runtime");
    let orphan = "ag-20260101-000000-0000000011";
    let live = "ag-20260101-000000-0000000012";
    let configured = "ag-20260101-000000-0000000013";
    let recent = "ag-20350101-000000-0000000014";
    for id in [orphan, live, configured, recent] {
        let run = base.join("runs").join(id);
        fs::private_dir(&run).unwrap();
        std::fs::write(run.join("data"), "fixture").unwrap();
    }
    let mut store = home.store();
    retained(&store, live, "{}");
    let alias = home.path.join("configured-alias");
    std::os::unix::fs::symlink(base.join("runs").join(configured), &alias).unwrap();
    let protected = [alias.join("not-yet-created")];
    for _ in 0..4 {
        agent_run_core::housekeeping::sweep_account_runtime(&base, NOW, &mut store, &protected)
            .unwrap();
    }
    assert!(!base.join("runs").join(orphan).exists());
    for id in [live, configured, recent] {
        assert!(base.join("runs").join(id).exists());
    }

    let uncertain = home.path.join("uncertain-runtime");
    let run = uncertain.join("runs").join(orphan);
    fs::private_dir(&run).unwrap();
    assert!(
        agent_run_core::housekeeping::sweep_account_runtime(
            &uncertain,
            NOW,
            &mut store,
            &["relative-and-untrusted".into()]
        )
        .is_err()
    );
    assert!(
        run.exists(),
        "invalid configuration evidence retains the run"
    );
}

/// Inserts a retained row whose structured identity may reference another run path.
fn retained(store: &agent_run_store::Store, id: &str, identity: &str) {
    store
        .conn
        .execute(
            r#"INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,
         status,created_at,config_revision,root_agent_id,identity_json)
         VALUES(?,'mock','fixture','review','task','task','/tmp','{"read_roots":[]}',
         'running',1,'fixture',?,?)"#,
            params![id, id, identity],
        )
        .unwrap();
}

/// Live harness declarations authorize only expired, unreferenced run directories.
#[test]
fn configured_harness_homes_reclaim_only_eligible_runs() {
    use std::os::unix::fs::symlink;

    let home = common::Home::new();
    let external = tempfile::tempdir().unwrap();
    let external_path = external.path().canonicalize().unwrap();
    let base = external_path.join("codex");
    let linked_base = external_path.join("claude");
    let default_base = home.path.join("runtimes/codex/home");
    let target = external_path.join("target");
    let orphan = "ag-20260101-000000-0000000001";
    let live = "ag-20260101-000000-0000000002";
    let referenced = "ag-20260101-000000-0000000003";
    let linked = "ag-20260101-000000-0000000004";
    let recent = "ag-20330518-033320-0000000005";
    for tree in [
        base.join("runs").join(orphan),
        base.join("runs").join(live),
        base.join("runs").join(referenced),
        base.join("runs").join(recent),
        base.join("runs/not-an-agent-id"),
        base.join(orphan),
        default_base.join("runs").join(orphan),
        target.join(orphan),
        linked_base.clone(),
    ] {
        fs::private_dir(&tree).unwrap();
        std::fs::write(tree.join("data"), "fixture").unwrap();
    }
    symlink(&target, linked_base.join("runs")).unwrap();
    symlink(target.join(orphan), base.join("runs").join(linked)).unwrap();
    let mut config = toml::Table::new();
    config.insert("schema_version".into(), 2.into());
    config.insert(
        "harnesses".into(),
        toml::Value::try_from(serde_json::json!({
            "codex": {"binary": "/bin/true", "home": base},
            "claude-code": {"binary": "/bin/true", "home": linked_base},
        }))
        .unwrap(),
    );
    let config = format!(
        "{}\n[providers.fixture]\nharness = 'codex'\nconnection = {{kind = 'native'}}\n\
         auth_family = 'openai'\nlimits_source = 'none'\n\
         models = [{{id = 'fixture'}}]\nbindings = [{{label = 'fixture', account = 'fixture'}}]\n",
        toml::to_string(&config).unwrap(),
    );
    agent_run_config::provider_config::ProviderConfig::parse(&config, &home.path).unwrap();
    std::fs::write(home.path.join("config.toml"), config).unwrap();
    let mut store = home.store();
    retained(&store, live, "{}");
    retained(
        &store,
        "ag-20260101-000000-0000000006",
        &serde_json::json!({"runtime_home": base.join("runs").join(referenced)}).to_string(),
    );
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }

    assert!(!base.join("runs").join(orphan).exists());
    assert!(!default_base.join("runs").join(orphan).exists());
    for id in [live, referenced, recent, "not-an-agent-id"] {
        assert!(base.join("runs").join(id).join("data").is_file(), "{id}");
    }
    assert!(base.join(orphan).join("data").is_file());
    assert!(base.join("runs").join(linked).is_symlink());
    assert!(linked_base.join("runs").is_symlink());
    assert!(target.join(orphan).join("data").is_file());
}

/// A depth refusal stays local to its run while later harnesses still drain.
#[test]
fn configured_harness_depth_refusal_does_not_fail_sweep() {
    use std::os::unix::{fs::symlink, net::UnixListener};

    let home = common::Home::new();
    let external = tempfile::Builder::new().prefix("gc").tempdir().unwrap();
    let base = external.path().canonicalize().unwrap();
    let claude = base.join("claude");
    let codex = base.join("codex");
    let id = "ag-20260101-000000-0000000001";
    let blocked = claude.join("runs").join(id);
    let healthy = codex.join("runs/ag-20260101-000000-0000000002");
    let cache = blocked.join(".cache");
    let deep = (0..31).fold(cache.clone(), |path, _| path.join("d"));
    fs::private_dir(&deep).unwrap();
    std::fs::write(deep.join("state"), "fixture").unwrap();
    std::fs::write(blocked.join(".agent-run-snapshots.json"), "{}").unwrap();
    let fifo = CString::new(cache.join("fifo").as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: the path is NUL-free and confined to the disposable fixture.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let socket = base.join("s");
    drop(UnixListener::bind(&socket).unwrap());
    std::fs::rename(socket, cache.join("socket")).unwrap();
    let sentinel = base.join("sentinel");
    std::fs::write(&sentinel, "keep").unwrap();
    symlink(&sentinel, cache.join("symlink")).unwrap();
    std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o500)).unwrap();
    fs::private_dir(&healthy).unwrap();
    std::fs::write(healthy.join("state"), "fixture").unwrap();
    let config = format!(
        "schema_version = 2\n[harnesses.claude-code]\nbinary = '/bin/true'\nhome = '{}'\n\
         [harnesses.codex]\nbinary = '/bin/true'\nhome = '{}'\n\
         [providers.fixture]\nharness = 'codex'\nconnection = {{kind = 'native'}}\n\
         auth_family = 'openai'\nlimits_source = 'none'\n\
         models = [{{id = 'fixture'}}]\nbindings = [{{label = 'fixture', account = 'fixture'}}]\n",
        claude.display(),
        codex.display(),
    );
    agent_run_config::provider_config::ProviderConfig::parse(&config, &home.path).unwrap();
    std::fs::write(home.path.join("config.toml"), config).unwrap();

    let mut store = home.store();
    sweep(&home.path, NOW, &mut store).unwrap();
    assert!(!healthy.exists());
    assert!(deep.join("state").is_file());
    assert!(cache.join("fifo").exists());
    assert!(cache.join("socket").exists());
    assert!(!cache.join("symlink").is_symlink());
    assert_eq!(std::fs::read_to_string(sentinel).unwrap(), "keep");
    // A permanent refusal alone does not request another immediate sweep.
    assert_eq!(sweep(&home.path, NOW, &mut store).unwrap(), 0);
}

/// Inserts one terminal row that is its own logical session, admitted at
/// `created` and finished one second later, so count-retirement proofs and
/// database retention both see a chosen session boundary.
fn session_row(store: &agent_run_store::Store, id: &str, created: f64) {
    store
        .conn
        .execute(
            r#"INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,
         status,created_at,finished_at,config_revision,root_agent_id,identity_json)
         VALUES(?,'mock','fixture','review','task','task','/tmp','{"read_roots":[]}',
         'succeeded',?,?,'fixture',?,'{}')"#,
            params![id, created, created + 1.0, id],
        )
        .unwrap();
}

/// A bounded number of passes removes only old orphan trees, preserving live references.
#[test]
fn orphan_recent_retained_and_escaped_paths() {
    let home = common::Home::new();
    let orphan = "ag-20260101-000000-0000000001";
    let recent = "ag-20350101-000000-0000000002";
    let owned = "ag-20260101-000000-0000000003";
    let referenced = "ag-20260101-000000-0000000004";
    let account = "ag-20260101-000000-0000000005";
    for id in [orphan, recent, owned, referenced, account] {
        run_tree(&home, id);
    }
    let mut store = home.store();
    retained(&store, owned, "{}");
    let ref_path = home.path.join("agents").join(referenced).join("é");
    let escaped = ref_path.to_string_lossy().replace('é', "\\u00e9");
    retained(
        &store,
        "ag-20340101-000000-0000000006",
        &format!("{{\"runtime_home\":\"{escaped}\"}}"),
    );
    std::fs::create_dir(home.path.join("other")).unwrap();
    let credential = format!(
        "file:{}/other/../agents/{account}/secret",
        home.path.display()
    );
    store.conn.execute(
        "INSERT INTO provider_accounts(account_id,auth_family,secret_ref,status,created_at,updated_at)
         VALUES('fixture','api_key',?,'disabled',1,1)", [credential],
    ).unwrap();
    let proof = store.storage_protection_snapshot().unwrap();
    assert!(!proof.retains(orphan, &home.path.join("agents").join(orphan)));
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(!home.path.join("agents").join(orphan).exists());
    for id in [recent, owned, referenced, account] {
        assert!(home.path.join("agents").join(id).exists(), "retained {id}");
    }
}

/// An unlocked persistent install lock permits completed backup expiry; uncertain journals block.
#[test]
fn completed_backup_expires_but_pending_and_corrupt_journals_block() {
    let home = common::Home::new();
    let mut store = home.store();
    let prefix = home.path.join("standalone");
    fs::private_dir(&prefix.join("backups/1700000000")).unwrap();
    std::fs::write(prefix.join("backups/1700000000/state.db"), "fixture").unwrap();
    std::fs::write(prefix.join(".install.lock"), "").unwrap();
    std::fs::write(prefix.join("deploy.json"), r#"{"phase":"prepared"}"#).unwrap();
    sweep(&home.path, NOW, &mut store).unwrap();
    assert!(prefix.join("backups/1700000000").exists());
    std::fs::write(prefix.join("deploy.json"), "broken").unwrap();
    sweep(&home.path, NOW, &mut store).unwrap();
    assert!(prefix.join("backups/1700000000").exists());
    std::fs::write(prefix.join("deploy.json"), r#"{"phase":"committed"}"#).unwrap();
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(!prefix.join("backups/1700000000").exists());
}

/// Registered and configured file references protect backups in every cleanup category.
#[test]
fn registered_and_configured_file_refs_protect_backups() {
    let home = common::Home::new();
    let mut store = home.store();
    let config_backup = home.path.join("config.toml.bak-1700000000");
    std::fs::write(&config_backup, "registered secret").unwrap();
    let unreferenced = home.path.join("config.toml.bak-1700000001");
    std::fs::write(&unreferenced, "obsolete").unwrap();
    let backup = home.path.join("standalone/backups/1700000000");
    fs::private_dir(&backup).unwrap();
    let backup_secret = backup.join("secret");
    std::fs::write(&backup_secret, "registered secret").unwrap();
    let profile = home.path.join("profiles/fixture.md.bak-old");
    fs::private_dir(profile.parent().unwrap()).unwrap();
    std::fs::write(&profile, "configured ref").unwrap();
    let config = home.path.join("config.toml");
    let mut current = std::fs::read_to_string(&config).unwrap();
    current.push_str(&format!(
        "\n[environments.retention_fixture.variables]\nREF_PATH = 'file:{}'\n",
        profile.display()
    ));
    std::fs::write(config, current).unwrap();
    for (id, path) in [
        ("config", config_backup.as_path()),
        ("backup", backup_secret.as_path()),
    ] {
        store.conn.execute(
            "INSERT INTO provider_accounts(account_id,auth_family,secret_ref,status,created_at,updated_at)
             VALUES(?,'api_key',?,'disabled',1,1)",
            params![id,format!("file:{}",path.display())],
        ).unwrap();
    }
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(config_backup.exists());
    assert!(backup.exists());
    assert!(profile.exists());
    assert!(!unreferenced.exists());

    std::fs::write(home.path.join("config.toml"), "invalid = [").unwrap();
    let old_log = home.path.join("logs/cli.2026-01-01.log");
    fs::private_dir(old_log.parent().unwrap()).unwrap();
    std::fs::write(&old_log, "old").unwrap();
    assert!(sweep(&home.path, NOW, &mut store).is_err());
    assert!(
        old_log.exists(),
        "bad protection data blocks every deletion category"
    );
    std::fs::write(home.path.join("config.toml"), "schema_version = 999\n").unwrap();
    assert!(sweep(&home.path, NOW, &mut store).is_err());
    assert!(
        old_log.exists(),
        "invalid schema also blocks every deletion category"
    );
}

/// A read-only applied snapshot drains across passes while pending migration remains untouched.
#[test]
fn readonly_migration_snapshot_resumes_and_pending_blocks() {
    let home = common::Home::new();
    let mut store = home.store();
    let migrations = home.path.join("migrations");
    fs::private_dir(&migrations).unwrap();
    let name = "1700000000-0123456789abcdef0123456789abcdef-v1-to-v2";
    let snapshot = migrations.join(name);
    fs::private_dir(&snapshot).unwrap();
    std::fs::write(snapshot.join("COMPLETE"), "ok").unwrap();
    std::fs::write(snapshot.join("state.db"), "fixture").unwrap();
    std::fs::write(migrations.join(format!("{name}.applied.json")), "{}").unwrap();
    std::fs::set_permissions(
        snapshot.join("COMPLETE"),
        std::fs::Permissions::from_mode(0o400),
    )
    .unwrap();
    std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o500)).unwrap();
    std::fs::write(migrations.join("in-progress.json"), "pending").unwrap();
    sweep(&home.path, NOW, &mut store).unwrap();
    assert!(snapshot.exists());
    std::fs::remove_file(migrations.join("in-progress.json")).unwrap();
    for _ in 0..6 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    if snapshot.exists() {
        std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert!(!snapshot.exists());
    assert!(!migrations.join(format!("{name}.applied.json")).exists());
}

/// Creates one owner-read-only `v2-state-upgrade` snapshot `seconds` old
/// relative to `NOW`, with its applied marker when `applied`.
fn recent_snapshot(migrations: &std::path::Path, age: u64, hex: char, applied: bool) -> String {
    let name = format!(
        "{}-{}-v2-state-upgrade",
        NOW as u64 - age,
        hex.to_string().repeat(32)
    );
    let snapshot = migrations.join(&name);
    fs::private_dir(&snapshot).unwrap();
    std::fs::write(snapshot.join("state.db"), "fixture").unwrap();
    std::fs::write(snapshot.join("COMPLETE"), "ok").unwrap();
    std::fs::set_permissions(
        snapshot.join("COMPLETE"),
        std::fs::Permissions::from_mode(0o400),
    )
    .unwrap();
    std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o500)).unwrap();
    if applied {
        std::fs::write(migrations.join(format!("{name}.applied.json")), "{}").unwrap();
    }
    name
}

/// Only the newest applied snapshots survive inside the age window: a third
/// applied one is removed with its marker, while an unapplied snapshot, even
/// an older one, and every snapshot during an unfinished migration, recovery
/// or rollback journal stay.
#[test]
fn migration_snapshots_keep_only_the_newest_applied() {
    let home = common::Home::new();
    let mut store = home.store();
    let migrations = home.path.join("migrations");
    fs::private_dir(&migrations).unwrap();
    assert_eq!(agent_run_core::housekeeping::MIGRATION_SNAPSHOTS_KEPT, 2);
    let unapplied = recent_snapshot(&migrations, 4_000, 'e', false);
    let oldest = recent_snapshot(&migrations, 3_000, 'a', true);
    let middle = recent_snapshot(&migrations, 2_000, 'b', true);
    let newest = recent_snapshot(&migrations, 1_000, 'c', true);
    // A journal naming the oldest snapshot blocks every removal.
    std::fs::write(
        migrations.join("in-progress.json"),
        format!(r#"{{"snapshot":{:?}}}"#, migrations.join(&oldest)),
    )
    .unwrap();
    for _ in 0..3 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    for name in [&unapplied, &oldest, &middle, &newest] {
        assert!(
            migrations.join(name).exists(),
            "{name} kept under a journal"
        );
    }
    std::fs::remove_file(migrations.join("in-progress.json")).unwrap();
    for _ in 0..6 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(!migrations.join(&oldest).exists());
    assert!(!migrations.join(format!("{oldest}.applied.json")).exists());
    for name in [&middle, &newest] {
        assert!(migrations.join(name).join("COMPLETE").exists(), "{name}");
        assert!(migrations.join(format!("{name}.applied.json")).exists());
    }
    assert!(migrations.join(&unapplied).join("COMPLETE").exists());
    for name in [&unapplied, &middle, &newest] {
        std::fs::set_permissions(
            migrations.join(name),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
    }
}

/// A retained special entry on an earlier page keeps COMPLETE until the entire tree is clear.
#[test]
fn migration_complete_survives_paginated_special_entry() {
    let home = common::Home::new();
    let mut store = home.store();
    let migrations = home.path.join("migrations");
    fs::private_dir(&migrations).unwrap();
    let name = "1700000000-abcdef0123456789abcdef0123456789-v2-state-upgrade";
    let snapshot = migrations.join(name);
    fs::private_dir(&snapshot).unwrap();
    let fifo = snapshot.join("00-special");
    let c_path = CString::new(fifo.to_string_lossy().as_bytes()).unwrap();
    // SAFETY: this path is NUL-free and confined to the disposable test home.
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    for n in 0..20 {
        std::fs::write(snapshot.join(format!("file-{n:02}")), "x").unwrap();
    }
    std::fs::write(snapshot.join("COMPLETE"), "ok").unwrap();
    std::fs::write(migrations.join(format!("{name}.applied.json")), "{}").unwrap();
    std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o500)).unwrap();
    for _ in 0..5 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(
        snapshot.join("COMPLETE").exists(),
        "a paginated FIFO cannot strand the snapshot"
    );
    std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_file(&fifo).unwrap();
    std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o500)).unwrap();
    for _ in 0..5 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    if snapshot.exists() {
        std::fs::set_permissions(&snapshot, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert!(!snapshot.exists());
}

/// Cursor progress reaches an eligible tree after more than sixteen undeletable roots.
#[test]
fn blocked_first_batch_does_not_starve_later_orphan() {
    let home = common::Home::new();
    let mut store = home.store();
    for number in 0..17 {
        let id = format!("ag-20260101-000000-{number:010x}");
        let dir = home.path.join("agents").join(&id);
        fs::private_dir(&dir).unwrap();
        let fifo = CString::new(dir.join("held").to_string_lossy().as_bytes()).unwrap();
        // SAFETY: the temporary path is NUL-free and owned by this test.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    }
    let eligible = "ag-20260101-000000-fffffffffe";
    run_tree(&home, eligible);
    for _ in 0..6 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(!home.path.join("agents").join(eligible).exists());
}

/// Thirty-day daily logs expire; openable legacy streams and current-day names remain.
#[test]
fn daily_logs_expire_without_touching_legacy_or_recent_names() {
    let home = common::Home::new();
    let mut store = home.store();
    let logs = home.path.join("logs");
    fs::private_dir(&logs).unwrap();
    std::fs::write(logs.join("cli.2026-01-01.log"), "old").unwrap();
    std::fs::write(logs.join("cli.2035-01-01.log"), "future").unwrap();
    std::fs::write(logs.join("cli.log"), "legacy").unwrap();
    std::fs::write(home.path.join("capacity-worker.err.log"), "legacy launchd").unwrap();
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(!logs.join("cli.2026-01-01.log").exists());
    assert!(logs.join("cli.2035-01-01.log").exists());
    assert_eq!(
        std::fs::read_to_string(logs.join("cli.log")).unwrap(),
        "legacy"
    );
    assert!(home.path.join("capacity-worker.err.log").exists());
}

/// A planted symlink cannot redirect cleanup outside the disposable home.
#[test]
fn symlink_escape_is_retained_without_touching_target() {
    let home = common::Home::new();
    let mut store = home.store();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("sentinel"), "safe").unwrap();
    fs::private_dir(&home.path.join("agents")).unwrap();
    std::os::unix::fs::symlink(
        outside.path(),
        home.path.join("agents/ag-20260101-000000-0123456789"),
    )
    .unwrap();
    sweep(&home.path, NOW, &mut store).unwrap();
    assert_eq!(
        std::fs::read_to_string(outside.path().join("sentinel")).unwrap(),
        "safe"
    );
}

/// Live and refused relay sockets remain untouched: refusal alone cannot prove
/// the listener is dead, because a live Unix socket can have a full backlog.
#[test]
fn live_and_refused_relay_sockets_are_retained() {
    let home = common::Home::new();
    let mut store = home.store();
    let live = home.path.join("ar-cdx-v4-live.sock");
    let stale = home.path.join("ar-cdx-v4-stale.sock");
    let listener = std::os::unix::net::UnixListener::bind(&live).unwrap();
    drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
    for _ in 0..3 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(live.exists());
    assert!(stale.exists(), "a refused endpoint is not proven dead");
    drop(listener);
}

/// A complete no-garbage scan ends by the longest namespace, not the LCM of batch counts.
#[test]
fn retained_namespaces_finish_one_scan_round_promptly() {
    let home = common::Home::new();
    let mut store = home.store();
    for index in 0..31 {
        run_tree(&home, &format!("ag-20350101-000000-{index:010x}"));
    }
    let logs = home.path.join("logs");
    fs::private_dir(&logs).unwrap();
    for day in 1..=31 {
        std::fs::write(logs.join(format!("cli.2035-01-{day:02}.log")), "future").unwrap();
    }
    for day in 1..=16 {
        std::fs::write(logs.join(format!("mcp.2035-02-{day:02}.log")), "future").unwrap();
    }
    let mut calls = 0;
    loop {
        calls += 1;
        let progress = sweep(&home.path, NOW, &mut store).unwrap();
        if progress == 0 {
            break;
        }
        assert!(
            calls < 4,
            "retained namespaces must finish by the longest 3-batch scan"
        );
    }
    assert_eq!(
        std::fs::read_dir(home.path.join("agents")).unwrap().count(),
        31
    );
    assert_eq!(std::fs::read_dir(logs).unwrap().count(), 47);
}

/// A parent runtime reaching EOF still revisits its late child until that child drains.
#[test]
fn nested_runtime_scan_reaches_late_orphan() {
    let home = common::Home::new();
    let mut store = home.store();
    fs::private_dir(&home.path.join("agents")).unwrap();
    let mut late_runs = None;
    for runtime in 0..17 {
        let runs = home.path.join(format!("runtimes/r{runtime:02}/home/runs"));
        fs::private_dir(&runs).unwrap();
        if runtime == 16 {
            late_runs = Some(runs);
        }
    }
    let runs = late_runs.unwrap();
    for index in 0..31 {
        fs::private_dir(&runs.join(format!("ag-20350101-000000-{index:010x}"))).unwrap();
    }
    let orphan = runs.join("ag-20260101-000000-fffffffffe");
    fs::private_dir(&orphan).unwrap();
    std::fs::write(orphan.join("answer.md"), "old").unwrap();
    let mut finished = false;
    let mut observed = Vec::new();
    for _ in 0..6 {
        let progress = sweep(&home.path, NOW, &mut store).unwrap();
        observed.push((progress, orphan.exists()));
        if !orphan.exists() && progress == 0 {
            finished = true;
            break;
        }
    }
    assert!(
        finished,
        "late nested orphan must drain and the scan round must become idle: {observed:?}"
    );
}

/// Run trees whose durable rows were count-pruned — far younger than fourteen
/// days — reclaim on later passes, while a retained row, a registered
/// credential reference and a tree whose recency the store cannot prove all
/// stay protected.
#[test]
fn count_pruned_run_trees_reclaim_after_database_pruning() {
    let home = common::Home::new();
    let mut store = home.store();
    let retained_id = "ag-20270101-000000-0000000001";
    let pruned_id = "ag-20270101-000000-0000000002";
    let future_id = "ag-20350101-000000-0000000003";
    let credential_id = "ag-20270101-000000-0000000004";
    for id in [retained_id, pruned_id, future_id, credential_id] {
        run_tree(&home, id);
    }
    // The same run also owns a runtime run tree, reclaimed with its agent row.
    let runtime_run = home.path.join("runtimes/mock/home/runs").join(pruned_id);
    fs::private_dir(&runtime_run).unwrap();
    std::fs::write(runtime_run.join("transcript.jsonl"), "fixture").unwrap();
    // A hundred filler sessions keep the store above the newest-hundred cap,
    // with the count boundary above every 2027-encoded tree below.
    for index in 0..100 {
        session_row(
            &store,
            &format!("ag-20280101-000000-{index:010x}"),
            NOW - 2_000.0 + index as f64,
        );
    }
    session_row(&store, retained_id, NOW - 3_000.0);
    session_row(&store, pruned_id, NOW - 3_000.0);
    store.conn.execute(
        "INSERT INTO provider_accounts(account_id,auth_family,secret_ref,status,created_at,updated_at)
         VALUES('fixture','api_key',?,'disabled',1,1)",
        [format!(
            "file:{}/agents/{credential_id}/secret",
            home.path.display()
        )],
    )
    .unwrap();
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    // Retained rows still protect both of the pruned run's trees.
    assert!(home.path.join("agents").join(pruned_id).exists());
    assert!(runtime_run.exists());
    // Database retention removed the row — count expiry does this at any age.
    store
        .conn
        .execute("DELETE FROM agents WHERE id=?", [pruned_id])
        .unwrap();
    for _ in 0..4 {
        sweep(&home.path, NOW, &mut store).unwrap();
    }
    assert!(
        !home.path.join("agents").join(pruned_id).exists(),
        "a count-pruned run tree must reclaim without waiting fourteen days"
    );
    assert!(
        !runtime_run.exists(),
        "the runtime run tree reclaims with it"
    );
    for id in [retained_id, credential_id, future_id] {
        assert!(home.path.join("agents").join(id).exists(), "retained {id}");
    }
}

/// A run admitted in the same wall-clock second as the pass cannot lose its
/// tree: ids resolve only to seconds while the pass runs at a fractional
/// instant, so the decision re-reads the durable row after observing the tree.
/// The pruned tree in that same second still reclaims, and an unproved recent
/// orphan keeps the fourteen-day rule.
#[test]
fn same_second_admission_survives_count_reclamation() {
    let home = common::Home::new();
    let mut store = home.store();
    // The pass runs at a fractional instant inside this encoded second.
    let now = 2_000_000_000.8;
    let racer_id = "ag-20330518-033320-00000000b2";
    let pruned_id = "ag-20330518-033320-00000000a1";
    let orphan_id = "ag-20330518-034400-00000000c3";
    run_tree(&home, racer_id);
    run_tree(&home, pruned_id);
    run_tree(&home, orphan_id);
    // A hundred and one sessions whose latest admissions sit in the future
    // keep the count boundary above the shared second.
    for index in 0..100 {
        session_row(
            &store,
            &format!("ag-20330518-040000-{index:010x}"),
            now + 600.0 + index as f64,
        );
    }
    // The racer's row exists by the time the pass decides, exactly like an
    // admission that committed after the pass's protection snapshot.
    session_row(&store, racer_id, now + 700.0);
    for _ in 0..4 {
        sweep(&home.path, now, &mut store).unwrap();
    }
    assert!(
        home.path.join("agents").join(racer_id).exists(),
        "a same-second admission must survive the fractional pass instant"
    );
    assert!(
        !home.path.join("agents").join(pruned_id).exists(),
        "a rowless tree below the boundary still reclaims in the same second"
    );
    assert!(
        home.path.join("agents").join(orphan_id).exists(),
        "a recent orphan above the boundary keeps the fourteen-day rule"
    );
}

/// After database retention converges to exactly the newest hundred sessions,
/// filesystem collection still follows: the pruned session's `agents/` and
/// runtime trees reclaim at the cap, while every retained root's tree stays
/// protected.
#[test]
fn collection_follows_database_convergence_to_the_cap() {
    let home = common::Home::new();
    let mut store = home.store();
    let mut ids = Vec::new();
    for index in 0..101 {
        let id = format!("ag-20280101-000000-{index:010x}");
        session_row(&store, &id, NOW - 5_000.0 + index as f64);
        run_tree(&home, &id);
        ids.push(id);
    }
    let oldest = ids[0].clone();
    let runtime_run = home.path.join("runtimes/mock/home/runs").join(&oldest);
    fs::private_dir(&runtime_run).unwrap();
    std::fs::write(runtime_run.join("transcript.jsonl"), "fixture").unwrap();
    // Drain database retention: the count-expired lineage goes and exactly a
    // hundred recent sessions remain, none old enough for age expiry.
    for _ in 0..8 {
        if store.prune_history(NOW).unwrap() == 0 {
            break;
        }
    }
    let stored: i64 = store
        .conn
        .query_row(
            "SELECT count(DISTINCT COALESCE(NULLIF(root_agent_id,''),id)) FROM agents",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, 100, "database retention converges to the cap");
    let gone: i64 = store
        .conn
        .query_row("SELECT count(*) FROM agents WHERE id=?", [&oldest], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(gone, 0, "the count-expired session's row is gone");
    // A pass scans only a bounded batch, in filesystem-dependent order.
    // Allow a complete round and require the collector to become idle.
    let mut idle = false;
    for _ in 0..16 {
        if sweep(&home.path, NOW, &mut store).unwrap() == 0 {
            idle = true;
            break;
        }
    }
    assert!(idle, "filesystem collection must finish its scan");
    assert!(
        !home.path.join("agents").join(&oldest).exists(),
        "the pruned session's tree reclaims at the cap"
    );
    assert!(
        !runtime_run.exists(),
        "the pruned session's runtime tree reclaims with it"
    );
    for id in &ids[1..] {
        assert!(home.path.join("agents").join(id).exists(), "retained {id}");
    }
}
