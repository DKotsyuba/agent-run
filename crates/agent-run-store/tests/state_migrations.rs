//! Ports the behaviors of `tests/test_state_migrations.py` to the Rust store.
//!
//! Historical-version fixtures are built from the migration SQL chain itself
//! (the v1 fixture is the same `tests/fixtures/schema_v1.sql` the Python
//! suite uses, then `agent_run::state::migrations::pending_files()` --
//! embedded verbatim from `src/agent_run/state/migrations/*.sql` -- is
//! replayed forward), so no Python process runs at test time.
use agent_run_store::{Store, VERSION, migrations};
use regex::Regex;
use rusqlite::{Connection, MAIN_DB, TransactionBehavior, params};
use std::path::Path;

const V1_SCHEMA: &str = include_str!("fixtures/schema_v1.sql");
const V1_AGENTS: [&str; 3] = ["agt_alpha", "agt_beta", "agt_gamma"];

/// A `state.db` built at `version` by executing the v1 fixture and then every
/// migration file up to and including `version`, exactly as the real chain
/// would leave a store that stopped at that version.
fn build_fixture(path: &Path, version: i64) -> Connection {
    if version >= 2 {
        // Python produced the historical fixtures only through v19; v20 on
        // are Rust preparation fixtures, rebuilt at each schema bump.
        let fixture_name = if version == VERSION || version >= 20 {
            format!("current-v{version}.sqlite")
        } else {
            format!("historical-v{version}.sqlite")
        };
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../tests/fixtures/baseline/db/{fixture_name}"));
        std::fs::copy(fixture, path).unwrap();
        return Connection::open(path).unwrap();
    }
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(V1_SCHEMA).unwrap();
    for (target, sql) in migrations::pending_files() {
        if *target > version {
            break;
        }
        conn.execute_batch(sql).unwrap();
    }
    conn.pragma_update(None, "user_version", version).unwrap();
    conn
}

/// Historical sessions migrate with no fabricated owner evidence.
#[test]
fn v43_migration_leaves_existing_orchestrator_owner_unknown() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 43);
    conn.execute(
        "INSERT INTO orchestrator_sessions(id,transport,external_session_id,created_at,last_seen_at)
         VALUES('legacy-owner','claude_uds','historical-chat',1,1)",
        [],
    ).unwrap();
    drop(conn);

    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    let owner: Option<u32> = store
        .conn
        .query_row(
            "SELECT owner_uid FROM orchestrator_sessions WHERE id='legacy-owner'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(owner, None);
    assert_eq!(store.health().unwrap()["schema_version"], VERSION);
}

/// v45 data and command identities survive without inventing watch provenance.
#[test]
fn v45_migration_preserves_existing_commands_and_has_no_watches() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 45);
    let commands = conn
        .query_row("SELECT count(*) FROM commands", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    drop(conn);
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(user_version(&store.conn), VERSION);
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM commands", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        commands
    );
    for table in ["process_watches", "process_watch_requests"] {
        assert_eq!(
            store
                .conn
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

/// v46 history migrates with unknown task-record facts: no reason, no
/// replacement, no verdict, no record and no turn references, and the
/// projection queue only fills from later facts.
#[test]
fn v46_migration_leaves_task_record_facts_unknown() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 46);
    let agents = agent_count(&conn);
    drop(conn);
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(user_version(&store.conn), VERSION);
    assert_eq!(agent_count(&store.conn), agents);
    let count = |sql: &str| {
        store
            .conn
            .query_row(sql, [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(
        count(
            "SELECT count(*) FROM agents WHERE resume_reason IS NOT NULL OR replaces_agent_id IS NOT NULL OR rate_reminded_at IS NOT NULL OR turn_ref_journal IS NOT NULL"
        ),
        0
    );
    assert_eq!(
        count(
            "SELECT count(*) FROM messages WHERE turn_ref IS NOT NULL OR parent_tool_ref IS NOT NULL"
        ),
        0
    );
    for table in ["agent_verdicts", "task_records", "task_record_queue"] {
        assert_eq!(
            count(&format!("SELECT count(*) FROM {table}")),
            0,
            "{table}"
        );
    }
    // A verdict on a retained terminal execution enqueues its re-projection.
    let terminal: Option<String> = store
        .conn
        .query_row(
            "SELECT id FROM agents WHERE status IN ('succeeded','failed','timed_out','cancelled','lost') LIMIT 1",
            [],
            |row| row.get(0),
        )
        .ok();
    if let Some(id) = terminal {
        store
            .conn
            .execute(
                "INSERT INTO agent_verdicts(execution_id,verdict,at) VALUES(?,'accept',1)",
                [&id],
            )
            .unwrap();
        assert_eq!(count("SELECT generation FROM task_record_queue"), 1);
    }
}

fn insert_v1_agents(conn: &Connection) {
    for (index, id) in V1_AGENTS.iter().enumerate() {
        conn.execute(
            "INSERT INTO agents (id, runtime, model, profile, task, task_summary, workdir, \
             request_json, status, created_at, timeout_seconds, config_revision) \
             VALUES (?1,'codex','model','profile','task','summary','/tmp','{}','running',?2,10.0,'cfg')",
            params![id, index as f64],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events (agent_id, at, kind) VALUES (?1, 1.0, 'created')",
            params![id],
        )
        .unwrap();
    }
}

fn open_ro(path: &Path) -> Connection {
    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn user_version(conn: &Connection) -> i64 {
    conn.pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap()
}

fn agent_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM agents", [], |r| r.get(0))
        .unwrap()
}

/// Every application table/index/trigger with insignificant whitespace and
/// SQLite-added identifier quotes normalized away (mirrors Python's
/// `_schema_objects` in `tests/test_state_migrations.py`).
fn schema_objects(conn: &Connection) -> Vec<(String, String, String)> {
    let quotes = Regex::new(r#""([A-Za-z_][A-Za-z0-9_]*)""#).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT type, name, sql FROM sqlite_master \
             WHERE type IN ('table','index','trigger') AND name NOT LIKE 'sqlite_%'",
        )
        .unwrap();
    let mut rows: Vec<(String, String, String)> = stmt
        .query_map([], |r| {
            let sql: Option<String> = r.get(2)?;
            Ok((r.get(0)?, r.get(1)?, sql.unwrap_or_default()))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for row in &mut rows {
        let unquoted = quotes.replace_all(&row.2, "$1");
        row.2 = unquoted.split_whitespace().collect::<Vec<_>>().join(" ");
    }
    rows.sort();
    rows
}

fn fresh_schema_objects() -> Vec<(String, String, String)> {
    let home = tempfile::tempdir().unwrap();
    Store::initialize(home.path()).unwrap();
    let conn = open_ro(&home.path().join("state.db"));
    schema_objects(&conn)
}

// --- (a) every historical version reaches a schema identical to fresh ---

/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_migrated_store_is_indistinguishable_from_a_fresh_one`.
/// Mirrors `tests/test_state_migrations.py::V2UpgradeTests::test_v2_migrated_store_is_indistinguishable_from_a_fresh_one`.
#[test]
fn every_historical_version_migrates_to_a_schema_indistinguishable_from_fresh() {
    let fresh = fresh_schema_objects();
    for version in 1..VERSION {
        let home = tempfile::tempdir().unwrap();
        let db_path = home.path().join("state.db");
        drop(build_fixture(&db_path, version));
        assert_eq!(
            migrations::migrate(&db_path).unwrap(),
            VERSION,
            "version {version}"
        );
        let migrated = open_ro(&db_path);
        assert_eq!(user_version(&migrated), VERSION, "version {version}");
        assert_eq!(
            migrated
                .pragma_query_value(None, "auto_vacuum", |r| r.get::<_, i64>(0))
                .unwrap(),
            2,
            "incremental reclamation must be prepared from v{version}"
        );
        assert_eq!(
            schema_objects(&migrated),
            fresh,
            "store migrated from v{version} drifted from a fresh schema"
        );
    }
}

/// Historical attempts gain no manufactured launch or kernel identity.
#[test]
fn v37_launch_migration_preserves_historical_attempts_unqualified() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 37);
    let before: String = conn.query_row("SELECT json_group_array(json_array(id,agent_id,process_identity,phase)) FROM (SELECT * FROM attempts ORDER BY id)", [], |r| r.get(0)).unwrap();
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let migrated = open_ro(&path);
    let after: String = migrated.query_row("SELECT json_group_array(json_array(id,agent_id,process_identity,phase)) FROM (SELECT * FROM attempts ORDER BY id)", [], |r| r.get(0)).unwrap();
    assert_eq!(before, after);
    assert_eq!(
        migrated
            .query_row("SELECT count(*) FROM attempt_launches", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// R2 upgrades a bound R1 launch without manufacturing an admission or receipt.
#[test]
fn v38_attempt_migration_preserves_launch_and_starts_authority_empty() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 38);
    conn.execute("INSERT INTO attempt_launches(spawn_key,execution_id,sequence,attempt_id,launch_id,state,boot_id,pid_namespace_inode,uid,pid,start_ticks) VALUES('fixture-key','fixture-execution',1,'fixture-attempt','00000000-0000-4000-8000-000000000001','bound','00000000-0000-4000-8000-000000000002',11,1000,123,456)", []).unwrap();
    let before:String=conn.query_row("SELECT json_array(spawn_key,execution_id,sequence,attempt_id,launch_id,state,boot_id,pid_namespace_inode,uid,pid,start_ticks) FROM attempt_launches WHERE spawn_key='fixture-key'",[],|r|r.get(0)).unwrap();
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = open_ro(&path);
    let after:String=conn.query_row("SELECT json_array(spawn_key,execution_id,sequence,attempt_id,launch_id,state,boot_id,pid_namespace_inode,uid,pid,start_ticks) FROM attempt_launches WHERE spawn_key='fixture-key'",[],|r|r.get(0)).unwrap();
    assert_eq!(before, after);
    for table in [
        "attempt_pending_checks",
        "attempt_pending_current",
        "attempt_role_qualifications",
        "attempt_admissions",
        "attempt_current_receipts",
        "attempt_namespace_retirements",
    ] {
        assert_eq!(
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
    }
}

/// R3 never invents old native effects when upgrading an R2 store.
#[test]
fn v39_owner_effect_migration_preserves_r2_receipts() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 39);
    conn.execute("INSERT INTO attempt_admissions(intent_id,security_digest,pool_route_json,state) VALUES('old-intent',?,'{}','aborted_before_admit')",["a".repeat(64)]).unwrap();
    let before:String=conn.query_row("SELECT json_array(intent_id,security_digest,pool_route_json,state) FROM attempt_admissions WHERE intent_id='old-intent'",[],|r|r.get(0)).unwrap();
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = open_ro(&path);
    let after:String=conn.query_row("SELECT json_array(intent_id,security_digest,pool_route_json,state) FROM attempt_admissions WHERE intent_id='old-intent'",[],|r|r.get(0)).unwrap();
    assert_eq!(before, after);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM owner_effects", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    for trigger in [
        "attempt_launches_no_delete",
        "attempt_role_qualifications_no_delete",
        "attempt_pending_checks_no_delete",
        "attempt_admissions_no_delete",
        "attempt_pending_current_no_delete",
        "attempt_current_receipts_no_delete",
        "attempt_namespace_retirements_no_delete",
        "owner_effects_no_delete",
    ] {
        assert!(
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=?)",
                [trigger],
                |r| r.get::<_, bool>(0)
            )
            .unwrap(),
            "{trigger}"
        );
    }
}

/// V37 adds hold storage without rewriting existing identity, pins, receipts or agent history.
#[test]
fn v36_hold_migration_preserves_identity_pins_receipts_and_history() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 36);
    agent_run_store::fixture::fenced(&conn).unwrap();
    let root: String = conn
        .query_row("SELECT id FROM agents ORDER BY id LIMIT 1", [], |row| {
            row.get(0)
        })
        .unwrap();
    for (digit, released) in [('1', 0), ('2', 1)] {
        conn.execute(
            "INSERT INTO history_pins(pin_id,root_agent_id,released) VALUES(?,?,?)",
            params![
                format!("pin_{}", digit.to_string().repeat(32)),
                root,
                released
            ],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO start_batch_receipts(request_id,fingerprint_version,fingerprint,receipt_json) VALUES(?,1,?,?)",
        params!["fixture-batch", "a".repeat(64), r#"{"fixture":true}"#],
    )
    .unwrap();
    let identity: String = conn
        .query_row(
            "SELECT store_id FROM store_identity WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let pins_sql = "SELECT json_group_array(json_array(pin_id,root_agent_id,released)) FROM (SELECT * FROM history_pins ORDER BY pin_id)";
    let receipts_sql = "SELECT json_group_array(json_array(request_id,fingerprint_version,fingerprint,receipt_json)) FROM (SELECT * FROM start_batch_receipts ORDER BY request_id)";
    let pins: String = conn.query_row(pins_sql, [], |row| row.get(0)).unwrap();
    let receipts: String = conn.query_row(receipts_sql, [], |row| row.get(0)).unwrap();
    assert_ne!(pins, "[]");
    assert_ne!(receipts, "[]");
    let agents = agent_count(&conn);
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let migrated = open_ro(&path);
    assert_eq!(
        migrated
            .query_row(
                "SELECT store_id FROM store_identity WHERE singleton=1",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        identity
    );
    assert_eq!(
        migrated
            .query_row(pins_sql, [], |row| row.get::<_, String>(0))
            .unwrap(),
        pins
    );
    assert_eq!(
        migrated
            .query_row(receipts_sql, [], |row| row.get::<_, String>(0))
            .unwrap(),
        receipts
    );
    assert_eq!(agent_count(&migrated), agents);
    assert_eq!(
        migrated
            .query_row("SELECT count(*) FROM lineage_holds", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        migrated
            .query_row("SELECT count(*) FROM lineage_hold_targets", [], |row| row
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
    assert_eq!(schema_objects(&migrated), fresh_schema_objects());
}

/// Empty v34 maintenance tables can be removed without altering delivery history.
#[test]
fn v34_empty_maintenance_upgrades_and_preserves_deliveries() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 34);
    let deliveries_sql = "SELECT json_group_array(json_array(\
        id,agent_id,orchestrator_session_id,terminal_event_seq,state,attempts,lease_owner,\
        lease_until,next_attempt_at,remote_message_id,last_error,ambiguous_result)) FROM deliveries";
    let deliveries: String = conn
        .query_row(deliveries_sql, [], |row| row.get(0))
        .unwrap();
    let agents = agent_count(&conn);
    drop(conn);

    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(user_version(&conn), VERSION);
    assert_eq!(agent_count(&conn), agents);
    assert_eq!(
        conn.query_row(deliveries_sql, [], |row| row.get::<_, String>(0))
            .unwrap(),
        deliveries
    );
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
    conn.execute(
        "INSERT INTO service_restarts(request_id,phase,started_at,boot_id) \
         VALUES('finished-fixture','preparing',1,'boot')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO service_restart_agents(restart_id,agent_id,resume_status) \
         SELECT (SELECT id FROM service_restarts WHERE request_id='finished-fixture'), \
                id,'finished' FROM agents LIMIT 1",
        [],
    )
    .unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM service_restart_agents WHERE resume_status='finished'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
}

/// Any v34 maintenance row prevents migration and remains byte-for-byte recoverable.
#[test]
fn v34_maintenance_history_refuses_upgrade_without_modifying_database() {
    // Isolate every table, including orphaned rows, so each emptiness check matters.
    let cases = [
        (
            "maintenance_fences",
            "INSERT INTO maintenance_fences(request_id,created_at,member_count) VALUES('keep',1,0)",
        ),
        (
            "maintenance_cohort",
            "INSERT INTO maintenance_cohort(epoch,agent_id,status,sequence,attempts_json) VALUES(1,'keep','running',1,'[]')",
        ),
        (
            "maintenance_recipients",
            "INSERT INTO maintenance_recipients(epoch,orchestrator_session_id,transport,external_session_id,anchor_agent_id,before_delivery_id) VALUES(1,'keep','transport','session','agent','delivery')",
        ),
        (
            "maintenance_checkpoints",
            "INSERT INTO maintenance_checkpoints(epoch,agent_id,attempt_id,challenge_id,requested_at) VALUES(1,'agent','keep',printf('%064d',0),1)",
        ),
        (
            "maintenance_parks",
            "INSERT INTO maintenance_parks(epoch,agent_id,attempt_id,native_event_seq,proof_sha256,parked_at) VALUES(1,'keep','attempt',1,printf('%064d',0),1)",
        ),
        (
            "maintenance_resumes",
            "INSERT INTO maintenance_resumes(epoch,agent_id,request_id,source_attempt_id,target_attempt_id,target_number,account_id,source_proof_sha256,writer_epoch,claimed_at,preflight_json) VALUES(1,'agent','keep','source','target',2,'account',printf('%064d',0),1,1,'{}')",
        ),
    ];
    for (table, insert) in cases {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("state.db");
        let conn = build_fixture(&path, 34);
        conn.pragma_update(None, "foreign_keys", false).unwrap();
        conn.execute(insert, []).unwrap();
        drop(conn);
        let before = std::fs::read(&path).unwrap();

        let error = migrations::migrate(&path).unwrap_err().to_string();
        assert!(
            error.contains("maintenance history exists"),
            "{table}: {error}"
        );
        assert!(error.contains("preserve the database"), "{table}: {error}");
        assert_eq!(std::fs::read(&path).unwrap(), before, "{table}");
        let backup = migrations::backup_path(&path, 35);
        assert!(backup.is_file(), "{table}");
        for database in [&path, &backup] {
            let conn = open_ro(database);
            assert_eq!(user_version(&conn), 34, "{table}");
            assert_eq!(
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                1,
                "{table}"
            );
        }
    }
}

/// Schema 32 upgrades without changing history; a colliding table rolls back
/// the 32→33 step and retains the pre-migration SQLite backup.
#[test]
fn v32_binding_cooldown_upgrade_and_failed_step_recovery() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 32);
    let before = agent_count(&conn);
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let upgraded = open_ro(&path);
    assert_eq!(user_version(&upgraded), VERSION);
    assert_eq!(agent_count(&upgraded), before);
    assert_eq!(
        upgraded
            .query_row("SELECT COUNT(*) FROM binding_cooldowns", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        upgraded
            .pragma_query_value(None, "integrity_check", |row| row.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    assert_eq!(schema_objects(&upgraded), fresh_schema_objects());
    drop(upgraded);

    let failed_home = tempfile::tempdir().unwrap();
    let failed_path = failed_home.path().join("state.db");
    let conn = build_fixture(&failed_path, 32);
    let before = agent_count(&conn);
    conn.execute_batch("CREATE TABLE binding_cooldowns(wrong TEXT)")
        .unwrap();
    drop(conn);
    assert!(migrations::migrate(&failed_path).is_err());
    let backup = migrations::backup_path(&failed_path, 33);
    assert!(backup.is_file());
    for path in [&failed_path, &backup] {
        let conn = open_ro(path);
        assert_eq!(user_version(&conn), 32);
        assert_eq!(agent_count(&conn), before);
        assert_eq!(
            conn.pragma_query_value(None, "integrity_check", |row| row.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }
}

/// A schema-31 upgrade adds the producer lookup index without changing durable
/// receipt identity/content or producer ordering watermarks.
#[test]
fn v31_upgrade_indexes_receipt_producers_without_changing_history() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let conn = build_fixture(&db_path, 31);
    agent_run_store::fixture::fenced(&conn).unwrap();
    let operation = agent_run_domain::storage::OperationId::new("migration-receipt", 1);
    conn.execute(
        "INSERT INTO operation_receipts(operation_id,digest,op_kind,producer_key,ordinal,authority_kind,authority_fingerprint,agent_id,outcome,result_json,writer_epoch,committed_at) VALUES(?1,?2,'fixture','migration-producer',1,'broker',?3,NULL,'committed','{}',1,1000)",
        params![operation.as_str(), "d".repeat(64), "f".repeat(64)],
    ).unwrap();
    conn.execute(
        "INSERT INTO writer_producers VALUES('migration-producer',1,'0000000000000000',0,NULL,1000)",
        [],
    ).unwrap();
    drop(conn);
    assert_eq!(migrations::migrate(&db_path).unwrap(), VERSION);
    let migrated = open_ro(&db_path);
    let receipt: (String, String) = migrated
        .query_row(
            "SELECT digest,result_json FROM operation_receipts WHERE operation_id=?",
            [operation.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(receipt, ("d".repeat(64), "{}".into()));
    assert_eq!(
        migrated
            .query_row(
                "SELECT last_ordinal FROM writer_producers WHERE producer_key='migration-producer'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        1
    );
    assert!(
        schema_objects(&migrated)
            .iter()
            .any(|(_, name, _)| name == "operation_receipts_producer")
    );
}

/// The committed current-version binary fixture is a real current store,
/// including its triggers and singleton quota revision, not a stale dev copy.
#[test]
fn current_binary_fixture_matches_fresh_schema() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let fixture = build_fixture(&db_path, VERSION);
    assert_eq!(user_version(&fixture), VERSION);
    assert_eq!(
        fixture
            .pragma_query_value(None, "auto_vacuum", |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(schema_objects(&fixture), fresh_schema_objects());
    for required in [
        "quota_capacity_revision",
        "attempt_quota_keys",
        "attempt_quota_keys_account_guard",
        "attempts_selected_account_immutable",
        "attempt_quota_keys_immutable",
        "quota_exhaustion",
        "idx_capacity_samples_account_key",
        "managed_service_generations",
        "managed_service_leases",
        "agent_service_gates",
        "process_ownership",
        "process_members",
    ] {
        assert!(
            schema_objects(&fixture)
                .iter()
                .any(|(_, name, _)| name == required)
        );
    }
    drop(fixture);
    assert_eq!(
        agent_run_store::fixture::initialize(home.path())
            .unwrap()
            .quota_capacity_revision()
            .unwrap(),
        0
    );
}

/// P3 keys upgrade without changing historical rows and cannot be deleted or
/// rewritten; newer schemas are never treated as a downgrade opportunity.
#[test]
fn p3_historical_migration_and_permanent_enrollment_fence() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let old = build_fixture(&path, 40);
    let old_agents = agent_count(&old);
    assert!(
        !schema_objects(&old)
            .iter()
            .any(|(_, name, _)| name == "managed_enrollments")
    );
    drop(old);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(agent_count(&conn), old_agents);
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
    conn.execute("INSERT INTO managed_enrollments(pool_route_json,pool_store_id,request_id,fingerprint_version,fingerprint,state) VALUES('{}','pool','key',1,?,'aborted')", ["a".repeat(64)]).unwrap();
    assert!(conn.execute("DELETE FROM managed_enrollments", []).is_err());
    assert!(
        conn.execute(
            "UPDATE managed_enrollments SET fingerprint=?",
            ["b".repeat(64)]
        )
        .is_err()
    );
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "user_version", VERSION + 1)
        .unwrap();
    drop(conn);
    assert!(migrations::migrate(&path).is_err());
    assert_eq!(user_version(&open_ro(&path)), VERSION + 1);
}

/// v41 terminal enrollment keys lose only their retained start request body;
/// fingerprints, pins, receipts, tombstones and ownership rows are unchanged,
/// and the new transition may clear the body only on its terminal update.
#[test]
fn p3_v41_to_v42_discards_terminal_request_bodies() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let old = build_fixture(&path, 41);
    assert_eq!(user_version(&old), 41);
    let insert = "INSERT INTO managed_enrollments(pool_route_json,pool_store_id,request_id,fingerprint_version,fingerprint,state,request_json,grant_json,receipt_id,receipt_json) VALUES('{}','pool',?,1,?,?,?,?,?,?)";
    let task = r#"{"jobs":[{"spec":{"task":"secret task text"}}]}"#;
    for (id, state, request, grant, receipt) in [
        (
            "admitted",
            "admitted",
            Some(task),
            Some("{}"),
            Some("receipt"),
        ),
        ("prepared", "prepared", Some(task), Some("{}"), None),
        ("aborted-prepared", "aborted", Some(task), Some("{}"), None),
        ("aborted-absent", "aborted", None, None, None),
    ] {
        old.execute(
            insert,
            rusqlite::params![
                id,
                "a".repeat(64),
                state,
                request,
                grant,
                receipt,
                receipt.map(|_| r#"{"receipt":"kept"}"#)
            ],
        )
        .unwrap();
    }
    old.execute("INSERT INTO managed_enrollment_members(lineage_root_id,pool_route_json,pool_store_id,pool_id,request_id,member_id,member_index) VALUES('root','{}','pool','pool','admitted','member',0)", []).unwrap();
    drop(old);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
    type Row = (
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let rows: Vec<Row> = conn
        .prepare("SELECT request_id,state,fingerprint,request_json,grant_json,receipt_json FROM managed_enrollments ORDER BY request_id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let kept = Some(r#"{"receipt":"kept"}"#.to_owned());
    let pin = Some("{}".to_owned());
    assert_eq!(
        rows,
        vec![
            (
                "aborted-absent".into(),
                "aborted".into(),
                "a".repeat(64),
                None,
                None,
                None
            ),
            (
                "aborted-prepared".into(),
                "aborted".into(),
                "a".repeat(64),
                None,
                pin.clone(),
                None
            ),
            (
                "admitted".into(),
                "admitted".into(),
                "a".repeat(64),
                None,
                pin.clone(),
                kept
            ),
            (
                "prepared".into(),
                "prepared".into(),
                "a".repeat(64),
                Some(task.into()),
                pin,
                None
            ),
        ]
    );
    let member: i64 = conn
        .query_row(
            "SELECT count(*) FROM managed_enrollment_members WHERE request_id='admitted'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(member, 1);
    // A terminal transition that retains the body, or a later rewrite, is refused.
    assert!(conn.execute("UPDATE managed_enrollments SET state='admitted',receipt_id='r2',receipt_json='{}' WHERE request_id='prepared'", []).is_err());
    assert!(
        conn.execute(
            "UPDATE managed_enrollments SET request_json='{}' WHERE request_id='admitted'",
            []
        )
        .is_err()
    );
    assert!(
        conn.execute(
            "DELETE FROM managed_enrollments WHERE request_id='aborted-absent'",
            []
        )
        .is_err()
    );
    assert_eq!(
        conn.execute("UPDATE managed_enrollments SET state='aborted',request_json=NULL WHERE request_id='prepared'", []).unwrap(),
        1
    );
}

/// Separate legacy databases receive independent stable IDs on migration.
#[test]
fn migration_assigns_independent_persistent_store_ids() {
    let mut ids = Vec::new();
    for _ in 0..2 {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state.db");
        drop(build_fixture(&path, 35));
        assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
        let conn = open_ro(&path);
        let id = agent_run_store::store_identity::read(&conn).unwrap();
        drop(conn);
        assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
        assert_eq!(
            agent_run_store::store_identity::read(&open_ro(&path)).unwrap(),
            id
        );
        ids.push(id);
    }
    assert_ne!(ids[0], ids[1]);
}

/// Physical preparation may survive a failed schema step; rows/version/backup stay recoverable.
#[test]
fn retention_migration_retries_after_physical_preparation() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 18);
    let before = agent_count(&conn);
    assert!(
        migrations::apply_one(
            &conn,
            &path,
            19,
            "CREATE TABLE partial_retention(id); INVALID SQL;"
        )
        .is_err()
    );
    assert_eq!(user_version(&conn), 18);
    assert_eq!(agent_count(&conn), before);
    assert!(migrations::backup_path(&path, 19).is_file());
    assert_eq!(
        conn.pragma_query_value(None, "auto_vacuum", |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = open_ro(&path);
    assert_eq!(agent_count(&conn), before);
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
}

/// Migrating v19 preserves every service-generation field and grants no external
/// ownership to old rows; new rows default to managed and reject invalid ownership.
#[test]
fn external_service_migration_preserves_managed_generations() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 19);
    conn.execute(
        "INSERT INTO managed_service_generations(\
         id,service_id,revision,definition_json,state,broker_identity_json,process_identity_json,\
         created_at,ready_at,checked_at,idle_since,failure_kind,cleanup_json) \
         VALUES('existing','service',?1,'{\"command\":\"/bin/true\"}','ready',\
         '{\"pid\":1234}','{\"pid\":5678}',1,2,3,4,NULL,'{\"confirmed\":false}')",
        ["a".repeat(64)],
    )
    .unwrap();
    /// All pre-v20 fields, encoded as one value to detect any migration data loss.
    const GENERATION: &str = "SELECT json_array(\
        id,service_id,revision,definition_json,state,broker_identity_json,process_identity_json,\
        created_at,ready_at,checked_at,idle_since,failure_kind,cleanup_json) \
        FROM managed_service_generations WHERE id='existing'";
    let before: String = conn.query_row(GENERATION, [], |row| row.get(0)).unwrap();
    drop(conn);

    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(user_version(&store.conn), VERSION);
    let after: String = store
        .conn
        .query_row(GENERATION, [], |row| row.get(0))
        .unwrap();
    assert_eq!(after, before);
    let ownership: String = store
        .conn
        .query_row(
            "SELECT ownership FROM managed_service_generations WHERE id='existing'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(ownership, "managed");
    for invalid in [None, Some("unknown")] {
        assert!(
            store
                .conn
                .execute(
                    "UPDATE managed_service_generations SET ownership=?1 WHERE id='existing'",
                    [invalid],
                )
                .is_err()
        );
    }
    store
        .conn
        .execute(
            "INSERT INTO managed_service_generations(id,service_id,revision,definition_json,state,\
         broker_identity_json,created_at) VALUES('new-managed','managed',?1,'{}','ready','{}',5)",
            ["b".repeat(64)],
        )
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO managed_service_generations(id,service_id,revision,definition_json,state,\
         broker_identity_json,created_at,ownership) \
         VALUES('new-external','external',?1,'{}','ready','{}',5,'external')",
            ["c".repeat(64)],
        )
        .unwrap();
    let owners: Vec<(String, String)> = store
        .conn
        .prepare("SELECT id,ownership FROM managed_service_generations ORDER BY id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        owners,
        vec![
            ("existing".into(), "managed".into()),
            ("new-external".into(), "external".into()),
            ("new-managed".into(), "managed".into()),
        ]
    );
    assert_eq!(schema_objects(&store.conn), fresh_schema_objects());
}

// --- (b) existing rows survive migration ---

/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_v1_home_opens_transparently_and_keeps_its_rows`.
#[test]
fn existing_rows_survive_migration_from_v1() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let build = build_fixture(&db_path, 1);
    insert_v1_agents(&build);
    drop(build);

    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(store.health().unwrap()["schema_version"], VERSION);
    let conn = open_ro(&db_path);
    assert_eq!(agent_count(&conn), V1_AGENTS.len() as i64);
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM events WHERE kind='created'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        V1_AGENTS.len() as i64
    );
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM events WHERE kind='historical_execution_policy' AND json_extract(data_json,'$.timeout_seconds')=10.0", [], |r| r.get::<_, i64>(0)).unwrap(), V1_AGENTS.len() as i64);
    for id in V1_AGENTS {
        let status: String = conn
            .query_row("SELECT status FROM agents WHERE id=?1", params![id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(status, "running");
    }
}

// --- (c) a newer-than-supported database is refused without modification ---

/// Mirrors `tests/test_state_migrations.py::MigrationRefusalTests::test_newer_schema_is_refused_without_touching_the_store`.
#[test]
fn newer_schema_is_refused_without_touching_the_store() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let build = build_fixture(&db_path, 1);
    insert_v1_agents(&build);
    build
        .execute_batch(&format!("PRAGMA user_version={}", VERSION + 1))
        .unwrap();
    drop(build);

    let error = migrations::migrate(&db_path).unwrap_err();
    assert!(
        error.to_string().contains("newer than this agent-run"),
        "{error}"
    );
    assert!(Store::open(home.path()).is_err());

    let conn = open_ro(&db_path);
    assert_eq!(user_version(&conn), VERSION + 1);
    assert_eq!(agent_count(&conn), V1_AGENTS.len() as i64);
    assert!(!migrations::backup_path(&db_path, VERSION).exists());
}

// --- (d) backup behavior: cleaned on success, retained (with rollback) on
// failure, and stale-but-understood backups are swept on a later open ---

/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_migration_is_idempotent_and_clears_a_stale_backup`.
#[test]
fn successful_migration_leaves_no_backup_files_behind() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 1));
    assert_eq!(migrations::migrate(&db_path).unwrap(), VERSION);
    let stale = migrations::backup_path(&db_path, VERSION);
    std::fs::write(&stale, b"stale").unwrap();
    assert_eq!(migrations::migrate(&db_path).unwrap(), VERSION);
    assert!(!stale.exists());
    for version in 2..=VERSION {
        assert!(!migrations::backup_path(&db_path, version).exists());
    }
}

/// Mirrors `tests/test_state_migrations.py::MigrationRefusalTests::test_failed_migration_rolls_back_and_leaves_the_backup`.
#[test]
fn failed_migration_rolls_back_and_leaves_the_pre_migration_backup() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let build = build_fixture(&db_path, 1);
    insert_v1_agents(&build);
    // Migration 002 creates `workflow_runs`; pre-creating it collides and the
    // v1->v2 step fails, so only the pre-v2 backup should ever exist.
    build
        .execute_batch("CREATE TABLE workflow_runs (wrong TEXT)")
        .unwrap();
    drop(build);

    let error = migrations::migrate(&db_path).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("rolled back"), "{message}");
    let backup = migrations::backup_path(&db_path, 2);
    assert!(message.contains(&backup.display().to_string()), "{message}");

    assert!(backup.is_file());
    let backup_conn = open_ro(&backup);
    assert_eq!(user_version(&backup_conn), 1);
    assert_eq!(agent_count(&backup_conn), V1_AGENTS.len() as i64);

    // The live store is untouched: still v1, same rows, so a retry starts
    // from the same place.
    let conn = open_ro(&db_path);
    assert_eq!(user_version(&conn), 1);
    assert_eq!(agent_count(&conn), V1_AGENTS.len() as i64);
}

/// Mirrors `tests/test_state_migrations.py::MigrationRefusalTests::test_failed_migration_rolls_back_and_leaves_the_backup`.
/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_migration_is_idempotent_and_clears_a_stale_backup`.
///
/// Exercise the durable states surrounding a commit: an uncommitted change is
/// discarded, a killed/failed migration leaves its pre-version snapshot, and a
/// post-commit stale snapshot is removed on the next open.
#[test]
fn migration_commit_boundaries_leave_consistent_recovery_state() {
    // Before commit: closing a connection with an open migration transaction
    // models a process crash before SQLite made the schema change durable.
    let before = tempfile::tempdir().unwrap();
    let before_path = before.path().join("state.db");
    let conn = build_fixture(&before_path, 1);
    insert_v1_agents(&conn);
    let before_backup = migrations::backup_path(&before_path, 2);
    conn.backup(
        MAIN_DB,
        &before_backup,
        None::<fn(rusqlite::backup::Progress)>,
    )
    .unwrap();
    conn.execute_batch("BEGIN IMMEDIATE; CREATE TABLE crash_before_commit(value TEXT)")
        .unwrap();
    drop(conn);
    let before_live = open_ro(&before_path);
    assert_eq!(user_version(&before_live), 1);
    assert_eq!(agent_count(&before_live), V1_AGENTS.len() as i64);
    assert!(
        before_live
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='crash_before_commit'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            == 0
    );
    assert_eq!(user_version(&open_ro(&before_backup)), 1);

    // During commit: a migration statement failure rolls back all prior DDL
    // and retains the snapshot that explains where recovery should resume.
    let during = tempfile::tempdir().unwrap();
    let during_path = during.path().join("state.db");
    let conn = build_fixture(&during_path, 1);
    insert_v1_agents(&conn);
    let failure = migrations::apply_one(
        &conn,
        &during_path,
        2,
        "CREATE TABLE crash_during_commit(value TEXT); SELECT no_such_function();",
    )
    .unwrap_err();
    assert!(failure.to_string().contains("rolled back"));
    assert_eq!(user_version(&conn), 1);
    assert_eq!(agent_count(&conn), V1_AGENTS.len() as i64);
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='crash_during_commit'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        0
    );
    assert!(migrations::backup_path(&during_path, 2).is_file());

    // After commit: the current version is authoritative and a leftover
    // pre-version snapshot is understood cleanup state, not a downgrade cue.
    let after = tempfile::tempdir().unwrap();
    let after_path = after.path().join("state.db");
    drop(build_fixture(&after_path, 1));
    assert_eq!(migrations::migrate(&after_path).unwrap(), VERSION);
    let after_backup = migrations::backup_path(&after_path, VERSION);
    let current = Connection::open(&after_path).unwrap();
    current
        .backup(
            MAIN_DB,
            &after_backup,
            None::<fn(rusqlite::backup::Progress)>,
        )
        .unwrap();
    drop(current);
    assert_eq!(migrations::migrate(&after_path).unwrap(), VERSION);
    assert_eq!(user_version(&open_ro(&after_path)), VERSION);
    assert!(!after_backup.exists());
}

/// Mirrors `tests/test_state_migrations.py::MigrationRegistryTests::test_stale_backup_cleanup_spares_newer_versions_snapshots`.
#[test]
fn opening_an_up_to_date_store_sweeps_understood_stale_backups_but_spares_newer_ones() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, VERSION));
    let own = migrations::backup_path(&db_path, VERSION);
    let newer = migrations::backup_path(&db_path, VERSION + 1);
    std::fs::write(&own, b"stale").unwrap();
    std::fs::write(&newer, b"stale").unwrap();

    assert_eq!(migrations::migrate(&db_path).unwrap(), VERSION);

    assert!(!own.exists());
    assert!(newer.exists());
}

// --- migration 012's data transform is ported faithfully, not just its SQL shape ---

/// Mirrors `tests/test_state_migrations.py::MigrationRegistryTests::test_v11_to_v12_snapshots_or_retires_every_existing_workflow_notice`.
#[test]
fn migration_012_snapshots_or_retires_every_pre_existing_workflow_notice() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let conn = build_fixture(&db_path, 11);
    conn.execute_batch(
        "INSERT INTO orchestrator_sessions (id, transport, external_session_id, created_at, last_seen_at) \
         VALUES ('os_test','stub','session',1,1);
         INSERT INTO workflow_runs (id, name, script_sha, status, created_at, result_json, orchestrator_session_id) \
         VALUES ('wf_kept','kept','sha','failed',1,'{\"attempt\":1}','os_test');
         INSERT INTO workflow_runs (id, name, script_sha, status, created_at, orchestrator_session_id) \
         VALUES ('wf_retired','retired','sha','running',1,'os_test');
         INSERT INTO workflow_deliveries (id, run_id, orchestrator_session_id, state, next_attempt_at) \
         VALUES ('wd_kept','wf_kept','os_test','pending',1);
         INSERT INTO workflow_deliveries (id, run_id, orchestrator_session_id, state, next_attempt_at) \
         VALUES ('wd_retired','wf_retired','os_test','pending',1);",
    )
    .unwrap();
    drop(conn);

    assert_eq!(migrations::migrate(&db_path).unwrap(), VERSION);

    let migrated = open_ro(&db_path);
    let (state, run_status, generation, result_json): (String, String, i64, Option<String>) = migrated
        .query_row(
            "SELECT state, run_status, attempt_generation, result_json FROM workflow_deliveries WHERE run_id='wf_kept'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(state, "pending");
    assert_eq!(run_status, "failed");
    assert_eq!(generation, 1);
    assert_eq!(result_json.as_deref(), Some(r#"{"attempt":1}"#));

    let (retired_state, retired_result, last_error): (String, Option<String>, String) = migrated
        .query_row(
            "SELECT state, result_json, last_error FROM workflow_deliveries WHERE run_id='wf_retired'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(retired_state, "cancelled");
    assert_eq!(retired_result, None);
    assert!(last_error.contains("v12"), "{last_error}");
}

/// Mirrors `tests/test_state_migrations.py::MigrationRegistryTests::test_files_are_numbered_and_cover_every_version_after_one`.
#[test]
fn migration_registry_is_contiguous() {
    let versions: Vec<_> = migrations::pending_files()
        .iter()
        .map(|(version, _)| *version)
        .collect();
    assert_eq!(versions, (2..=VERSION).collect::<Vec<_>>());
}

/// Migration 023 preserves every v22 row and existing statistics, leaves old
/// labels null, accepts UTF-8 labels, and reaches the same schema as fresh stores.
#[test]
fn migration_023_adds_nullable_display_names_without_rewriting_history() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let build = build_fixture(&path, 22);
    let before = agent_count(&build);
    let stats: i64 = build
        .query_row("SELECT COUNT(*) FROM run_stats", [], |row| row.get(0))
        .unwrap();
    drop(build);
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    // Explicit fixture initialization migrates through every later migration; the display-name
    // invariants below hold unchanged at the chain's current end.
    assert_eq!(user_version(&store.conn), VERSION);
    assert_eq!(agent_count(&store.conn), before);
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE display_name IS NULL",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        before
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT COUNT(*) FROM run_stats", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        stats
    );
    store
        .conn
        .execute(
            "UPDATE agents SET display_name=? WHERE id=(SELECT id FROM agents LIMIT 1)",
            ["工程師 🦀"],
        )
        .unwrap();
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT display_name FROM agents WHERE display_name IS NOT NULL",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "工程師 🦀"
    );
    assert_eq!(schema_objects(&store.conn), fresh_schema_objects());
}

/// Migration 022 adds the runtime storage layout registry on a v21 store
/// without touching existing rows, and the table's constraints hold after
/// the upgrade exactly as on a fresh schema.
#[test]
fn migration_022_registers_runtime_storage_layouts() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let build = build_fixture(&path, 21);
    let before = agent_count(&build);
    drop(build);
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(user_version(&store.conn), VERSION);
    assert_eq!(agent_count(&store.conn), before);
    assert!(
        store
            .pending_runtime_storage_layouts(10)
            .unwrap()
            .is_empty()
    );
    // The row the public API would write: a canonical v1 layout and its
    // digest, so the migrated store's registry is readable, not just present.
    let layout = serde_json::to_string(&serde_json::json!({
        "version": 1,
        "runtime_home": "/runtime/migrated",
        "index_sha256": "a".repeat(64),
        "roots": {"assets": {"scope": "d".repeat(64), "manifest_sha256": "e".repeat(64)}},
    }))
    .unwrap();
    let digest = agent_run_platform::fs::sha256(layout.as_bytes());
    store
        .conn
        .execute(
            "INSERT INTO runtime_storage_layouts(runtime_home,index_sha256,layout_json,\
             layout_sha256,state,operation_token,updated_at) \
             VALUES('/runtime/migrated',?1,?2,?3,'prepared',?4,1.0)",
            params!["a".repeat(64), layout, digest, "c".repeat(32)],
        )
        .unwrap();
    for invalid in [
        // A relative home violates the canonical-home check.
        ("relative/home", "a".repeat(64), "prepared"),
        // An unknown state spelling violates the state check.
        ("/runtime/other", "a".repeat(64), "retired"),
        // A short digest violates the digest-length check.
        ("/runtime/short", "a".repeat(63), "prepared"),
    ] {
        assert!(
            store
                .conn
                .execute(
                    "INSERT INTO runtime_storage_layouts(runtime_home,index_sha256,layout_json,\
                 layout_sha256,state,operation_token,updated_at) \
                 VALUES(?1,?2,'{\"version\":1}',?3,?4,1.0)",
                    params![invalid.0, invalid.1, "b".repeat(64), invalid.2],
                )
                .is_err()
        );
    }
    assert_eq!(store.pending_runtime_storage_layouts(10).unwrap().len(), 1);
    assert_eq!(
        schema_objects(&store.conn),
        fresh_schema_objects(),
        "migrated v21 store drifted from a fresh v22 schema"
    );
}

/// Mirrors `tests/test_state_migrations.py::MigrationRegistryTests::test_v9_to_v10_creates_bounded_route_snapshot_table`.
#[test]
fn migration_010_creates_a_bounded_route_snapshot_table() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 9));
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    let columns: Vec<String> = store
        .conn
        .prepare("PRAGMA table_info(capacity_route_snapshots)")
        .unwrap()
        .query_map([], |row| row.get(1))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        columns,
        [
            "runtime",
            "scope_id",
            "observed_at",
            "valid_until",
            "payload_json"
        ]
    );
    let error = store.conn.execute(
        "INSERT INTO capacity_route_snapshots(runtime,scope_id,observed_at,valid_until,payload_json) VALUES('codex','oversized',1,2,?)",
        ["x".repeat(65_537)],
    );
    assert!(error.is_err());
}

/// Mirrors `tests/test_state_migrations.py::MigrationRegistryTests::test_foreign_key_check_is_clean_after_each_migration`.
#[test]
fn each_migration_restores_pragmas_and_foreign_key_integrity() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 1));
    let conn = Connection::open(&db_path).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    conn.pragma_update(None, "legacy_alter_table", false)
        .unwrap();
    for (target, sql) in migrations::pending_files() {
        migrations::apply_one(&conn, &db_path, *target, sql).unwrap();
        let foreign_keys: i64 = conn
            .pragma_query_value(None, "foreign_keys", |row| row.get(0))
            .unwrap();
        let legacy_alter_table: i64 = conn
            .pragma_query_value(None, "legacy_alter_table", |row| row.get(0))
            .unwrap();
        assert_eq!(foreign_keys, 1, "migration v{target}");
        assert_eq!(legacy_alter_table, 0, "migration v{target}");
        assert!(
            conn.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .query_map([], |_| Ok(()))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .is_empty()
        );
    }
}

/// Mirrors `tests/test_state_migrations.py::MigrationRegistryTests::test_open_repairs_poisoned_v5_store_and_preserves_history`.
#[test]
fn opening_v5_preserves_workflow_history_after_foreign_key_repair() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 5));
    let conn = Connection::open(&db_path).unwrap();
    conn.execute(
        "INSERT INTO workflow_runs(id,name,script_sha,status,created_at) VALUES('wf_poisoned','flow','sha','running',1)",
        [],
    )
    .unwrap();
    conn.execute_batch("PRAGMA user_version=5").unwrap();
    drop(conn);
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT status FROM workflow_runs WHERE id='wf_poisoned'",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "running"
    );
    assert!(
        store
            .conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query_map([], |_| Ok(()))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .is_empty()
    );
}

/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_initialize_also_upgrades_an_existing_v1_home`.
#[test]
fn initialize_upgrades_an_existing_v1_store() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let conn = build_fixture(&db_path, 1);
    insert_v1_agents(&conn);
    drop(conn);
    let store = Store::initialize(home.path()).unwrap();
    assert_eq!(store.health().unwrap()["schema_version"], VERSION);
    assert_eq!(agent_count(&store.conn), V1_AGENTS.len() as i64);
}

/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_concurrent_openers_migrate_a_v1_store_exactly_once`.
#[test]
fn concurrent_openers_migrate_a_v1_store_once() {
    use std::sync::{Arc, Barrier};
    use std::thread;
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let conn = build_fixture(&db_path, 1);
    insert_v1_agents(&conn);
    drop(conn);
    let barrier = Arc::new(Barrier::new(8));
    let paths = (0..8).map(|_| db_path.clone()).collect::<Vec<_>>();
    let threads: Vec<_> = paths
        .into_iter()
        .map(|path| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                agent_run_store::fixture::initialize(path.parent().unwrap())
                    .unwrap()
                    .health()
                    .unwrap()["schema_version"]
                    .as_i64()
                    .unwrap()
            })
        })
        .collect();
    let versions: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(versions, vec![VERSION; 8]);
    assert_eq!(agent_count(&open_ro(&db_path)), V1_AGENTS.len() as i64);
}

/// Mirrors `tests/test_state_migrations.py::V1UpgradeTests::test_workflow_status_enums_are_enforced`.
#[test]
fn workflow_status_enums_are_enforced_after_upgrade() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 1));
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert!(store.conn.execute(
        "INSERT INTO workflow_runs(id,name,script_sha,status,created_at) VALUES('bad','flow','sha','bogus',1)",
        [],
    ).is_err());
    store.conn.execute(
        "INSERT INTO workflow_runs(id,name,script_sha,status,created_at) VALUES('good','flow','sha','running',1)",
        [],
    ).unwrap();
    assert!(store.conn.execute(
        "INSERT INTO workflow_steps(run_id,step_key,spec_json,status) VALUES('good','step','{}','bogus')",
        [],
    ).is_err());
}

/// Mirrors `tests/test_state_migrations.py::V2UpgradeTests::test_v2_home_opens_to_v3_with_plan_json_present`.
#[test]
fn v2_upgrade_adds_nullable_workflow_plan_json() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let conn = build_fixture(&db_path, 2);
    conn.execute(
        "INSERT INTO workflow_runs(id,name,script_sha,status,created_at) VALUES('wr_1','flow','sha','failed',1)",
        [],
    ).unwrap();
    drop(conn);
    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    let columns: Vec<String> = store
        .conn
        .prepare("PRAGMA table_info(workflow_runs)")
        .unwrap()
        .query_map([], |row| row.get(1))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(columns.iter().any(|column| column == "plan_json"));
    assert!(
        store
            .conn
            .query_row(
                "SELECT plan_json FROM workflow_runs WHERE id='wr_1'",
                [],
                |row| row.get::<_, Option<String>>(0)
            )
            .unwrap()
            .is_none()
    );
}

/// Mirrors `tests/test_state_migrations.py::MigrationRefusalTests::test_incomplete_store_claiming_a_version_is_refused_unmigrated`.
#[test]
fn incomplete_versioned_store_is_refused_without_mutation() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch("CREATE TABLE agents (id TEXT PRIMARY KEY); PRAGMA user_version=1")
        .unwrap();
    drop(conn);
    assert!(agent_run_store::fixture::initialize(home.path()).is_err());
    assert_eq!(user_version(&open_ro(&db_path)), 1);
}

/// Guards the two-tier busy-timeout parity with Python, which has no single
/// mirrored test: `src/agent_run/state/migrations.py:132` gives the migration
/// connection `PRAGMA busy_timeout=30000`, while ordinary connections get
/// `PRAGMA busy_timeout=5000` at `src/agent_run/state/db.py:843`.
///
/// A store held exclusively for longer than the ordinary ceiling but well
/// inside the migration one must still migrate: the upgrade waits the holder
/// out rather than failing with "database is locked". The second assertion
/// pins the sibling value, so raising the ordinary timeout to make the first
/// one pass is itself a failure.
#[test]
fn migration_waits_past_the_ordinary_busy_timeout_for_a_locked_store() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 1));

    let holder_path = db_path.clone();
    let (locked, held) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let conn = Connection::open(&holder_path).unwrap();
        conn.busy_timeout(std::time::Duration::from_secs(30))
            .unwrap();
        conn.execute_batch("BEGIN EXCLUSIVE").unwrap();
        locked.send(()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(6_500));
        conn.execute_batch("ROLLBACK").unwrap();
    });
    held.recv().unwrap();

    assert_eq!(migrations::migrate(&db_path).unwrap(), VERSION);
    holder.join().unwrap();

    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(
        store
            .conn
            .pragma_query_value(None, "busy_timeout", |r| r.get::<_, i64>(0))
            .unwrap(),
        5_000
    );
}

/// Mirrors `tests/test_state_migrations.py::MigrationDiagnosticsTests::test_read_only_snapshot_reports_the_pending_migration`.
/// Mirrors `tests/test_state_migrations.py::MigrationDiagnosticsTests::test_doctor_surfaces_a_pending_migration`.
#[test]
fn read_only_snapshot_refuses_a_pending_migration_without_mutation() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    drop(build_fixture(&db_path, 1));
    let error = agent_run_store::diagnostics::diagnostic_snapshot(&db_path, 1.0, 256).unwrap_err();
    assert!(error.to_string().contains("state migration required"));
    assert_eq!(user_version(&open_ro(&db_path)), 1);
}

// --- (e) schema v17 provider orchestration: additive columns, one owned
// attempt across the orchestrated lifecycle, and legacy rows stay readable ---

/// Seeds a v16 store with one agent, a legacy open attempt without a selected
/// account, and a historical message whose attempt binding is NULL.
fn seed_v16_legacy(conn: &Connection) {
    conn.execute(
        "INSERT INTO agents (id, runtime, model, profile, task, task_summary, workdir, \
         request_json, status, created_at, timeout_seconds, config_revision) \
         VALUES ('ag-20260825-010203-0123456789','codex','gpt-5.1','profile','task','summary','/tmp', \
         '{\"runtime\":\"codex\",\"model\":\"gpt-5.1\",\"profile\":\"profile\",\"task\":\"task\",\
         \"workdir\":\"/tmp\"}','running',1.0,10.0,'cfg')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO attempts (id, agent_id, number, state, adapter_state_json, created_at) \
         VALUES ('att_legacy', 'ag-20260825-010203-0123456789', 1, 'running', '{}', 1.0)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO messages (agent_id, attempt_id, at, role, content) \
         VALUES ('ag-20260825-010203-0123456789', NULL, 1.0, 'user', 'historical message')",
        [],
    )
    .unwrap();
}

/// Verifies v16 -> v17 keeps historical rows readable, leaves new columns
/// NULL, still accepts current `running` attempt inserts that claim no
/// ownership, and enforces one owned attempt per agent across the whole
/// orchestrated lifecycle regardless of attempt state.
#[test]
fn provider_orchestration_migration_preserves_history_and_bounds_owned_attempts() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("state.db");
    let build = build_fixture(&db_path, 16);
    seed_v16_legacy(&build);
    drop(build);

    let store = agent_run_store::fixture::initialize(home.path()).unwrap();
    assert_eq!(store.health().unwrap()["schema_version"], VERSION);
    let conn = open_ro(&db_path);

    // Historical message with NULL attempt remains readable through the store.
    let transcript = store
        .transcript(&"ag-20260825-010203-0123456789".parse().unwrap(), 0, 10)
        .unwrap();
    let messages = transcript["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["content"], "historical message");

    // New columns arrive NULL on legacy rows; ownership stays unclaimed.
    let (selected, phase, intent, owned): (Option<String>, Option<String>, Option<String>, i64) =
        conn.query_row(
            "SELECT a.selected_account_id, a.phase, g.selection_intent, a.ownership_active \
             FROM attempts a JOIN agents g ON g.id=a.agent_id WHERE a.id='att_legacy'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(selected, None);
    assert_eq!(phase, None);
    assert_eq!(intent, None);
    assert_eq!(owned, 0);
    let legacy_capacity: (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT account_id,quota_key FROM capacity_samples LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(legacy_capacity, (None, None));

    // Registry and quota revision tables start empty and admit typed facts.
    let account: agent_run_domain::AccountId = "acct-codex-native".parse().unwrap();
    let key = agent_run_domain::PhysicalQuotaKey::new(&account, "gpt-5.1").unwrap();
    let second_key = agent_run_domain::PhysicalQuotaKey::new(&account, "shared-tokens").unwrap();
    assert_eq!(store.quota_capacity_revision().unwrap(), 0);
    assert_eq!(
        store
            .active_attempt_counts(std::slice::from_ref(&account))
            .unwrap()["acct-codex-native"],
        0
    );

    let mut writable = Connection::open(&db_path).unwrap();
    writable.pragma_update(None, "foreign_keys", true).unwrap();
    writable
        .execute(
            "INSERT INTO provider_accounts VALUES ('acct-codex-native','openai',\
             'keychain:codex','enabled',1.0,1.0)",
            [],
        )
        .unwrap();
    assert!(writable.execute(
        "INSERT INTO provider_accounts VALUES ('acct-alias','openai','keychain:codex','enabled',1.0,1.0)",
        [],
    ).is_err());
    writable.execute(
        "INSERT INTO capacity_samples(runtime,lane,window,source,payload_json,account_id,quota_key) \
         VALUES ('codex','tokens','5h','collector','null',?1,?2)",
        params![account.as_str(), key.as_str()],
    ).unwrap();
    for (candidate_account, candidate_key) in [
        (Some(account.as_str()), None),
        (None, Some(key.as_str())),
        (Some(account.as_str()), Some("acct-other::tokens")),
        (Some("acct-missing"), Some("acct-missing::tokens")),
    ] {
        assert!(writable.execute(
            "INSERT INTO capacity_samples(runtime,lane,window,source,payload_json,account_id,quota_key) \
             VALUES ('codex','tokens','5h','collector','null',?1,?2)",
            params![candidate_account, candidate_key],
        ).is_err());
    }
    writable.execute(
        "INSERT INTO quota_exhaustion(account_id,quota_key,source,window_id,observed_at,reset_at,collector_revision) \
         VALUES (?1,?2,'collector','5h',1.0,2.0,'revision-a')",
        params![account.as_str(), key.as_str()],
    ).unwrap();
    assert!(writable.execute(
        "INSERT INTO quota_exhaustion(account_id,quota_key,source,window_id,observed_at,collector_revision) \
         VALUES (?1,?2,'collector','5h',3.0,'revision-b')",
        params![account.as_str(), key.as_str()],
    ).is_err());
    for (candidate_account, candidate_key) in [
        (account.as_str(), "acct-other::tokens"),
        ("acct-missing", "acct-missing::tokens"),
    ] {
        assert!(writable
            .execute(
                "INSERT INTO quota_exhaustion(account_id,quota_key,source,window_id,observed_at) \
             VALUES (?1,?2,'collector','5h',1.0)",
                params![candidate_account, candidate_key],
            )
            .is_err());
    }
    writable
        .execute(
            "DELETE FROM capacity_samples WHERE account_id=?1",
            [account.as_str()],
        )
        .unwrap();
    let latched: i64 = writable
        .query_row(
            "SELECT COUNT(*) FROM quota_exhaustion WHERE account_id=?1",
            [account.as_str()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(latched, 1);
    for (pool, expected) in [(&key, 1), (&second_key, 2)] {
        let tx = writable.transaction().unwrap();
        tx.execute(
            "INSERT INTO capacity_samples(runtime,lane,window,source,observed_at,payload_json) \
             VALUES ('codex',?1,'5h','fixture',1.0,'null')",
            [pool.as_str()],
        )
        .unwrap();
        assert_eq!(
            Store::advance_quota_capacity_revision(&tx).unwrap(),
            expected
        );
        assert_eq!(Store::quota_capacity_revision_in(&tx).unwrap(), expected);
        tx.commit().unwrap();
        assert_eq!(store.quota_capacity_revision().unwrap(), expected);
    }
    // The second physical pool changed; the first pool's candidate revision
    // is stale despite its own key remaining untouched.
    assert_ne!(store.quota_capacity_revision().unwrap(), 1);

    // Legacy-style inserts (no ownership claim) still work beside the index,
    // even while another attempt holds ownership.
    writable
        .execute(
            "INSERT INTO attempts (id, agent_id, number, state, adapter_state_json, created_at) \
             VALUES ('att_legacy2', 'ag-20260825-010203-0123456789', 2, 'running', '{}', 2.0)",
            [],
        )
        .unwrap();
    // One owned attempt across distinct lifecycle states: a claim in the
    // prepared state already fences every later owned attempt.
    let tx = writable
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    tx
        .execute(
            "INSERT INTO attempts (id, agent_id, number, state, adapter_state_json, created_at, \
             selected_account_id, ownership_active) VALUES ('att_orch','ag-20260825-010203-0123456789',3,'prepared',\
             '{}',3.0,'acct-codex-native',1)",
            [],
        )
        .unwrap();
    for quota_key in [&key, &second_key] {
        tx.execute(
            "INSERT INTO attempt_quota_keys VALUES ('att_orch', ?1)",
            [quota_key.as_str()],
        )
        .unwrap();
    }
    assert_eq!(
        Store::active_attempt_counts_in(&tx, std::slice::from_ref(&account)).unwrap()
            [account.as_str()],
        1
    );
    assert_eq!(
        Store::active_reservation_counts_in(&tx, &[key.clone(), second_key.clone()]).unwrap()
            [second_key.as_str()],
        1
    );
    tx.commit().unwrap();
    assert!(
        writable
            .execute(
                "UPDATE attempts SET selected_account_id='acct-other' WHERE id='att_orch'",
                [],
            )
            .is_err()
    );
    assert!(
        writable
            .execute(
                "UPDATE attempts SET selected_account_id=NULL WHERE id='att_orch'",
                [],
            )
            .is_err()
    );
    assert_eq!(
        writable
            .execute(
                "UPDATE attempts SET selected_account_id='acct-codex-native' WHERE id='att_orch'",
                [],
            )
            .unwrap(),
        1
    );
    assert!(writable.execute(
        "UPDATE attempt_quota_keys SET quota_key='acct-other::gpt-5.1' WHERE attempt_id='att_orch' AND quota_key=?1",
        [key.as_str()],
    ).is_err());
    assert!(writable.execute(
        "UPDATE attempt_quota_keys SET attempt_id='att_legacy2' WHERE attempt_id='att_orch' AND quota_key=?1",
        [key.as_str()],
    ).is_err());
    assert_eq!(writable.execute(
        "UPDATE attempt_quota_keys SET quota_key=quota_key WHERE attempt_id='att_orch' AND quota_key=?1",
        [key.as_str()],
    ).unwrap(), 1);
    assert_eq!(
        writable
            .execute(
                "UPDATE attempts SET selected_account_id='acct-other' WHERE id='att_legacy2'",
                [],
            )
            .unwrap(),
        1
    );
    assert!(writable
        .execute(
            "UPDATE attempts SET selected_account_id='acct-codex-native' WHERE id='att_legacy2'",
            [],
        )
        .is_err());
    let other: agent_run_domain::AccountId = "acct-other".parse().unwrap();
    let foreign_key = agent_run_domain::PhysicalQuotaKey::new(&other, "gpt-5.1").unwrap();
    assert!(
        writable
            .execute(
                "INSERT INTO attempt_quota_keys VALUES ('att_orch', ?1)",
                [foreign_key.as_str()],
            )
            .is_err()
    );
    assert_eq!(
        store
            .active_reservation_counts(&[key.clone(), second_key.clone()])
            .unwrap()[key.as_str()],
        1
    );
    assert_eq!(
        store
            .active_reservation_counts(std::slice::from_ref(&second_key))
            .unwrap()[second_key.as_str()],
        1
    );
    for (id, number, state) in [
        ("att_orch_run", 4, "running"),
        ("att_orch_switch", 5, "account_switch"),
        ("att_orch_cleanup", 6, "cleanup_pending"),
    ] {
        let conflict = writable
            .execute(
                "INSERT INTO attempts (id, agent_id, number, state, adapter_state_json, \
                 created_at, selected_account_id, ownership_active) \
                 VALUES (?1,'ag-20260825-010203-0123456789',?2,?3,'{}',4.0,'acct-codex-native',1)",
                params![id, number, state],
            )
            .unwrap_err();
        // Fresh attempt numbers mean this uniqueness failure can only come
        // from the ownership partial index, not the (agent_id, number) key.
        assert!(
            conflict
                .to_string()
                .contains("UNIQUE constraint failed: attempts.agent_id"),
            "{state}: {conflict}"
        );
    }

    // The index only enforces uniqueness: SQL permits release with NULL proof.
    // The future session consumer must verify cleanup before this update.
    let proof: Option<String> = writable
        .query_row(
            "SELECT cleanup_proof_json FROM attempts WHERE id='att_orch'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(proof, None);
    writable
        .execute(
            "UPDATE attempts SET ownership_active=0, state='finished', finished_at=4.0 \
             WHERE id='att_orch'",
            [],
        )
        .unwrap();
    assert_eq!(
        store
            .active_attempt_counts(std::slice::from_ref(&account))
            .unwrap()["acct-codex-native"],
        0
    );
    assert_eq!(
        store
            .active_reservation_counts(&[key.clone(), second_key.clone()])
            .unwrap()[key.as_str()],
        0
    );
    writable
        .execute(
            "INSERT INTO attempts (id, agent_id, number, state, adapter_state_json, created_at, \
             selected_account_id, ownership_active) VALUES ('att_orch2','ag-20260825-010203-0123456789',7,\
             'prepared','{}',5.0,'acct-codex-native',1)",
            [],
        )
        .unwrap();
    assert_eq!(
        store
            .active_attempt_counts(std::slice::from_ref(&account))
            .unwrap()["acct-codex-native"],
        1
    );
    writable
        .execute(
            "INSERT INTO attempt_quota_keys VALUES ('att_orch2', ?1)",
            [key.as_str()],
        )
        .unwrap();
    assert_eq!(
        store.active_reservation_counts(&[key, second_key]).unwrap()["acct-codex-native::shared-tokens"],
        0
    );
}

/// A pre-existing cooldown remains effective when its independent audit table is added.
#[test]
fn v44_cooldown_migration_preserves_binding_and_starts_with_empty_audit() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 44);
    conn.execute(
        "INSERT INTO provider_accounts(account_id,auth_family,secret_ref,status,created_at,updated_at)
         VALUES ('acct-test','anthropic','env:TEST_TOKEN','enabled',1,1)",
        [],
    ).unwrap();
    conn.execute(
        "INSERT INTO binding_cooldowns VALUES ('Claude','acct-test','quota_exhausted',1,3601,'synthetic')",
        [],
    ).unwrap();
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = open_ro(&path);
    assert_eq!(
        agent_run_store::provider_admission::binding_cooldown(
            &conn,
            &"Claude".parse().unwrap(),
            &"acct-test".parse().unwrap(),
            2.0,
        )
        .unwrap(),
        Some((
            agent_run_domain::catalog::BindingCooldownReason::QuotaExhausted,
            3599
        )),
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM binding_cooldown_releases", [], |r| {
            r.get::<_, u32>(0)
        })
        .unwrap(),
        0
    );
}

/// Schema 48 preserves every v47 registry field and permits a maintenance fence.
#[test]
fn migration_048_preserves_runtime_layout_and_allows_maintenance() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 47);
    let digest = "a".repeat(64);
    conn.execute(
        "INSERT INTO runtime_storage_layouts VALUES('/runtime/fixture',?1,'{}',?1,'prepared',
         'rt_0123456789abcdef','agt_fixture',17.0)",
        [&digest],
    )
    .unwrap();
    assert!(
        conn.execute("UPDATE runtime_storage_layouts SET state='maintaining'", [])
            .is_err()
    );
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(path).unwrap();
    let fields = conn
        .query_row(
            "SELECT runtime_home,index_sha256,layout_json,layout_sha256,state,
         operation_token,owner_agent_id,updated_at FROM runtime_storage_layouts",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, f64>(7)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        fields,
        (
            "/runtime/fixture".into(),
            digest.clone(),
            "{}".into(),
            digest,
            "prepared".into(),
            "rt_0123456789abcdef".into(),
            "agt_fixture".into(),
            17.0
        )
    );
    assert_eq!(
        conn.execute("UPDATE runtime_storage_layouts SET state='maintaining'", [])
            .unwrap(),
        1
    );
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
}

/// Schema 49 (0.39.6) upgrades a 0.39.5 (schema 48) store additively:
/// historical messages keep their content with a NULL `subagent_id`, the
/// subagent and context tables start empty, historical executions read as
/// "tracking unavailable", and the closure trigger orphans a still-running
/// row when its attempt finishes.
#[test]
fn migration_049_adds_subagent_tracking_to_a_v48_store() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 48);
    // The v48 fixture's running execution `…03` owns open attempt `att_03`.
    conn.execute(
        "INSERT INTO messages (agent_id, attempt_id, at, role, content) \
         VALUES ('ag-20260101-000003-0000000003', 'att_03', 1.0, 'user', 'historical message')",
        [],
    )
    .unwrap();
    assert!(conn.prepare("SELECT subagent_id FROM messages").is_err());
    let before: i64 = conn
        .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    drop(conn);
    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    let (count, subagent, content): (i64, Option<String>, String) = conn
        .query_row(
            "SELECT COUNT(*),MAX(subagent_id),MAX(content) FROM messages \
             WHERE agent_id='ag-20260101-000003-0000000003' AND content='historical message'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        (count, subagent, content.as_str()),
        (1, None, "historical message")
    );
    let total: i64 = conn
        .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total, before);
    for table in ["subagents", "context_samples"] {
        let rows: i64 = conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 0, "{table}");
    }
    let triggers: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='trigger' AND name IN \
             ('subagents_close_on_attempt','subagents_close_on_terminal')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(triggers, 2);
    drop(conn);

    let store = agent_run_store::fixture::open(home.path()).unwrap();
    let id: agent_run_domain::domain::AgentId = "ag-20260101-000003-0000000003".parse().unwrap();
    let summary = store.subagent_summary(&id).unwrap();
    assert_eq!(
        summary.tracking,
        agent_run_domain::subagents::TRACKING_UNAVAILABLE
    );
    assert_eq!(summary.total, 0);
    assert_eq!(store.root_context(&id).unwrap(), None);
    assert_eq!(store.root_usage(&id).unwrap(), None);
    drop(store);

    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "INSERT INTO subagents(id,agent_id,attempt_id,harness,native_ref,depth,kind,status,\
         started_at,last_activity_at,updated_at) VALUES('sa-0a','ag-20260101-000003-0000000003',\
         'att_03','claude','toolu_x',1,'spawn','running',2.0,2.0,2.0)",
        [],
    )
    .unwrap();
    conn.execute("UPDATE attempts SET finished_at=5.0 WHERE id='att_03'", [])
        .unwrap();
    let closed: (String, Option<String>, i64) = conn
        .query_row(
            "SELECT status,status_reason,terminal FROM subagents WHERE id='sa-0a'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    // The fixture execution carries a cancel command, so the reason is `cancelled`.
    assert_eq!(closed, ("orphaned".into(), Some("cancelled".into()), 1));
}

/// Upgrading schema 49 preserves root and child samples and their ID allocation.
#[test]
fn migration_050_preserves_context_samples_and_accepts_opencode() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("state.db");
    let conn = build_fixture(&path, 49);
    conn.execute_batch(
        "INSERT INTO subagents(id,agent_id,attempt_id,harness,native_ref,depth,kind,status,
           started_at,last_activity_at,updated_at)
         VALUES('sa-0a','ag-20260101-000003-0000000003','att_03','claude','toolu_x',
           1,'spawn','running',2,2,2);
         INSERT INTO context_samples(seq,agent_id,attempt_id,subagent_id,at,kind,used_tokens,
           window_tokens,compact_limit_tokens,pre_compaction_tokens,trigger,source) VALUES
           (1,'ag-20260101-000003-0000000003','att_03',NULL,3,'compaction',NULL,1000,900,930,'auto','claude_compact_boundary'),
           (2,'ag-20260101-000003-0000000003','att_03','sa-0a',4,'turn',50,1000,NULL,NULL,NULL,'claude_message_usage'),
           (12,'ag-20260101-000003-0000000003','att_03',NULL,5,'turn',55,1000,NULL,NULL,NULL,'claude_message_usage');
         DELETE FROM context_samples WHERE seq=12;",
    ).unwrap();
    let samples = |conn: &Connection| {
        conn.query_row(
            "SELECT json_group_array(json_array(seq,agent_id,attempt_id,subagent_id,at,kind,used_tokens,
               window_tokens,compact_limit_tokens,pre_compaction_tokens,trigger,source))
             FROM (SELECT * FROM context_samples ORDER BY seq)",
            [],
            |row| row.get::<_, String>(0),
        ).unwrap()
    };
    let before = samples(&conn);
    let insert = "INSERT INTO context_samples(agent_id,attempt_id,at,kind,used_tokens,source)
                  VALUES('ag-20260101-000003-0000000003','att_03',6,'turn',100,'opencode_message_usage')";
    assert!(conn.execute(insert, []).is_err());
    drop(conn);

    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(samples(&conn), before);
    conn.execute(insert, []).unwrap();
    assert_eq!(conn.last_insert_rowid(), 13);
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
}

#[test]
fn migration_051_adds_model_choices_to_a_v50_store() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.sqlite");
    let old = build_fixture(&path, 50);
    old.execute_batch(
        "INSERT INTO orchestrator_sessions(id,transport,external_session_id,created_at,last_seen_at)
         VALUES ('os_test','stub','session',1,1);
         INSERT INTO agents(id,runtime,model,profile,task,task_summary,workdir,request_json,
            status,created_at,config_revision)
         VALUES ('old-run','fixture','m','code','t','t','/','{}','succeeded',1,'r');
         INSERT INTO agent_verdicts(execution_id,verdict,reason,at)
         VALUES ('old-run','accept',NULL,2)",
    )
    .unwrap();
    drop(old);

    assert_eq!(migrations::migrate(&path).unwrap(), VERSION);
    let conn = Connection::open(&path).unwrap();
    let rating: (String, Option<String>) = conn
        .query_row(
            "SELECT verdict,model_fit FROM agent_verdicts WHERE execution_id='old-run'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(rating, ("accept".to_owned(), None));
    let choices: i64 = conn
        .query_row("SELECT count(*) FROM model_choices", [], |row| row.get(0))
        .unwrap();
    assert_eq!(choices, 0);
    assert_eq!(schema_objects(&conn), fresh_schema_objects());
}
