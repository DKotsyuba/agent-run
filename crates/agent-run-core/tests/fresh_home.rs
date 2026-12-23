//! Fresh-home build and shared install: durability ordering and cost.
//! Gated on the crate's deterministic test-seams feature.
#![cfg(feature = "test-fixtures")]

use agent_run_config::{
    config::{Capacity, Catalog, Config, Core, Delivery, Runtime},
    profiles::Profile,
};
use agent_run_core::{
    adapters::materialize,
    runtime_storage::{self, LayoutBackend, StorageFault},
    state::{self, runtime_storage::LayoutState},
};
use agent_run_domain::{
    Error, Result,
    domain::{AgentId, StartRequest},
};
use agent_run_platform::{
    fs::{self, Dir, Flush, probe},
    snapshot_tree::{RUNTIME_SNAPSHOT_INDEX, SNAPSHOT_MANIFEST},
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs as stdfs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Instant,
};
use tempfile::TempDir;

/// One app home with a skill catalog and the inputs of a legacy Claude start.
struct Fixture {
    app: PathBuf,
    config: Config,
    runtime: Runtime,
    request: StartRequest,
    profile: Profile,
}

impl Fixture {
    /// Writes `skills` skills of the measured production shape (about 2.8
    /// files and 6 KiB each, one nested directory) below `root`.
    fn new(root: &Path, skills: usize) -> Self {
        let app = root.join("app");
        stdfs::create_dir_all(&app).expect("app home");
        let app = app.canonicalize().expect("canonical app home");
        let names: Vec<String> = (0..skills).map(|n| format!("skill-{n:03}")).collect();
        for (n, name) in names.iter().enumerate() {
            let skill = app.join("skills/claude").join(name);
            stdfs::create_dir_all(skill.join("references")).expect("skill source");
            let body = format!("# {name}\n{}", "text ".repeat(440));
            stdfs::write(skill.join("SKILL.md"), &body).expect("skill");
            stdfs::write(skill.join("references/a.md"), &body).expect("reference");
            if n % 5 != 0 {
                stdfs::write(skill.join("references/b.md"), &body).expect("reference");
            }
        }
        Self {
            config: Config {
                schema_version: 1,
                core: Core::default(),
                capacity: Capacity::default(),
                delivery: Delivery::default(),
                profiles: Catalog::default(),
                skills: Catalog::default(),
                mcp: BTreeMap::new(),
                environments: BTreeMap::new(),
                runtimes: BTreeMap::new(),
            },
            runtime: serde_json::from_value(json!({
                "enabled": true, "adapter": "claude", "binary": "/bin/true",
                "home": app.join("runtime"), "models": ["fixture"],
            }))
            .expect("runtime"),
            request: serde_json::from_value(json!({
                "runtime": "claude", "model": "fixture", "profile": "review",
                "task": "fixture", "workdir": app,
            }))
            .expect("request"),
            profile: Profile {
                name: "review".into(),
                body: "Fixture role.".into(),
                write: false,
                network: false,
                revision: "fixture".into(),
                canonical: false,
                allow_external_read_roots: true,
                read_roots: vec![],
                skills: names,
                mcp: vec![],
                mcp_tools: Default::default(),
                required_constraints: BTreeSet::new(),
                subagents: false,
            },
            app,
        }
    }

    /// The home path of run `name`.
    fn home(&self, name: &str) -> PathBuf {
        self.app.join("runtime/runs").join(name)
    }

    /// Materializes run `name` and returns the digest it would be sealed under.
    fn materialize(&self, name: &str) -> Result<String> {
        materialize::materialize(
            &self.config,
            &self.runtime,
            &self.request,
            &self.profile,
            &self.home(name),
            &self.app,
        )
        .map(|(_, digest)| digest)
    }

    /// Builds one fresh home and returns it with its index digest.
    fn build(&self, name: &str) -> (PathBuf, String) {
        let digest = self.materialize(name).expect("materialize");
        (self.home(name), digest)
    }

    /// Plans the shared layout of one built home.
    fn plan(
        &self,
        store: &state::Store<'_>,
        home: &Path,
        digest: &str,
    ) -> state::runtime_storage::RuntimeStorageLayout {
        runtime_storage::plan(store, &self.app, home, digest, &fs::sha256(b"fresh-home"))
            .expect("plan")
            .expect("managed roots")
    }

    /// Whether this host defers flushes to one barrier; Linux must.
    fn batched(&self) -> bool {
        let batched = Dir::open(&self.app).expect("app").batch_flush() == Flush::Skipped;
        assert_eq!(batched, cfg!(target_os = "linux"));
        batched
    }
}

/// Asserts that `barriers` ran and nothing at or below `home` that this thread
/// changed is still waiting for a flush.
fn assert_durable(home: &Path, barriers: usize) {
    assert_eq!(probe::unflushed(home), Vec::<PathBuf>::new());
    assert_eq!(probe::barriers(), barriers);
}

/// Removes or empties part of one home, as a power loss could.
type Loss<'a> = &'a dyn Fn(&Path);

/// The managed root of skill `n`.
fn skill_root(n: usize) -> String {
    format!("plugins/skill-{n:03}/skills/skill-{n:03}")
}

/// The one backup directory of a home mid-install, if any.
fn backup(home: &Path) -> Option<PathBuf> {
    stdfs::read_dir(home)
        .expect("home")
        .flatten()
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(".agent-run-storage-"))
        })
}

/// Registry view that proves the home was durable at the instant of commit.
struct CommitWitness<'a, 'c> {
    store: &'a mut state::Store<'c>,
    /// Barriers expected before the one commit.
    barriers: usize,
    commits: usize,
}

impl LayoutBackend for CommitWitness<'_, '_> {
    fn reader(&self) -> &state::Store<'_> {
        self.store
    }

    fn storage_protection(&mut self) -> Result<state::retention::StorageProtection> {
        self.store.storage_protection_snapshot()
    }

    async fn prepare(
        &mut self,
        layout_json: &str,
        owner: Option<&AgentId>,
    ) -> Result<state::runtime_storage::RuntimeStorageLayoutRecord> {
        self.store
            .prepare_runtime_storage_layout(layout_json, owner)
    }

    async fn commit(&mut self, home: &str, token: &str, digest: &str) -> Result<()> {
        assert_durable(Path::new(home), self.barriers);
        self.commits += 1;
        self.store
            .commit_runtime_storage_layout(home, token, digest)
            .map(drop)
    }

    async fn remove(&mut self, home: &str) -> Result<bool> {
        self.store.remove_runtime_storage_layout(home)
    }
}

/// The digest a home is sealed under exists only after one barrier covered
/// every unflushed write, including the final index.
#[test]
fn seal_digest_is_returned_only_after_the_home_is_durable() {
    let root = TempDir::new().expect("root");
    let fixture = Fixture::new(root.path(), 3);
    probe::reset();
    let (home, digest) = fixture.build("home");
    assert_durable(&home, usize::from(fixture.batched()));
    materialize::verify(&home, &digest).expect("sealed home");
}

/// Without the barrier there is no digest to seal, and whatever part of the
/// home a power loss leaves is refused under the digest it would have had.
#[test]
fn interrupted_home_has_no_digest_and_never_verifies() {
    let root = TempDir::new().expect("root");
    let fixture = Fixture::new(root.path(), 3);
    let (_, digest) = fixture.build("reference");
    if fixture.batched() {
        probe::reset();
        probe::fail_next_barrier();
        fixture
            .materialize("unsealed")
            .expect_err("a failed barrier yields no digest");
        assert!(!probe::unflushed(&fixture.home("unsealed")).is_empty());
        assert_eq!(probe::barriers(), 0);
    }
    let skill = skill_root(1);
    let losses: [(&str, Loss); 6] = [
        ("empty file under its real name", &|home| {
            stdfs::write(home.join(&skill).join("SKILL.md"), "").unwrap()
        }),
        ("missing file", &|home| {
            stdfs::remove_file(home.join(&skill).join("references/a.md")).unwrap()
        }),
        ("missing manifest", &|home| {
            stdfs::remove_file(home.join(&skill).join(SNAPSHOT_MANIFEST)).unwrap()
        }),
        ("missing tree", &|home| {
            stdfs::remove_dir_all(home.join("plugins/skill-001")).unwrap()
        }),
        ("empty flat file", &|home| {
            stdfs::write(home.join("settings.json"), "").unwrap()
        }),
        ("missing index", &|home| {
            stdfs::remove_file(home.join(RUNTIME_SNAPSHOT_INDEX)).unwrap()
        }),
    ];
    for (n, (loss, apply)) in losses.iter().enumerate() {
        let (home, same) = fixture.build(&format!("lost-{n}"));
        assert_eq!(same, digest, "equal inputs seal under one digest");
        apply(&home);
        assert!(materialize::verify(&home, &digest).is_err(), "{loss}");
    }
}

/// The registry commit runs only after a barrier covered every move and link.
#[tokio::test]
async fn layout_commits_only_after_moves_and_links_are_durable() {
    let root = TempDir::new().expect("root");
    let fixture = Fixture::new(root.path(), 3);
    let mut store = agent_run_store::fixture::initialize(&fixture.app).expect("store");
    let (home, digest) = fixture.build("home");
    let layout = fixture.plan(&store, &home, &digest);
    probe::reset();
    let mut witness = CommitWitness {
        store: &mut store,
        barriers: usize::from(fixture.batched()),
        commits: 0,
    };
    runtime_storage::install_on(&mut witness, &fixture.app, &layout, None)
        .await
        .expect("install");
    assert_eq!(witness.commits, 1);
    assert_eq!(backup(&home), None);
    runtime_storage::verify(&store, &fixture.app, &home, &digest).expect("shared home");
}

/// A power loss before the barrier may undo any suffix of the unflushed moves
/// and links. The row is still prepared, the home is refused until recovery,
/// and recovery completes it from every such state.
#[test]
fn moves_undone_before_the_barrier_roll_forward() {
    const SKILLS: usize = 3;
    // Roots `0..linked` kept their link, root `linked` kept only its move when
    // `moved`, and every later root is back in place.
    for (linked, moved) in [
        (0, false),
        (0, true),
        (1, false),
        (1, true),
        (2, true),
        (3, false),
    ] {
        let root = TempDir::new().expect("root");
        let fixture = Fixture::new(root.path(), SKILLS);
        let mut store = agent_run_store::fixture::initialize(&fixture.app).expect("store");
        let (home, digest) = fixture.build("home");
        let layout = fixture.plan(&store, &home, &digest);
        if fixture.batched() {
            probe::reset();
            probe::fail_next_barrier();
            runtime_storage::install(&mut store, &fixture.app, &layout, None)
                .expect_err("interrupted at the barrier");
        } else {
            let fault = |point| match point {
                StorageFault::AfterLink => Err(Error::Runtime("simulated crash".into())),
                _ => Ok(()),
            };
            runtime_storage::install_with_fault(
                &mut store,
                &fixture.app,
                &layout,
                None,
                Some(&fault),
            )
            .expect_err("interrupted before the commit");
        }
        let staged = backup(&home).expect("backup");
        for n in linked..SKILLS {
            let name = skill_root(n);
            stdfs::remove_file(home.join(&name)).expect("undo link");
            if !(moved && n == linked) {
                stdfs::rename(staged.join(&name), home.join(&name)).expect("undo move");
            }
        }
        let row = |store: &state::Store<'_>| {
            store
                .runtime_storage_layout(&layout.runtime_home)
                .expect("row")
                .expect("row present")
                .state
        };
        assert_eq!(row(&store), LayoutState::Prepared);
        runtime_storage::verify(&store, &fixture.app, &home, &digest)
            .expect_err("a prepared home is refused");
        probe::reset();
        runtime_storage::recover(&mut store, &fixture.app, &home).expect("roll forward");
        assert_durable(&home, usize::from(fixture.batched()));
        assert_eq!(row(&store), LayoutState::Committed);
        runtime_storage::verify(&store, &fixture.app, &home, &digest).expect("recovered home");
        assert_eq!(backup(&home), None, "linked {linked}, moved {moved}");
    }
}

/// Removals below a backup that has to stay are covered by a barrier, whether
/// cleanup succeeded around a foreign entry or stopped at an unproven root.
#[test]
fn retained_backup_leaves_no_unflushed_removal() {
    for unproven in [false, true] {
        let root = TempDir::new().expect("root");
        let fixture = Fixture::new(root.path(), 3);
        let mut store = agent_run_store::fixture::initialize(&fixture.app).expect("store");
        let (home, digest) = fixture.build("home");
        let layout = fixture.plan(&store, &home, &digest);
        let disturb = |point| {
            if point == StorageFault::AfterCommit {
                let staged = backup(&home).expect("backup");
                let changed = if unproven {
                    staged.join(skill_root(2)).join("SKILL.md")
                } else {
                    staged.join("foreign")
                };
                stdfs::write(&changed, "changed").expect("disturb backup");
                if !unproven {
                    // An unreadable leftover must not fail the start.
                    stdfs::set_permissions(&changed, stdfs::Permissions::from_mode(0o000))
                        .expect("unreadable leftover");
                }
            }
            Ok(())
        };
        probe::reset();
        let outcome = runtime_storage::install_with_fault(
            &mut store,
            &fixture.app,
            &layout,
            None,
            Some(&disturb),
        );
        assert_eq!(outcome.is_err(), unproven);
        assert_durable(&home, 2 * usize::from(fixture.batched()));
        let staged = backup(&home).expect("the backup stays");
        assert!(!staged.join(skill_root(0)).exists());
        assert_eq!(staged.join(skill_root(2)).exists(), unproven);
        runtime_storage::verify(&store, &fixture.app, &home, &digest).expect("shared home");
    }
}

/// Prints the time of both start steps for homes whose shared trees already
/// exist, as on a real host. Count flushes by running it below
/// `strace -f -c -e trace=fsync`; `FRESH_HOME_ROUNDS` sets
/// the number of measured homes (default 3).
#[test]
#[ignore = "measurement; run explicitly with TMPDIR on a real disk"]
fn measure_fresh_home() {
    let rounds: usize = std::env::var("FRESH_HOME_ROUNDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(3);
    let root = TempDir::new().expect("root");
    let fixture = Fixture::new(root.path(), 90);
    let mut store = agent_run_store::fixture::initialize(&fixture.app).expect("store");
    let scope = fs::sha256(b"fresh-home");
    for round in 0..=rounds {
        let started = Instant::now();
        let (home, digest) = fixture.build(&format!("home-{round}"));
        let built = started.elapsed();
        let started = Instant::now();
        let layout = runtime_storage::plan(&store, &fixture.app, &home, &digest, &scope)
            .expect("plan")
            .expect("managed roots");
        let planned = started.elapsed();
        runtime_storage::install(&mut store, &fixture.app, &layout, None).expect("install");
        let installed = started.elapsed();
        println!(
            "round {round}{}: build {:.3}s install {:.3}s (plan {:.3}s)",
            if round == 0 { " (first import)" } else { "" },
            built.as_secs_f64(),
            installed.as_secs_f64(),
            planned.as_secs_f64(),
        );
    }
}
