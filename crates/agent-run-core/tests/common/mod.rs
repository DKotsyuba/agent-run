#![allow(dead_code)]
use agent_run_config::config::Config;
use agent_run_domain::domain::{AgentId, StartRequest};
use agent_run_platform::fs;
use agent_run_store::Store;
use serde_json::json;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// One valid read-only resolved-role payload with its self-consistent
/// canonical config revision.
pub fn role_payload() -> serde_json::Value {
    let mut payload = json!({
        "role_name": "review",
        "role_revision": "fixture",
        "prompt": "Review the fixture.",
        "grants": {
            "write": false,
            "network": false,
            "allow_external_read_roots": false,
            "read_roots": [],
        },
        "skills": [],
        "mcp": [],
        "required_constraints": [],
        "auth": {"mode": "global", "reference": null},
    });
    let revision = agent_run_domain::canonical::sha256_hex(&payload, true);
    payload["config_revision"] = json!(revision);
    payload
}

/// The configuration [`provider_identity`] freezes, with what a new run needs
/// from Bridge. A test that resumes such a row writes it as the current one.
pub fn provider_config_text(app_home: &Path, watch: bool) -> String {
    let text = format!(
        "schema_version = 2\n\
         [process_observation]\n\
         watch_enabled = {watch}\n\
         [harnesses.codex]\n\
         binary = \"/usr/bin/true\"\n\
         home = \"{codex}\"\n\
         [harnesses.claude-code]\n\
         binary = \"/usr/bin/true\"\n\
         home = \"{claude}\"\n\
         [providers.codex-user]\n\
         harness = \"codex\"\n\
         connection = {{ kind = \"native\" }}\n\
         auth_family = \"openai\"\n\
         limits_source = \"none\"\n\
         [[providers.codex-user.models]]\n\
         id = \"fixture\"\n\
         native_model = \"fixture\"\n\
         [[providers.codex-user.bindings]]\n\
         label = \"work\"\n\
         account = \"acct-work\"\n",
        codex = app_home.join("codex").display(),
        claude = app_home.join("claude").display(),
    );
    bridged_config::bridged(&text)
}

/// A valid provider-v2 Codex identity whose replay proof names exactly
/// `task`, with a frozen process-observation policy of `watch`. The home,
/// snapshot digest and asset digest stay unsealed.
pub fn provider_identity(app_home: &Path, task: &str, watch: bool) -> serde_json::Value {
    let config_text = provider_config_text(app_home, watch);
    let config =
        agent_run_config::provider_config::ProviderConfig::parse(&config_text, app_home).unwrap();
    let provider_request: agent_run_domain::provider_start::ProviderStartRequest =
        serde_json::from_value(json!({
            "provider":"codex-user","model":"fixture","profile":"review",
            "task":task,"workdir":app_home,"account":null,
        }))
        .unwrap();
    serde_json::to_value(agent_run_core::service::ProviderLaunchIdentity {
        provider_identity_version: 2,
        replay_request_sha256: agent_run_domain::canonical::sha256_hex(
            &serde_json::to_value(&provider_request).unwrap(),
            true,
        ),
        provider_request,
        provider_config_sha256: config.snapshot().unwrap()["sha256"]
            .as_str()
            .unwrap()
            .to_owned(),
        provider_config_snapshot:
            agent_run_config::provider_config::ProviderConfig::snapshot_document(
                &serde_json::to_value(&config).unwrap(),
            )
            .unwrap(),
        provider_config: config,
        authority: agent_run_domain::catalog::ResolvedLaunchAuthority {
            provider: "codex-user".parse().unwrap(),
            harness: agent_run_domain::catalog::HarnessId::Codex,
            connection: agent_run_domain::ProviderConnection::Native,
            model: "fixture".into(),
            effort: None,
            profile: "review".into(),
            workdir: app_home.to_path_buf(),
            role_payload: role_payload(),
            assets_sha256: "0".repeat(64).parse().unwrap(),
            eligible_accounts: vec!["acct-work".parse().unwrap()],
        },
        system_route: None,
        runtime_home: None,
        snapshot_sha256: None,
    })
    .unwrap()
}

/// Freezes `row` as one provider-v2 Codex execution: its request names the
/// provider launch the identity proves.
pub fn freeze_provider_row(store: &Store, id: &AgentId, request: &StartRequest) {
    let mut request = request.clone();
    request.runtime = "codex-user".into();
    store
        .conn
        .execute(
            "UPDATE agents SET request_json=?,identity_json=? WHERE id=?",
            (
                serde_json::to_string(&request).unwrap(),
                provider_identity(&request.workdir, &request.task, false).to_string(),
                id.as_str(),
            ),
        )
        .unwrap();
}

pub struct Home {
    pub temp: TempDir,
    pub path: PathBuf,
    pub config: Config,
}
impl Home {
    pub fn new() -> Self {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().canonicalize().unwrap();
        fs::private_dir(&path).unwrap();
        let binary = if Path::new("/usr/bin/true").is_file() {
            "/usr/bin/true"
        } else {
            "/bin/true"
        };
        let text = format!(
            "schema_version=1\n[runtimes.mock]\nenabled=true\nadapter='claude'\nbinary={}\nhome={}\nmodels=['fixture']\nlimits_source='none'\n",
            toml::Value::String(binary.into()),
            toml::Value::String(path.join("runtimes/mock").to_string_lossy().into_owned())
        );
        std::fs::write(path.join("config.toml"), text).unwrap();
        let config = Config::load(&path).unwrap();
        agent_run_store::fixture::initialize(&path).unwrap();
        Self { temp, path, config }
    }
    pub fn request(&self) -> StartRequest {
        let mut request: StartRequest = serde_json::from_value(json!({"runtime":"mock", "model":"fixture", "profile":"review", "task":"fixture task", "workdir":self.path})).unwrap();
        request.validate().unwrap();
        request
    }
    /// Open an owned fixture connection independent of this helper's borrow; fail the test on I/O/schema errors.
    pub fn store(&self) -> Store<'static> {
        agent_run_store::fixture::open(&self.path).unwrap()
    }
}

/// Name stem of the measured native curated-clone Git pack.
pub const PACK_STEM: &str = "pack-7e4ca65304fb7a4c26cb519fa403dc19da3c543c";
/// Measured byte length of the native curated-clone `.pack` file.
pub const MEASURED_PACK_BYTES: u64 = 24_205_581;

/// Shape of one synthetic native curated plugin clone (`.tmp/plugins`).
///
/// `plugins` top-level plugin directories each hold `dirs_per_plugin`
/// directories (at least 10: a nine-deep chain below the plugin, so the
/// working tree reaches depth 10, plus siblings); `files` regular files of
/// `file_bytes` bytes each are spread round-robin over every directory with
/// distinct content. `pack_bytes` sizes the sparse `.pack` file; the `.idx`
/// and `.rev` files carry the measured sizes with deterministic bytes.
pub struct CuratedShape {
    pub plugins: usize,
    pub dirs_per_plugin: usize,
    pub files: usize,
    pub file_bytes: usize,
    pub pack_bytes: u64,
}

/// The measured native working tree: 5380 files and 2352 directories
/// (7732 entries), depth 10; `file_bytes`/`pack_bytes` are set per test.
pub fn measured_shape(file_bytes: usize, pack_bytes: u64) -> CuratedShape {
    CuratedShape {
        plugins: 49,
        dirs_per_plugin: 48,
        files: 5380,
        file_bytes,
        pack_bytes,
    }
}

/// Writes one native curated plugin clone below `home/.tmp`.
///
/// The working tree `plugins/` follows `shape`; `.git` carries the pack
/// directory plus private per-home state (HEAD, config, index, logs, refs)
/// whose bytes embed `private_tag`, and the clone's `.agents`, root files and
/// the `.tmp/plugins.sha`/`.tmp/plugins.sync.lock` siblings are written too.
/// Identical shapes produce byte-identical working trees and packs, so two
/// homes differ only in their private Git state. Returns the private paths
/// that must never be shared, rewritten or replaced.
pub fn curated_clone(home: &Path, shape: &CuratedShape, private_tag: &str) -> Vec<PathBuf> {
    use std::fs as stdfs;
    let clone = home.join(".tmp/plugins");
    let tree = clone.join("plugins");
    let mut directories = Vec::new();
    for plugin in 0..shape.plugins {
        let mut chain = tree.join(format!("plugin-{plugin:02}"));
        directories.push(chain.clone());
        for depth in 1..10 {
            chain = chain.join(format!("level-{depth}"));
            directories.push(chain.clone());
        }
        for sibling in 10..shape.dirs_per_plugin.max(10) {
            directories.push(tree.join(format!("plugin-{plugin:02}/extra-{sibling:02}")));
        }
    }
    for directory in &directories {
        stdfs::create_dir_all(directory).expect("curated directory");
    }
    for index in 0..shape.files {
        let directory = &directories[index % directories.len()];
        let seed = format!("curated file {index}\n");
        let body: Vec<u8> = seed.bytes().cycle().take(shape.file_bytes.max(1)).collect();
        stdfs::write(directory.join(format!("file-{index:05}.md")), body).expect("curated file");
    }
    let pack = clone.join(".git/objects/pack");
    stdfs::create_dir_all(&pack).expect("pack dir");
    let packfile = stdfs::File::create(pack.join(format!("{PACK_STEM}.pack"))).expect("pack");
    packfile.set_len(shape.pack_bytes).expect("sparse pack");
    for (extension, bytes) in [("idx", 204_856_usize), ("rev", 29_164)] {
        let body: Vec<u8> = (0..bytes).map(|index| (index % 251) as u8).collect();
        stdfs::write(pack.join(format!("{PACK_STEM}.{extension}")), body).expect("pack index");
    }
    let private = [
        (
            ".tmp/plugins/.git/HEAD",
            "ref: refs/heads/main\n".to_owned(),
        ),
        (
            ".tmp/plugins/.git/config",
            format!("[core]\n\t# {private_tag}\n"),
        ),
        (".tmp/plugins/.git/index", format!("DIRC {private_tag}\n")),
        (
            ".tmp/plugins/.git/logs/HEAD",
            format!("clone {private_tag}\n"),
        ),
        (
            ".tmp/plugins/.git/refs/heads/main",
            format!("{private_tag}\n"),
        ),
        (
            ".tmp/plugins/.agents/plugins/marketplace.json",
            "{}\n".to_owned(),
        ),
        (".tmp/plugins/.gitignore", "*.tmp\n".to_owned()),
        (".tmp/plugins/README.md", "# curated\n".to_owned()),
        (".tmp/plugins.sha", format!("{private_tag}\n")),
        (".tmp/plugins.sync.lock", String::new()),
    ];
    private
        .iter()
        .map(|(relative, body)| {
            let path = home.join(relative);
            stdfs::create_dir_all(path.parent().expect("parent")).expect("private parent");
            stdfs::write(&path, body).expect("private file");
            path
        })
        .collect()
}

/// Exact identity of private files: path, bytes, inode and modification time.
pub fn private_identity(paths: &[PathBuf]) -> Vec<(PathBuf, Vec<u8>, u64, i64)> {
    use std::os::unix::fs::MetadataExt;
    paths
        .iter()
        .map(|path| {
            let metadata = std::fs::symlink_metadata(path).expect("private metadata");
            assert!(
                metadata.is_file(),
                "private state stays a real file: {path:?}"
            );
            (
                path.clone(),
                std::fs::read(path).expect("private bytes"),
                metadata.ino(),
                metadata.mtime_nsec() + metadata.mtime() * 1_000_000_000,
            )
        })
        .collect()
}

/// A small curated clone (2 plugins, 20 directories, 40 files of 64 bytes,
/// depth 10) with a `pack_bytes`-long sparse pack, for fast behavior tests.
pub fn curated_shape_small(pack_bytes: u64) -> CuratedShape {
    CuratedShape {
        plugins: 2,
        dirs_per_plugin: 10,
        files: 40,
        file_bytes: 64,
        pack_bytes,
    }
}

/// Synthetic harness hosts.
pub mod active_host;
pub mod bridged_config;
pub mod writer;
