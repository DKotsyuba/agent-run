//! Filesystem relocation coordinator moving sealed managed trees into the
//! shared store, with roll-forward crash recovery.
//!
//! This unit owns the physical switch itself. It plans a version-1
//! `RuntimeStorageLayout` from a strictly verified original home, imports
//! every indexed managed tree into the caller's shared store, swaps each
//! private root for one exact whole-tree symlink, verifies the unchanged
//! original index through the shared bridge, and commits the registry row.
//! The original private copies are staged inside the runtime home under an
//! operation-token-bound backup name, so one prepared registry row pins both
//! the home and its recovery material; nothing is ever removed before the
//! owning assets are proven. Frozen index bytes, native-history files,
//! credential links, and authority digests are never rewritten.
//!
//! Managed Codex plugin version roots are the one geometry switched
//! differently: native plugin discovery ignores a version directory that is
//! itself a symlink, so [`agent_run_platform::plugin_views::plugin_mount`]
//! roots are mounted one level higher. The whole plugin parent moves into
//! the token-bound backup and one exact symlink replaces the parent,
//! pointing at a readonly store container holding the correctly named real
//! version subtree hardlinked from the imported tree. A parent holding
//! anything but its single indexed version is refused during planning and
//! preserved untouched.

use crate::{Result, adapters, domain::AgentId, fs, state};
use agent_run_domain::{Error, error::invalid};
use agent_run_platform::{
    plugin_views,
    shared_assets::{self, SharedStoreLock, SharedTreeRef},
    snapshot_tree::{self, RUNTIME_SNAPSHOT_INDEX, SNAPSHOT_MANIFEST},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

/// Fixed shared-store namespace below the canonical app home.
const STORE_NAMESPACE: [&str; 2] = ["shared-assets", "v1"];
/// Prefix of the operation backup directory inside one runtime home.
const BACKUP_PREFIX: &str = ".agent-run-storage-";
/// Upper bound for one index read, matching the platform metadata bound.
const MAX_INDEX_BYTES: usize = 64 * 1024;

/// One simulated crash point inside [`install_with_fault`]'s switch
/// sequence; production [`install`] never fires any of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFault {
    /// Before a private root is moved into the operation backup.
    BeforeRename,
    /// After that move and before the whole-tree link is created — the window
    /// where the home root name does not exist yet.
    AfterRename,
    /// After every root is linked, the original index verified through the
    /// bridge and the moves and links made durable, before the registry row is
    /// committed.
    AfterLink,
    /// After the registry commit, before the proven backups are removed.
    AfterCommit,
}

/// Where the registry rows of a layout switch are persisted.
///
/// The filesystem switch is identical everywhere; only the two registry
/// mutations (prepare and commit) differ. An offline operator tool or a test
/// fixture writes through its raw [`state::Store`]; a supervisor submits the
/// same two units as typed operations to the resident writer through
/// [`crate::persist::Persist`]. Reads always use the raw store view.
#[allow(async_fn_in_trait)]
pub trait LayoutBackend {
    /// Read view of the registry (committed state of the store).
    fn reader(&self) -> &state::Store<'_>;

    /// Registry-derived storage protection proof. It takes `&mut self` because
    /// bounding the read installs a SQLite progress handler on the connection.
    fn storage_protection(&mut self) -> Result<state::retention::StorageProtection>;

    /// Prepares the registry row of `layout_json` (token-bound, idempotent for
    /// the same layout) and returns it.
    async fn prepare(
        &mut self,
        layout_json: &str,
        owner: Option<&AgentId>,
    ) -> Result<state::runtime_storage::RuntimeStorageLayoutRecord>;

    /// Commits a prepared row after the converted home verified.
    async fn commit(
        &mut self,
        runtime_home: &str,
        operation_token: &str,
        layout_sha256: &str,
    ) -> Result<()>;

    /// Removes a row whose home is conclusively gone (the store itself refuses
    /// while any identity still binds it). `Ok(false)` means nothing was removed.
    async fn remove(&mut self, runtime_home: &str) -> Result<bool>;

    /// Changes a broker-owned eviction fence. Read-only and supervisor views refuse it.
    async fn maintain(&mut self, _op: state::ops::MaintainRuntimeHome) -> Result<bool> {
        Err(Error::Unsupported(
            "runtime home maintenance requires the broker".into(),
        ))
    }
}

impl LayoutBackend for state::Store<'_> {
    /// The raw store is its own read view.
    fn reader(&self) -> &state::Store<'_> {
        self
    }

    /// Bounded protection snapshot over the raw store connection.
    fn storage_protection(&mut self) -> Result<state::retention::StorageProtection> {
        self.storage_protection_snapshot()
    }

    /// Direct registry prepare under the caller's offline authority.
    async fn prepare(
        &mut self,
        layout_json: &str,
        owner: Option<&AgentId>,
    ) -> Result<state::runtime_storage::RuntimeStorageLayoutRecord> {
        self.prepare_runtime_storage_layout(layout_json, owner)
    }

    /// Direct registry commit under the caller's offline authority.
    async fn commit(
        &mut self,
        runtime_home: &str,
        operation_token: &str,
        layout_sha256: &str,
    ) -> Result<()> {
        self.commit_runtime_storage_layout(runtime_home, operation_token, layout_sha256)
            .map(drop)
    }

    /// Persists an eviction fence through the offline store.
    async fn maintain(&mut self, op: state::ops::MaintainRuntimeHome) -> Result<bool> {
        self.maintain_runtime_home(&op)
    }

    /// Direct registry removal under the caller's offline authority.
    async fn remove(&mut self, runtime_home: &str) -> Result<bool> {
        self.remove_runtime_storage_layout(runtime_home)
    }
}

impl LayoutBackend for crate::persist::Persist {
    /// Reads go through the supervisor's read-only handle.
    fn reader(&self) -> &state::Store<'_> {
        self
    }

    /// Bounded protection snapshot over the supervisor's read-only handle.
    fn storage_protection(&mut self) -> Result<state::retention::StorageProtection> {
        self.reader_mut().storage_protection_snapshot()
    }

    /// Prepares through the writer, then reads the committed row back.
    async fn prepare(
        &mut self,
        layout_json: &str,
        owner: Option<&AgentId>,
    ) -> Result<state::runtime_storage::RuntimeStorageLayoutRecord> {
        let receipt = self
            .prepare_runtime_layout(state::ops::PrepareRuntimeLayout {
                layout_json: layout_json.to_owned(),
                owner: owner.cloned(),
            })
            .await?;
        self.runtime_storage_layout(&receipt.runtime_home)?
            .ok_or_else(|| Error::Runtime("prepared storage layout row is missing".into()))
    }

    /// Commits through the writer.
    async fn commit(
        &mut self,
        runtime_home: &str,
        operation_token: &str,
        layout_sha256: &str,
    ) -> Result<()> {
        self.commit_runtime_layout(state::ops::CommitRuntimeLayout {
            runtime_home: runtime_home.to_owned(),
            operation_token: operation_token.to_owned(),
            layout_sha256: layout_sha256.to_owned(),
        })
        .await
        .map(drop)
    }

    /// A supervisor never removes registry rows: that is a broker maintenance
    /// unit, so the request is refused as unsupported.
    async fn remove(&mut self, _runtime_home: &str) -> Result<bool> {
        Err(Error::Unsupported(
            "a supervisor does not remove storage layout rows".into(),
        ))
    }
}

/// The resident broker's view of the registry: reads through a read-only
/// handle, mutations as ordered operations of one broker lane. Used by the
/// broker's retention sweep, which is the only online remover of layout rows.
pub struct BrokerLayout {
    /// Ordered broker lane submitting the registry mutations.
    pub lane: crate::broker_writer::BrokerLane,
    /// Read-only handle for every registry read; owned so the whole view can
    /// move between threads with its task.
    pub reader: state::writer::StoreReader,
}

impl LayoutBackend for BrokerLayout {
    /// Reads go through the read-only handle.
    fn reader(&self) -> &state::Store<'_> {
        &self.reader
    }

    /// Bounded protection snapshot over the read-only handle.
    fn storage_protection(&mut self) -> Result<state::retention::StorageProtection> {
        self.reader.store_mut().storage_protection_snapshot()
    }

    /// Prepares through the broker lane, then reads the committed row back.
    async fn prepare(
        &mut self,
        layout_json: &str,
        owner: Option<&AgentId>,
    ) -> Result<state::runtime_storage::RuntimeStorageLayoutRecord> {
        let receipt = self
            .lane
            .remote(
                state::ops::PrepareRuntimeLayout {
                    layout_json: layout_json.to_owned(),
                    owner: owner.cloned(),
                },
                crate::broker_writer::BROKER_BUDGET,
            )
            .await?;
        self.reader
            .runtime_storage_layout(&receipt.runtime_home)?
            .ok_or_else(|| Error::Runtime("prepared storage layout row is missing".into()))
    }

    /// Commits through the broker lane.
    async fn commit(
        &mut self,
        runtime_home: &str,
        operation_token: &str,
        layout_sha256: &str,
    ) -> Result<()> {
        self.lane
            .remote(
                state::ops::CommitRuntimeLayout {
                    runtime_home: runtime_home.to_owned(),
                    operation_token: operation_token.to_owned(),
                    layout_sha256: layout_sha256.to_owned(),
                },
                crate::broker_writer::BROKER_BUDGET,
            )
            .await
            .map(drop)
    }

    /// Persists an eviction fence through the ordered broker writer.
    async fn maintain(&mut self, op: state::ops::MaintainRuntimeHome) -> Result<bool> {
        self.lane
            .local(op, crate::broker_writer::BROKER_BUDGET)
            .await
    }

    /// Removes through the broker lane (broker-only maintenance operation).
    async fn remove(&mut self, runtime_home: &str) -> Result<bool> {
        self.lane
            .local(
                state::ops::RemoveRuntimeLayout {
                    runtime_home: runtime_home.to_owned(),
                },
                crate::broker_writer::BROKER_BUDGET,
            )
            .await
    }
}

/// A read-only registry view that refuses every mutation; used by previews so
/// they can share the one traversal without any write authority.
pub struct ReadOnlyLayout<'a, 'connection>(pub &'a mut state::Store<'connection>);

impl LayoutBackend for ReadOnlyLayout<'_, '_> {
    /// The wrapped read view.
    fn reader(&self) -> &state::Store<'_> {
        self.0
    }

    /// Bounded protection snapshot over the wrapped view.
    fn storage_protection(&mut self) -> Result<state::retention::StorageProtection> {
        self.0.storage_protection_snapshot()
    }

    /// Refused: a preview never prepares rows.
    async fn prepare(
        &mut self,
        _layout_json: &str,
        _owner: Option<&AgentId>,
    ) -> Result<state::runtime_storage::RuntimeStorageLayoutRecord> {
        Err(Error::Unsupported("read-only storage view".into()))
    }

    /// Refused: a preview never commits rows.
    async fn commit(&mut self, _: &str, _: &str, _: &str) -> Result<()> {
        Err(Error::Unsupported("read-only storage view".into()))
    }

    /// Refused: a preview never removes rows.
    async fn remove(&mut self, _runtime_home: &str) -> Result<bool> {
        Err(Error::Unsupported("read-only storage view".into()))
    }
}

/// Returns the shared-store root below `app_home` without mutating anything.
///
/// `app_home` must be an existing absolute canonical real directory; the
/// result is always `<app_home>/shared-assets/v1`. When any part of the
/// namespace already exists it must be a real directory reached without
/// symlinked components (checked through no-follow descriptors and by
/// canonical form), so an aliased or foreign entry is refused instead of
/// adopted. A missing namespace is derived, not created: the launch path may
/// create the empty trusted root before root validation, and [`install`]
/// creates it before its first import.
pub fn store_root(app_home: &Path) -> Result<PathBuf> {
    if !app_home.is_absolute() {
        return Err(invalid("app home must be absolute"));
    }
    let canonical = app_home
        .canonicalize()
        .map_err(|_| invalid("app home must be an existing real directory"))?;
    if canonical != app_home {
        return Err(invalid(
            "app home must be canonical without symlinked components",
        ));
    }
    let root = app_home.join(STORE_NAMESPACE[0]).join(STORE_NAMESPACE[1]);
    if std::fs::symlink_metadata(&root).is_ok() {
        let directory = fs::Dir::open(app_home)?;
        match directory.entry_type(&Path::new(STORE_NAMESPACE[0]).join(STORE_NAMESPACE[1])) {
            Ok(fs::EntryType::Directory) => {}
            _ => {
                return Err(invalid(
                    "existing shared store namespace must be a real directory without links",
                ));
            }
        }
        if root.canonicalize().map_err(|_| {
            invalid("existing shared store namespace must be an openable real directory")
        })? != root
        {
            return Err(invalid(
                "existing shared store namespace must be canonical without symlinked components",
            ));
        }
    }
    Ok(root)
}

/// Returns the canonical absolute form of one existing runtime home, the only
/// key form the registry accepts.
fn canonical_home(runtime_home: &Path) -> Result<PathBuf> {
    let canonical = runtime_home
        .canonicalize()
        .map_err(|_| invalid("runtime home must be an existing real directory"))?;
    if !canonical.is_absolute() || canonical == Path::new("/") {
        return Err(invalid("runtime home must be an absolute canonical path"));
    }
    Ok(canonical)
}

/// Reads one home's exact original index bytes and returns them with the
/// materialization revision and parsed document, proving the bytes still hash
/// to `expected` first.
fn index_document(home: &Path, expected: &str) -> Result<(String, serde_json::Value)> {
    let directory = fs::Dir::open(home)?;
    let raw = directory.read(Path::new(RUNTIME_SNAPSHOT_INDEX), MAX_INDEX_BYTES)?;
    if fs::sha256(&raw) != expected {
        return Err(invalid(
            "runtime snapshot index hash does not match the expected original digest",
        ));
    }
    let document: serde_json::Value =
        serde_json::from_slice(&raw).map_err(|_| invalid("runtime snapshot index is malformed"))?;
    let revision = document
        .get("materialize_revision")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invalid("runtime snapshot index is malformed"))?
        .to_owned();
    Ok((revision, document))
}

/// Returns whether `token` is safe path material: the registry's own
/// `rt_`-prefixed lowercase-hex spelling and nothing else.
fn valid_token(token: &str) -> bool {
    token.strip_prefix("rt_").is_some_and(|rest| {
        !rest.is_empty()
            && rest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// The operation backup directory name inside one home for one token.
fn backup_base(token: &str) -> Result<String> {
    if !valid_token(token) {
        return Err(invalid(
            "storage operation token is not valid path material",
        ));
    }
    Ok(format!("{BACKUP_PREFIX}{token}"))
}

/// Converts one layout's root mappings into shared references for the
/// platform import and bridge APIs.
fn references(
    layout: &state::runtime_storage::RuntimeStorageLayout,
) -> BTreeMap<String, SharedTreeRef> {
    layout
        .roots
        .iter()
        .map(|(root, mapping)| {
            (
                root.clone(),
                SharedTreeRef {
                    scope: mapping.scope.clone(),
                    manifest_sha256: mapping.manifest_sha256.clone(),
                },
            )
        })
        .collect()
}

/// Plans the shared layout for one sealed home without mutating anything.
///
/// `expected` is the home's original frozen runtime-index digest and `scope`
/// the validated account or compatibility domain every tree will be imported
/// under. The home (or an existing committed registry binding for it) is
/// strictly verified first: the exact index bytes must hash to `expected`,
/// every indexed root must still verify as a private directory, and a
/// committed row must bind the same index digest. Root references are derived
/// only from the original index's own `manifests` map. Returns `None` when
/// the index describes no managed roots, otherwise a validated version-1
/// layout carrying the home's canonical path. A prepared row is not a
/// binding: planning continues against the original home and fails if the
/// home is mid-switch, directing the caller to `recover` first. This
/// function performs no database or filesystem mutation.
pub fn plan(
    store: &state::Store,
    app_home: &Path,
    runtime_home: &Path,
    expected: &str,
    scope: &str,
) -> Result<Option<state::runtime_storage::RuntimeStorageLayout>> {
    if !shared_assets::is_scope(scope) {
        return Err(invalid(
            "shared store scope must be 64 lowercase hexadecimal digits",
        ));
    }
    store_root(app_home)?;
    let canonical = canonical_home(runtime_home)?;
    let key = canonical.to_string_lossy().into_owned();
    if let Some(record) = store.runtime_storage_layout(&key)?
        && record.state == state::runtime_storage::LayoutState::Committed
    {
        if record.index_sha256 != expected {
            return Err(invalid(
                "registered storage layout binds a different original index digest",
            ));
        }
        return Ok(Some(record.layout().clone()));
    }
    let (revision, document) = index_document(&canonical, expected)?;
    let inspection = snapshot_tree::inspect_runtime_snapshots(&canonical, &revision, expected)?;
    if !inspection.verified {
        return Err(invalid(
            "runtime home must strictly verify before a shared layout is planned",
        ));
    }
    let manifests = document
        .get("manifests")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| invalid("runtime snapshot index is malformed"))?;
    let roots = document
        .get("roots")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| invalid("runtime snapshot index is malformed"))?;
    let mut mapped = BTreeMap::new();
    for root in roots {
        let root = root
            .as_str()
            .ok_or_else(|| invalid("runtime snapshot index is malformed"))?;
        let manifest = manifests
            .get(root)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| invalid("runtime snapshot index is malformed"))?;
        mapped.insert(
            root.to_owned(),
            state::runtime_storage::SharedRootMapping {
                scope: scope.to_owned(),
                manifest_sha256: manifest.to_owned(),
            },
        );
    }
    if mapped.is_empty() {
        return Ok(None);
    }
    validate_plugin_parents(&canonical, &mapped)?;
    let layout = state::runtime_storage::RuntimeStorageLayout {
        version: 1,
        runtime_home: key,
        index_sha256: expected.to_owned(),
        roots: mapped,
    };
    layout.validate()?;
    Ok(Some(layout))
}

/// Validates the parent geometry every managed plugin root needs before any
/// layout is planned or prepared.
///
/// A strictly verified home already guarantees each root's ancestors are real
/// directories; this check additionally proves every plugin-classified root's
/// parent holds exactly its one indexed version entry and nothing else — no
/// second version, remote metadata marker, or any sibling an unmountable
/// parent link would strand. Two indexed versions of one plugin therefore
/// fail here together, before a registry row exists, with the whole original
/// parent preserved for the caller. Any failure is explicit: nothing is
/// mutated, skipped, or dropped.
fn validate_plugin_parents(
    home: &Path,
    mapped: &BTreeMap<String, state::runtime_storage::SharedRootMapping>,
) -> Result<()> {
    let directory = fs::Dir::open(home)?;
    for root_key in mapped.keys() {
        let Some((parent, version)) = plugin_views::plugin_mount(root_key) else {
            continue;
        };
        match directory.entry_type(Path::new(&parent)) {
            Ok(fs::EntryType::Directory) => {}
            _ => {
                return Err(invalid(format!(
                    "managed plugin parent {parent} must be a real directory"
                )));
            }
        }
        let names = directory.list(Some(Path::new(&parent)))?;
        if names.len() != 1 || names[0].to_str() != Some(version.as_str()) {
            return Err(invalid(format!(
                "managed plugin parent {parent} must hold exactly its indexed version \
                 {version}; unexpected sibling entries refuse the shared layout"
            )));
        }
    }
    Ok(())
}

/// Anchors one strictly verified sealed home that maps no managed roots.
///
/// A cache-only home still owns shared content — its native caches — and the
/// registry row is the one durable anchor that keeps the physical home in the
/// collector's census after its agent history expires. The home is verified
/// exactly as [`plan`] verifies it, then an empty version-1 layout is
/// installed through the same coordinator path: registry `prepare` under the
/// store publish lock, bridge verification of the unchanged original index
/// with an empty reference map, compare-and-swap commit. The row survives
/// until the physical home is conclusively gone, exactly like a mapped row.
/// An existing committed row binding the same digest is idempotent; a
/// prepared row is an explicit refusal directing the caller to `recover`.
/// Index bytes, native history and authority digests are never rewritten.
pub async fn anchor_on<B: LayoutBackend>(
    store: &mut B,
    app_home: &Path,
    runtime_home: &Path,
    expected: &str,
    owner: Option<&AgentId>,
) -> Result<()> {
    store_root(app_home)?;
    let canonical = canonical_home(runtime_home)?;
    let key = canonical.to_string_lossy().into_owned();
    if let Some(record) = store.reader().runtime_storage_layout(&key)? {
        return match record.state {
            state::runtime_storage::LayoutState::Committed if record.index_sha256 == expected => {
                Ok(())
            }
            state::runtime_storage::LayoutState::Committed => Err(invalid(
                "registered storage layout binds a different original index digest",
            )),
            state::runtime_storage::LayoutState::Prepared
            | state::runtime_storage::LayoutState::Maintaining => Err(invalid(
                "runtime home has a pending storage operation; recover it before anchoring",
            )),
        };
    }
    let layout = verified_anchor(&canonical, expected)?;
    install_on(store, app_home, &layout, owner).await
}

/// Builds the empty cache anchor from the original verified index without writing the registry.
pub(crate) fn verified_anchor(
    canonical: &Path,
    expected: &str,
) -> Result<state::runtime_storage::RuntimeStorageLayout> {
    let (revision, _) = index_document(canonical, expected)?;
    let inspection = snapshot_tree::inspect_runtime_snapshots(canonical, &revision, expected)?;
    if !inspection.verified {
        return Err(invalid(
            "runtime home must strictly verify before it is anchored",
        ));
    }
    Ok(state::runtime_storage::RuntimeStorageLayout {
        version: 1,
        runtime_home: canonical.to_string_lossy().into_owned(),
        index_sha256: expected.to_owned(),
        roots: BTreeMap::new(),
    })
}

/// Installs one planned layout: imports every tree, swaps each private root
/// for the exact whole-tree link (or, for a managed plugin root, its whole
/// parent for the exact plugin-view link), verifies the unchanged original
/// index through the shared bridge, commits the registry row, then removes
/// only backups proven to still hold the replaced assets.
///
/// The caller validates the actual harness guard before calling. The layout
/// must validate and be its own canonical encoding. An existing committed row
/// for the same layout makes this idempotent: the installed state is verified
/// through the bridge and any leftover proven backups are cleaned, then the
/// call returns. An existing prepared row for the same layout is finished by
/// roll-forward recovery instead of a second switch; any other existing row
/// is a conflict. A fresh install strictly verifies the original home first,
/// prepares the registry under the store publish lock (pins before import,
/// lock dropped before the import reacquires it), imports every tree, swaps
/// roots under a token-bound in-home backup, bridge-verifies, commits, and
/// only then deletes proven backups. On any failure the row stays `prepared`
/// and `recover` completes the switch without re-downloading anything.
pub async fn install_on<B: LayoutBackend>(
    store: &mut B,
    app_home: &Path,
    layout: &state::runtime_storage::RuntimeStorageLayout,
    owner: Option<&AgentId>,
) -> Result<()> {
    install_with_fault_on(store, app_home, layout, owner, None).await
}

/// Test seam over [`install`] firing `fault` at one [`StorageFault`] crash
/// point; no production caller passes `Some`.
pub async fn install_with_fault_on<B: LayoutBackend>(
    store: &mut B,
    app_home: &Path,
    layout: &state::runtime_storage::RuntimeStorageLayout,
    owner: Option<&AgentId>,
    fault: Option<&(dyn Fn(StorageFault) -> Result<()> + Sync)>,
) -> Result<()> {
    layout.validate()?;
    let bytes = layout.canonical_bytes()?;
    let layout_json = String::from_utf8(bytes).map_err(|_| invalid("layout is not UTF-8"))?;
    let digest = fs::sha256(layout_json.as_bytes());
    let home_path = Path::new(&layout.runtime_home).to_path_buf();
    let root = store_root(app_home)?;
    match store
        .reader()
        .runtime_storage_layout(&layout.runtime_home)?
    {
        Some(record) => {
            if record.layout_sha256 != digest {
                return Err(Error::Conflict);
            }
            match record.state {
                state::runtime_storage::LayoutState::Committed => {
                    verify(store.reader(), app_home, &home_path, &layout.index_sha256)?;
                    let refs = references(layout);
                    discard_backups(&home_path, &refs, &record.operation_token)?;
                    Ok(())
                }
                state::runtime_storage::LayoutState::Prepared => {
                    recover_prepared(store, app_home, &record).await
                }
                state::runtime_storage::LayoutState::Maintaining => Err(Error::Conflict),
            }
        }
        None => {
            let (revision, _) = index_document(&home_path, &layout.index_sha256)?;
            let inspection = snapshot_tree::inspect_runtime_snapshots(
                &home_path,
                &revision,
                &layout.index_sha256,
            )?;
            if !inspection.verified {
                return Err(invalid(
                    "runtime home must strictly verify before a shared layout is installed",
                ));
            }
            fs::private_dir(&root)?;
            let record = {
                let _guard = SharedStoreLock::acquire(&root)?;
                store.prepare(&layout_json, owner).await?
            };
            switch_home(store, app_home, &record, &revision, fault).await
        }
    }
}

/// Completes one prepared row's switch: idempotent imports, per-root roll
/// forward, bridge verification, commit, and proven backup cleanup. The
/// registry row is the only authority — every path and reference is derived
/// from its validated layout and operation token.
///
/// The renames and links in the home are one batch: each import is durable
/// before its root moves, and one barrier makes every move and link durable
/// before the commit. A power loss before that barrier may undo any of them,
/// which leaves the same states as a crash between two roots; the prepared
/// row rolls those forward and `verify` refuses them meanwhile.
async fn switch_home<B: LayoutBackend>(
    store: &mut B,
    app_home: &Path,
    record: &state::runtime_storage::RuntimeStorageLayoutRecord,
    revision: &str,
    fault: Option<&(dyn Fn(StorageFault) -> Result<()> + Sync)>,
) -> Result<()> {
    let fire = |point: StorageFault| -> Result<()> {
        match fault {
            Some(fault) => fault(point),
            None => Ok(()),
        }
    };
    let layout = record.layout();
    let refs = references(layout);
    let root = store_root(app_home)?;
    fs::private_dir(&root)?;
    let home_path = Path::new(&layout.runtime_home).to_path_buf();
    let home = fs::Dir::open(&home_path)?;
    let level = home.batch_flush();
    let base = backup_base(&record.operation_token)?;
    home.make_directory(Path::new(&base), level)?;
    let set_aside = |root: &str| -> Result<()> {
        let backup = Path::new(&base).join(root);
        home.make_parents(&backup, level)?;
        home.rename_entry_no_replace_flushed(Path::new(root), &backup, level)
            .map(drop)
    };
    for (root_key, reference) in &refs {
        let target = shared_assets::shared_tree_root(&root, reference)?;
        if let Some((parent, version)) = plugin_views::plugin_mount(root_key) {
            let view = plugin_views::view_root(&root, reference, &version)?;
            match home.entry_type(Path::new(&parent)) {
                Ok(fs::EntryType::Directory) => {
                    // The parent must still hold exactly the indexed version;
                    // anything else was refused at planning and stays an
                    // explicit failure here rather than a silent drop.
                    let names = home.list(Some(Path::new(&parent)))?;
                    if names.len() != 1 || names[0].to_str() != Some(version.as_str()) {
                        return Err(invalid(format!(
                            "managed plugin parent {parent} must hold exactly its indexed \
                             version {version}"
                        )));
                    }
                    shared_assets::import_shared_tree(
                        &root,
                        &reference.scope,
                        &home_path,
                        Path::new(root_key),
                    )?;
                    plugin_views::materialize(&root, reference, &version)?;
                    fire(StorageFault::BeforeRename)?;
                    set_aside(&parent)?;
                    fire(StorageFault::AfterRename)?;
                    home.symlink_flushed(&view, Path::new(&parent), level)?;
                }
                Ok(fs::EntryType::Symlink) => {
                    if home.read_link(Path::new(&parent))? != Some(view) {
                        return Err(invalid(format!(
                            "managed plugin parent {parent} is a foreign link"
                        )));
                    }
                }
                Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    // Crash between this parent's rename and link: the backup
                    // holds the original parent and the import is already
                    // pinned; roll forward.
                    let backup = Path::new(&base).join(&parent);
                    match home.entry_type(&backup) {
                        Ok(fs::EntryType::Directory) => {}
                        _ => {
                            return Err(invalid(format!(
                                "managed plugin parent {parent} is missing and has no staged \
                                 backup"
                            )));
                        }
                    }
                    shared_assets::import_shared_tree(
                        &root,
                        &reference.scope,
                        &home_path,
                        &backup.join(&version),
                    )?;
                    plugin_views::materialize(&root, reference, &version)?;
                    home.symlink_flushed(&view, Path::new(&parent), level)?;
                }
                Err(error) => return Err(error),
                Ok(kind) => {
                    return Err(invalid(format!(
                        "managed plugin parent {parent} has an unexpected shape: {kind:?}"
                    )));
                }
            }
            continue;
        }
        match home.entry_type(Path::new(root_key)) {
            Ok(fs::EntryType::Directory) => {
                shared_assets::import_shared_tree(
                    &root,
                    &reference.scope,
                    &home_path,
                    Path::new(root_key),
                )?;
                fire(StorageFault::BeforeRename)?;
                set_aside(root_key)?;
                fire(StorageFault::AfterRename)?;
                home.symlink_flushed(&target, Path::new(root_key), level)?;
            }
            Ok(fs::EntryType::Symlink) => {
                if home.read_link(Path::new(root_key))? != Some(target) {
                    return Err(invalid(format!(
                        "managed root {root_key} is a foreign link"
                    )));
                }
            }
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                // Crash between this root's rename and link: the backup holds
                // the original and the import is already pinned; roll forward.
                let backup = Path::new(&base).join(root_key);
                match home.entry_type(&backup) {
                    Ok(fs::EntryType::Directory) => {}
                    _ => {
                        return Err(invalid(format!(
                            "managed root {root_key} is missing and has no staged backup"
                        )));
                    }
                }
                shared_assets::import_shared_tree(&root, &reference.scope, &home_path, &backup)?;
                home.symlink_flushed(&target, Path::new(root_key), level)?;
            }
            Err(error) => return Err(error),
            Ok(kind) => {
                return Err(invalid(format!(
                    "managed root {root_key} has an unexpected shape: {kind:?}"
                )));
            }
        }
    }
    let inspection = snapshot_tree::inspect_runtime_snapshots_with_shared(
        &home_path,
        revision,
        &layout.index_sha256,
        &root,
        &refs,
    )?;
    if !inspection.verified {
        return Err(invalid("converted runtime home failed shared verification"));
    }
    home.barrier_directories(&switched_directories(&home, &refs, &base)?, level)?;
    fire(StorageFault::AfterLink)?;
    store
        .commit(
            &layout.runtime_home,
            &record.operation_token,
            &record.layout_sha256,
        )
        .await?;
    fire(StorageFault::AfterCommit)?;
    discard_backups(&home_path, &refs, &record.operation_token)
}

/// Returns every directory below the home whose entries a switch of `refs`
/// changes: the one holding each link, and each one on the way to its backup.
///
/// It names them for roots an interrupted switch already moved too, so the
/// recovery that commits them also makes them durable. A backup directory
/// that no longer exists has nothing to flush and is left out.
fn switched_directories(
    home: &fs::Dir,
    refs: &BTreeMap<String, SharedTreeRef>,
    base: &str,
) -> Result<BTreeSet<PathBuf>> {
    let mut changed = BTreeSet::new();
    for root_key in refs.keys() {
        let moved = plugin_views::plugin_mount(root_key)
            .map_or_else(|| root_key.clone(), |(parent, _)| parent);
        changed.extend(Path::new(&moved).parent().map(Path::to_path_buf));
        changed.extend(
            Path::new(base)
                .join(&moved)
                .ancestors()
                .skip(1)
                .map(Path::to_path_buf),
        );
    }
    // The barrier flushes the home itself.
    changed.remove(Path::new(""));
    let mut directories = BTreeSet::new();
    for path in changed {
        match home.entry_type(&path) {
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
            Ok(_) => drop(directories.insert(path)),
        }
    }
    Ok(directories)
}

/// Verifies one runtime home against its original index digest, choosing the
/// verifier from the registry.
///
/// With no registered row the original strict verifier runs unchanged. A
/// committed row binding the same index digest runs the shared bridge with
/// that row's converted references. A prepared row, a committed row binding
/// a different digest, or a corrupt row is an explicit failure — never a
/// silent fallback that would mask a half-installed or foreign state.
pub fn verify(
    store: &state::Store,
    app_home: &Path,
    runtime_home: &Path,
    expected: &str,
) -> Result<adapters::materialize::Snapshot> {
    let canonical = canonical_home(runtime_home)?;
    let key = canonical.to_string_lossy().into_owned();
    match store.runtime_storage_layout(&key)? {
        None => adapters::materialize::verify(&canonical, expected),
        Some(record) => {
            if record.index_sha256 != expected {
                return Err(invalid(
                    "registered storage layout binds a different original index digest",
                ));
            }
            match record.state {
                state::runtime_storage::LayoutState::Committed
                | state::runtime_storage::LayoutState::Maintaining => {
                    if record.layout().roots.is_empty() {
                        return adapters::materialize::verify(&canonical, expected);
                    }
                    let root = store_root(app_home)?;
                    adapters::materialize::verify_with_shared(
                        &canonical,
                        expected,
                        &root,
                        &references(record.layout()),
                    )
                }
                state::runtime_storage::LayoutState::Prepared => Err(invalid(
                    "runtime home has a prepared storage layout; recover it before verification",
                )),
            }
        }
    }
}

/// Finishes one provably-owned interrupted install by rolling forward.
///
/// With no registered row there is nothing this process provably owns and the
/// call succeeds without touching anything. A prepared row is completed from
/// its own layout and token: still-private roots are imported and swapped,
/// roots stranded between rename and link are relinked from their staged
/// backup, already-correct links are left alone, a foreign or missing root is
/// an explicit failure, the converted home must verify through the bridge,
/// and the row is committed. A committed row only finishes the leftover
/// backup cleanup. Backups are deleted only while still proven to hold the
/// exact replaced assets by manifest digest and strict inspection; anything
/// unknown or changed stays in place with an explicit failure. Recovery never
/// guesses from age, never rewrites the frozen index, and never re-downloads:
/// imports are idempotent reuses of pinned or existing objects.
pub async fn recover_on<B: LayoutBackend>(
    store: &mut B,
    app_home: &Path,
    runtime_home: &Path,
) -> Result<()> {
    let canonical = canonical_home(runtime_home)?;
    let key = canonical.to_string_lossy().into_owned();
    let Some(record) = store.reader().runtime_storage_layout(&key)? else {
        return Ok(());
    };
    match record.state {
        state::runtime_storage::LayoutState::Maintaining => Err(Error::Conflict),
        state::runtime_storage::LayoutState::Prepared => {
            recover_prepared(store, app_home, &record).await
        }
        state::runtime_storage::LayoutState::Committed => {
            let home_path = Path::new(&record.runtime_home).to_path_buf();
            discard_backups(
                &home_path,
                &references(record.layout()),
                &record.operation_token,
            )
        }
    }
}

/// Completes one prepared row, deriving the revision from the home's own
/// untouched index bytes.
async fn recover_prepared<B: LayoutBackend>(
    store: &mut B,
    app_home: &Path,
    record: &state::runtime_storage::RuntimeStorageLayoutRecord,
) -> Result<()> {
    let layout = record.layout();
    let home_path = Path::new(&layout.runtime_home).to_path_buf();
    let (revision, _) = index_document(&home_path, &layout.index_sha256)?;
    switch_home(store, app_home, record, &revision, None).await
}

/// Releases an interrupted cache fence under the caller's offline broker lock.
pub fn recover_eviction(
    store: &mut state::Store<'_>,
    app_home: &Path,
    record: &state::runtime_storage::RuntimeStorageLayoutRecord,
) -> Result<()> {
    if record.state != state::runtime_storage::LayoutState::Maintaining {
        return Err(Error::Conflict);
    }
    ready(crate::cold_home::recover(
        store,
        app_home,
        record,
        std::time::Instant::now() + std::time::Duration::from_secs(2),
        &mut 0,
    ))
}

/// Removes the operation backup for every root of one record, but only after
/// proving each staged tree still holds the exact replaced assets; an unknown
/// or changed backup is left in place with an explicit failure.
///
/// A plugin-parent root stages its whole moved parent — the indexed version
/// tree lives one component below it — so the proof reads the manifest and
/// inspects the managed tree at that inner path while removal deletes the
/// staged parent itself. Every other root stages and proves the same
/// single directory, exactly as before.
///
/// Everything removed is durably gone when the call returns, on success and on
/// failure. Entries below the backup are removed as one batch: the flush that
/// removes the emptied backup directory itself detaches them all, and a backup
/// that has to stay gets a barrier instead.
fn discard_backups(
    home_path: &Path,
    refs: &BTreeMap<String, SharedTreeRef>,
    token: &str,
) -> Result<()> {
    if !token.starts_with("rt_") {
        return Ok(());
    }
    let base = backup_base(token)?;
    let home = fs::Dir::open(home_path)?;
    match home.entry_type(Path::new(&base)) {
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        _ => {}
    }
    let level = home.batch_flush();
    let discarded = discard_proven_roots(&home, home_path, refs, &base, level);
    if discarded.is_ok() && home.list(Some(Path::new(&base)))?.is_empty() {
        return home.remove_directory(Path::new(&base));
    }
    let flushed = home
        .subdir(Path::new(&base))
        .and_then(|backup| backup.barrier_removals(level));
    // Why a backup could not be proven matters more than a failed flush.
    discarded.and(flushed)
}

/// Removes every proven root backup below `base` at flush `level`, stopping at
/// the first that cannot be proven; the caller makes the removals durable.
fn discard_proven_roots(
    home: &fs::Dir,
    home_path: &Path,
    refs: &BTreeMap<String, SharedTreeRef>,
    base: &str,
    level: fs::Flush,
) -> Result<()> {
    for (root_key, reference) in refs {
        let (staged, tree) = match plugin_views::plugin_mount(root_key) {
            Some((parent, version)) => {
                let staged = Path::new(base).join(&parent);
                let tree = staged.join(&version);
                (staged, tree)
            }
            None => {
                let staged = Path::new(base).join(root_key);
                let tree = staged.clone();
                (staged, tree)
            }
        };
        match home.entry_type(&staged) {
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Ok(fs::EntryType::Directory) => {}
            entry => {
                return Err(invalid(format!(
                    "backup for {root_key} has an unexpected shape: {entry:?}"
                )));
            }
        }
        let proven = home
            .subdir(&tree)
            .ok()
            .and_then(|dir| dir.read(Path::new(SNAPSHOT_MANIFEST), MAX_INDEX_BYTES).ok())
            .is_some_and(|bytes| fs::sha256(&bytes) == reference.manifest_sha256)
            && snapshot_tree::inspect_managed_snapshot(home_path, &tree)
                .map(|inspection| inspection.verified)
                .unwrap_or(false);
        if !proven {
            return Err(invalid(format!(
                "backup for {root_key} cannot be proven to hold the replaced assets; left in place"
            )));
        }
        remove_owned_tree(&home.subdir(&staged)?, level)?;
        home.remove_directory_flushed(&staged, level)?;
        prune_empty_backup_parents(home, &staged, Path::new(base), level)?;
    }
    Ok(())
}

/// Removes now-empty backup intermediates between one removed root backup and
/// the backup base itself, flushing each removal to `level`.
fn prune_empty_backup_parents(
    home: &fs::Dir,
    removed: &Path,
    base: &Path,
    level: fs::Flush,
) -> Result<()> {
    let mut parent = removed.parent().map(Path::to_path_buf);
    while let Some(current) = parent {
        if current == Path::new("") || current == base {
            break;
        }
        if home.list(Some(&current))?.is_empty() {
            home.remove_directory_flushed(&current, level)?;
        } else {
            break;
        }
        parent = current.parent().map(Path::to_path_buf);
    }
    Ok(())
}

/// Empties one owned directory through no-follow descriptors only, restoring
/// owner write permission on each visited directory through its live
/// descriptor and flushing each removal to `level`. The directory itself is
/// left in place for the caller.
fn remove_owned_tree(directory: &fs::Dir, level: fs::Flush) -> Result<()> {
    directory.permit_owner_write()?;
    for name in directory.list(None)? {
        let relative = PathBuf::from(&name);
        match directory.entry_type(&relative)? {
            fs::EntryType::Directory => {
                remove_owned_tree(&directory.subdir(&relative)?, level)?;
                directory.remove_directory_flushed(&relative, level)?;
            }
            fs::EntryType::File => directory.remove_flushed(&relative, level)?,
            kind => {
                return Err(invalid(format!(
                    "backup holds an unexpected entry: {kind:?}"
                )));
            }
        }
    }
    Ok(())
}

/// Drives a future whose awaits all complete immediately (every operation of
/// the raw-store [`LayoutBackend`] is synchronous) and returns its output.
///
/// # Panics
/// If the future actually suspends, which cannot happen for the raw store.
pub(crate) fn ready<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut context) {
        std::task::Poll::Ready(value) => value,
        std::task::Poll::Pending => unreachable!("a raw-store layout operation never suspends"),
    }
}

/// [`anchor_on`] over a raw store held under the caller's offline authority.
pub fn anchor(
    store: &mut state::Store,
    app_home: &Path,
    runtime_home: &Path,
    expected: &str,
    owner: Option<&AgentId>,
) -> Result<()> {
    ready(anchor_on(store, app_home, runtime_home, expected, owner))
}

/// [`install_on`] over a raw store held under the caller's offline authority.
pub fn install(
    store: &mut state::Store,
    app_home: &Path,
    layout: &state::runtime_storage::RuntimeStorageLayout,
    owner: Option<&AgentId>,
) -> Result<()> {
    ready(install_on(store, app_home, layout, owner))
}

/// [`install_with_fault_on`] over a raw store (test seam; see [`StorageFault`]).
pub fn install_with_fault(
    store: &mut state::Store,
    app_home: &Path,
    layout: &state::runtime_storage::RuntimeStorageLayout,
    owner: Option<&AgentId>,
    fault: Option<&(dyn Fn(StorageFault) -> Result<()> + Sync)>,
) -> Result<()> {
    ready(install_with_fault_on(store, app_home, layout, owner, fault))
}

/// [`recover_on`] over a raw store held under the caller's offline authority.
pub fn recover(store: &mut state::Store, app_home: &Path, runtime_home: &Path) -> Result<()> {
    ready(recover_on(store, app_home, runtime_home))
}
