//! Per-agent scratch leaves that Run creates inside a writable workdir.
//!
//! A direct launch without an explicit `tmpdir` or an external `[worker_temp]`
//! leaf exports `<workdir>/.scratch/<agent_id>` as its temporary directory.
//! The leaf is keyed by the stable public agent id, so every execution of one
//! logical agent (resumes included) shares it, and concurrent agents in the
//! same workdir never share a leaf. Run records the leaf identity in the
//! agent's private directory before creating it; retention removes only that
//! recorded directory, through no-follow descriptors, without crossing mounts,
//! once the whole lineage is terminal with confirmed cleanup and the grace
//! period for reading reported artifacts has passed (see
//! `housekeeping::collect_workdir_scratch`). A resume after removal recreates
//! an empty leaf. An empty `.scratch` is removed only when this lineage's
//! launch created it.

use crate::{Error, Result};
use agent_run_domain::{domain::AgentId, error::invalid};
use agent_run_platform::fs::{Dir, Entry, EntryType};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::ErrorKind,
    path::{Path, PathBuf},
};

/// Private record of the leaf in the agent directory.
pub(crate) const RECORD: &str = "workdir-scratch.json";
/// Lock serializing leaf preparation with its retention.
const LOCK: &str = "workdir-scratch.lock";
/// Workspace scratch directory name.
pub(crate) const SCRATCH: &str = ".scratch";
/// Seconds a quiescent lineage keeps its leaf so callers can still read the
/// artifacts and evidence its workers reported under `TMPDIR`.
pub(crate) const GRACE_SECONDS: f64 = 3600.0;

/// Creation intent, completed by recording the verified device and inode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    /// Canonical workdir whose `.scratch` holds the leaf.
    pub(crate) workdir: PathBuf,
    uid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    device: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inode: Option<u64>,
    /// `.scratch` identity when a launch of this lineage created it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_parent: Option<(u64, u64)>,
}

/// The effective user id, the only owner Run ever creates or removes.
fn euid() -> u32 {
    // SAFETY: geteuid only reads process credentials.
    unsafe { libc::geteuid() }
}

/// Reads only a private, service-owned record.
pub(crate) fn recorded(agent: &Dir) -> Result<Option<Record>> {
    match agent.read_private(Path::new(RECORD), 16 * 1024) {
        Ok(bytes) => {
            let record: Record = serde_json::from_slice(&bytes)?;
            if record.device.is_some() != record.inode.is_some() {
                return Err(invalid(
                    "workdir scratch record has incomplete directory identity",
                ));
            }
            Ok(Some(record))
        }
        Err(Error::Io(error)) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Takes the lineage lock: waiting for a launch, or `None` when busy for retention.
pub(crate) fn lock(agent: &Dir, wait: bool) -> Result<Option<File>> {
    let name = Path::new(LOCK);
    let file = match agent.create_exclusive(name, 0o600) {
        Err(Error::Io(error)) if error.kind() == ErrorKind::AlreadyExists => {
            agent.open_file(name)?
        }
        result => result?,
    };
    if wait {
        file.lock()?;
        return Ok(Some(file));
    }
    Ok(file.try_lock().is_ok().then_some(file))
}

/// Creates or reuses the lineage leaf below an existing real `.scratch`.
///
/// `scratch_created` reports that this launch's `mkdirat` created `.scratch`.
/// The intent is durable before `mkdir`; an unrecorded existing leaf, a leaf
/// with another identity, a foreign owner or a mount boundary is refused.
pub(crate) fn prepare(
    workdir: &Path,
    scratch_created: bool,
    agent_dir: &Path,
    id: &AgentId,
) -> Result<PathBuf> {
    let agent = Dir::open_searchable(agent_dir)?;
    let _lock = lock(&agent, true)?;
    let root = Dir::open_searchable(workdir)?;
    let scratch = root.subdir(Path::new(SCRATCH))?;
    let parent = scratch.entry(None)?;
    let identity = (parent.device, parent.inode);
    let name = Path::new(id.as_str());
    let previous = recorded(&agent)?;
    if previous
        .as_ref()
        .is_some_and(|record| record.workdir != workdir)
    {
        return Err(invalid(
            "workdir scratch is already recorded for another workdir",
        ));
    }
    let created_parent = if scratch_created && parent.uid == euid() {
        Some(identity)
    } else {
        previous
            .as_ref()
            .and_then(|record| record.created_parent)
            .filter(|created| *created == identity)
    };
    let mut record = Record {
        workdir: workdir.to_path_buf(),
        uid: euid(),
        device: None,
        inode: None,
        created_parent,
    };
    let leaf = match scratch.entry(Some(name)) {
        Err(Error::Io(error)) if error.kind() == ErrorKind::NotFound => {
            record.save(&agent)?;
            match scratch.create_directory_exclusive(name, 0o770) {
                Ok(leaf) => leaf,
                Err(error) => {
                    // Withdraw the intent so retention never adopts a name
                    // this launch did not create.
                    match &previous {
                        Some(previous) => previous.save(&agent)?,
                        None => agent.remove(Path::new(RECORD))?,
                    }
                    return Err(error);
                }
            }
        }
        Ok(entry)
            if previous
                .as_ref()
                .is_some_and(|record| record.matches(&entry)) =>
        {
            let leaf = scratch.subdir(name)?;
            let opened = leaf.entry(None)?;
            if (opened.device, opened.inode) != (entry.device, entry.inode) {
                return Err(invalid("workdir scratch leaf changed while opening"));
            }
            leaf
        }
        Ok(_) => {
            return Err(invalid(
                "workdir scratch leaf exists without a matching creation record",
            ));
        }
        Err(error) => return Err(error),
    };
    let entry = leaf.entry(None)?;
    if entry.kind != EntryType::Directory
        || entry.uid != euid()
        || !leaf.has_access(libc::R_OK | libc::W_OK | libc::X_OK)
    {
        return Err(invalid(
            "workdir scratch leaf must be service-owned and grant read, write and search access",
        ));
    }
    leaf.check_worker_temp_mount(parent.device)?;
    record.device = Some(entry.device);
    record.inode = Some(entry.inode);
    record.save(&agent)?;
    Ok(workdir.join(SCRATCH).join(name))
}

/// Descriptors of a recorded leaf that retention may drain.
pub(crate) struct Target {
    /// The workdir, for removing an emptied Run-created `.scratch`.
    pub(crate) root: Dir,
    /// The `.scratch` directory holding the leaf.
    pub(crate) scratch: Dir,
    /// The opened leaf, owner access repaired.
    pub(crate) leaf: Dir,
    /// The leaf's verified no-follow identity.
    pub(crate) entry: Entry,
}

impl Record {
    /// Reopens the recorded leaf through no-follow parents and verifies it.
    ///
    /// `Ok(None)` means nothing of this record remains to remove: the
    /// workdir, `.scratch` or leaf is gone, or the name now holds another
    /// object (a symlink, a file, another directory), which is never touched.
    pub(crate) fn open_for_retention(&self, id: &AgentId) -> Result<Option<Target>> {
        let missing = |error: &Error| matches!(error, Error::Io(error) if error.kind() == ErrorKind::NotFound);
        if self.uid != euid() {
            return Err(invalid("workdir scratch record belongs to another account"));
        }
        let root = match Dir::open_searchable(&self.workdir) {
            Err(error) if missing(&error) => return Ok(None),
            result => result?,
        };
        let scratch = match root.subdir(Path::new(SCRATCH)) {
            Err(error) if missing(&error) => return Ok(None),
            result => result?,
        };
        let parent = scratch.entry(None)?;
        let name = Path::new(id.as_str());
        let expected = match scratch.entry(Some(name)) {
            Err(error) if missing(&error) => return Ok(None),
            result => result?,
        };
        if !self.matches(&expected) || expected.device != parent.device {
            return Ok(None);
        }
        let leaf = scratch.open_worker_temp_for_retention(name, &expected, parent.device)?;
        Ok(Some(Target {
            root,
            scratch,
            leaf,
            entry: expected,
        }))
    }

    /// Whether `scratch` is the `.scratch` a launch of this lineage created.
    pub(crate) fn created(&self, scratch: &Entry) -> bool {
        scratch.kind == EntryType::Directory
            && scratch.uid == self.uid
            && self.created_parent == Some((scratch.device, scratch.inode))
    }

    /// Checks a no-follow entry against the completed identity or a pending intent.
    pub(crate) fn matches(&self, entry: &Entry) -> bool {
        entry.kind == EntryType::Directory
            && entry.uid == self.uid
            && match (self.device, self.inode) {
                (Some(device), Some(inode)) => (entry.device, entry.inode) == (device, inode),
                (None, None) => true,
                _ => false,
            }
    }

    /// Flushes the intent or completed identity under the private agent directory.
    fn save(&self, agent: &Dir) -> Result<()> {
        agent.write(Path::new(RECORD), &serde_json::to_vec(self)?, 0o600)
    }
}

/// Latest finish time of a lineage whose executions are all terminal with
/// released ownership and confirmed (or never-spawned) cleanup; `None` while
/// any execution may still run or own processes. A pruned lineage is idle.
pub(crate) fn lineage_idle_since(conn: &rusqlite::Connection, root: &str) -> Result<Option<f64>> {
    let (active, finished): (bool, Option<f64>) = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agents a WHERE (a.id=?1 OR a.root_agent_id=?1)
                AND a.status NOT IN ('succeeded','failed','cancelled','lost','timed_out'))
            OR EXISTS(SELECT 1 FROM attempts t JOIN agents a ON a.id=t.agent_id
                WHERE (a.id=?1 OR a.root_agent_id=?1) AND (t.ownership_active=1
                OR t.phase IS NOT 'cleanup_complete'
                OR (COALESCE(json_extract(t.cleanup_proof_json,'$.confirmed'),0)!=1
                    AND NOT (COALESCE(json_extract(t.cleanup_proof_json,'$.never_spawned'),0)=1
                        AND t.process_identity IS NULL)))),
            (SELECT MAX(COALESCE(a.finished_at,0)) FROM agents a WHERE a.id=?1 OR a.root_agent_id=?1)",
        [root],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok((!active).then_some(finished.unwrap_or(0.0)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    /// A fixture workdir with `.scratch` and a private agent directory.
    struct Fixture {
        _temp: tempfile::TempDir,
        workdir: PathBuf,
        agents: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().canonicalize().unwrap();
            let workdir = base.join("work");
            let agents = base.join("agents");
            std::fs::create_dir(&workdir).unwrap();
            std::fs::create_dir(&agents).unwrap();
            Self {
                _temp: temp,
                workdir,
                agents,
            }
        }

        /// Creates `.scratch` like a launch and returns whether it was new.
        fn scratch(&self) -> bool {
            Dir::open_searchable(&self.workdir)
                .unwrap()
                .scratch_directory(Path::new(SCRATCH))
                .unwrap()
        }

        fn agent(&self, id: &AgentId) -> PathBuf {
            let dir = self.agents.join(id.as_str());
            if !dir.exists() {
                agent_run_platform::fs::private_dir(&dir).unwrap();
            }
            dir
        }
    }

    /// Each agent gets its own recorded leaf; a resume reuses or recreates it.
    #[test]
    fn leaves_are_per_agent_and_resumes_recreate_them() {
        let fixture = Fixture::new();
        let created = fixture.scratch();
        assert!(created);
        let (first, second) = (AgentId::new(), AgentId::new());
        let one = prepare(&fixture.workdir, created, &fixture.agent(&first), &first).unwrap();
        let two = prepare(&fixture.workdir, false, &fixture.agent(&second), &second).unwrap();
        assert_eq!(one, fixture.workdir.join(".scratch").join(first.as_str()));
        assert_ne!(one, two);
        let agent = Dir::open_searchable(&fixture.agent(&first)).unwrap();
        let record = recorded(&agent).unwrap().unwrap();
        let scratch_entry = Dir::open_searchable(&fixture.workdir.join(".scratch"))
            .unwrap()
            .entry(None)
            .unwrap();
        assert!(record.created(&scratch_entry));
        let other = recorded(&Dir::open_searchable(&fixture.agent(&second)).unwrap())
            .unwrap()
            .unwrap();
        assert!(!other.created(&scratch_entry));
        std::fs::write(one.join("kept"), b"x").unwrap();
        // A resume keeps the same leaf and its files.
        assert_eq!(
            prepare(&fixture.workdir, false, &fixture.agent(&first), &first).unwrap(),
            one
        );
        assert!(one.join("kept").exists());
        // A resume after removal recreates an empty leaf with a new identity
        // and keeps the record of who created `.scratch`.
        std::fs::remove_dir_all(&one).unwrap();
        assert_eq!(
            prepare(&fixture.workdir, false, &fixture.agent(&first), &first).unwrap(),
            one
        );
        let renewed = recorded(&agent).unwrap().unwrap();
        assert!(renewed.created(&scratch_entry));
        assert!(std::fs::read_dir(&one).unwrap().next().is_none());
    }

    /// Unrecorded or substituted leaves are refused and leave no intent behind.
    #[test]
    fn foreign_or_symlinked_leaves_are_refused() {
        let fixture = Fixture::new();
        fixture.scratch();
        let id = AgentId::new();
        let agent_dir = fixture.agent(&id);
        let leaf = fixture.workdir.join(".scratch").join(id.as_str());
        let outside = fixture.workdir.join("outside");
        std::fs::create_dir(&outside).unwrap();
        symlink(&outside, &leaf).unwrap();
        assert!(prepare(&fixture.workdir, false, &agent_dir, &id).is_err());
        std::fs::remove_file(&leaf).unwrap();
        std::fs::create_dir(&leaf).unwrap();
        assert!(prepare(&fixture.workdir, false, &agent_dir, &id).is_err());
        let agent = Dir::open_searchable(&agent_dir).unwrap();
        assert!(recorded(&agent).unwrap().is_none());
        std::fs::remove_dir(&leaf).unwrap();
        // A symlinked `.scratch` is never followed.
        std::fs::remove_dir(fixture.workdir.join(".scratch")).unwrap();
        symlink(&outside, fixture.workdir.join(".scratch")).unwrap();
        assert!(prepare(&fixture.workdir, false, &agent_dir, &id).is_err());
        assert!(std::fs::read_dir(&outside).unwrap().next().is_none());
    }

    /// Retention reopens only the recorded leaf; a substituted name is not ours.
    #[test]
    fn retention_open_ignores_substituted_leaves() {
        let fixture = Fixture::new();
        fixture.scratch();
        let id = AgentId::new();
        let agent_dir = fixture.agent(&id);
        let leaf = prepare(&fixture.workdir, false, &agent_dir, &id).unwrap();
        let record = recorded(&Dir::open_searchable(&agent_dir).unwrap())
            .unwrap()
            .unwrap();
        assert!(record.open_for_retention(&id).unwrap().is_some());
        std::fs::rename(&leaf, fixture.workdir.join("moved")).unwrap();
        symlink(fixture.workdir.join("moved"), &leaf).unwrap();
        assert!(record.open_for_retention(&id).unwrap().is_none());
        std::fs::remove_file(&leaf).unwrap();
        std::fs::create_dir(&leaf).unwrap();
        assert!(record.open_for_retention(&id).unwrap().is_none());
        std::fs::remove_dir_all(&fixture.workdir).unwrap();
        assert!(record.open_for_retention(&id).unwrap().is_none());
    }
}
