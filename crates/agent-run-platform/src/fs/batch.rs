//! One barrier for a batch of unflushed mutations in a tree of small files.
//!
//! A primitive that is durable on return waits for one or more device flushes
//! per object, one after another. A batch instead applies its mutations at the
//! level [`Dir::batch_flush`] selects and then calls one barrier before
//! anything may depend on them. The barrier still flushes every changed
//! object, but concurrently, so the kernel commits them together and merges
//! their device flushes.
//!
//! `syncfs(2)` is deliberately not used: it also waits for everything other
//! processes have written to the same filesystem.
use super::{Dir, EntryType, Flush, push};
use agent_run_domain::Result;
use std::{
    collections::BTreeSet,
    fs::File,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

/// Concurrent flushes of one barrier. The threads only wait for the device;
/// more of them let it merge more flushes.
const PUSH_THREADS: usize = 48;

impl Dir {
    /// Selects the flush level of a batch that ends in [`Dir::barrier_tree`]
    /// or [`Dir::barrier_directories`].
    ///
    /// [`Flush::Skipped`] on Linux. Elsewhere [`Flush::Durable`]: every
    /// mutation keeps its own durable flush (`F_FULLFSYNC` on Apple hosts)
    /// and the barriers have nothing left to do.
    pub fn batch_flush(&self) -> Flush {
        if cfg!(target_os = "linux") {
            Flush::Skipped
        } else {
            Flush::Durable
        }
    }

    /// Ends a batch that used `level`: returns only after every regular file
    /// and directory at and below this directory is durable.
    ///
    /// A symbolic link is durable with the directory holding it and is never
    /// followed; other special entries hold nothing to flush. Nothing outside
    /// this directory is covered, including its own name in its parent. With
    /// [`Flush::Durable`] nothing is done. On an error no part of the batch
    /// may be treated as durable.
    pub fn barrier_tree(&self, level: Flush) -> Result<()> {
        if level == Flush::Durable {
            return Ok(());
        }
        let mut objects = Vec::new();
        self.collect_objects(Path::new(""), &mut objects)?;
        self.push_objects(&objects)
    }

    /// Ends a batch that used `level` and changed only the entries of this
    /// directory and of `directories`, relative to it: returns only after all
    /// of them are durable.
    ///
    /// Each must be a real directory reached without links. With
    /// [`Flush::Durable`] nothing is done. On an error no part of the batch
    /// may be treated as durable.
    pub fn barrier_directories(&self, directories: &BTreeSet<PathBuf>, level: Flush) -> Result<()> {
        if level == Flush::Durable {
            return Ok(());
        }
        let objects: Vec<_> = directories
            .iter()
            .map(|path| (path.clone(), EntryType::Directory))
            .collect();
        self.push_objects(&objects)
    }

    /// Ends a batch that used `level` and only removed entries: returns only
    /// after every directory at and below this directory is durable. Files
    /// are not opened, so one that this process cannot read does not matter.
    ///
    /// Otherwise the same contract as [`Dir::barrier_tree`].
    pub fn barrier_removals(&self, level: Flush) -> Result<()> {
        if level == Flush::Durable {
            return Ok(());
        }
        let mut objects = Vec::new();
        self.collect_objects(Path::new(""), &mut objects)?;
        objects.retain(|(_, kind)| *kind == EntryType::Directory);
        self.push_objects(&objects)
    }

    /// Creates the missing ancestors of `path` (never `path` itself),
    /// flushing each changed directory to `level`.
    ///
    /// [`Dir::make_directory`] and [`Dir::rename_entry_no_replace_flushed`]
    /// always sync the ancestors they create, so a batch stages them first.
    pub fn make_parents(&self, path: &Path, level: Flush) -> Result<()> {
        self.parent(path, Some(level)).map(drop)
    }

    /// Lists every regular file and directory below `prefix`.
    fn collect_objects(&self, prefix: &Path, into: &mut Vec<(PathBuf, EntryType)>) -> Result<()> {
        let listed = (!prefix.as_os_str().is_empty()).then_some(prefix);
        for name in self.list(listed)? {
            let path = prefix.join(name);
            match self.entry_type(&path)? {
                EntryType::Directory => {
                    self.collect_objects(&path, into)?;
                    into.push((path, EntryType::Directory));
                }
                EntryType::File => into.push((path, EntryType::File)),
                EntryType::Symlink | EntryType::Special => {}
            }
        }
        Ok(())
    }

    /// Flushes `objects` concurrently and this directory last; the first
    /// failure stops the remaining work and is returned.
    fn push_objects(&self, objects: &[(PathBuf, EntryType)]) -> Result<()> {
        #[cfg(feature = "test-fixtures")]
        probe::fire()?;
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let work = || -> Result<Vec<File>> {
            let mut pushed = Vec::new();
            while !failed.load(Ordering::Relaxed) {
                let Some((path, kind)) = objects.get(next.fetch_add(1, Ordering::Relaxed)) else {
                    break;
                };
                let outcome = match kind {
                    EntryType::Directory => self
                        .open_directory(path)
                        .and_then(|file| push(&file).map(|()| file)),
                    // Unlike a directory, a file whose content cannot be
                    // flushed is never accepted.
                    _ => self
                        .open_file(path)
                        .and_then(|file| Ok(file.sync_all().map(|()| file)?)),
                };
                match outcome {
                    // Only tests keep the handles, to identify what was flushed.
                    Ok(file) if cfg!(feature = "test-fixtures") => pushed.push(file),
                    Ok(_) => {}
                    Err(error) => {
                        failed.store(true, Ordering::Relaxed);
                        return Err(error);
                    }
                }
            }
            Ok(pushed)
        };
        let outcomes = std::thread::scope(|scope| {
            // This thread works too, so a refused thread only costs time.
            let helpers: Vec<_> = (1..PUSH_THREADS.min(objects.len()))
                .map_while(|_| std::thread::Builder::new().spawn_scoped(scope, work).ok())
                .collect();
            let mut outcomes = vec![work()];
            outcomes.extend(helpers.into_iter().map(|helper| {
                helper
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            }));
            outcomes
        });
        for outcome in outcomes {
            for _file in outcome? {
                #[cfg(feature = "test-fixtures")]
                probe::flushed(&_file);
            }
        }
        self.sync()?;
        #[cfg(feature = "test-fixtures")]
        probe::crossed();
        Ok(())
    }
}

/// Thread-local observation of batch ordering for deterministic tests.
#[cfg(feature = "test-fixtures")]
pub mod probe {
    use agent_run_domain::{Error, Result};
    use std::{
        cell::{Cell, RefCell},
        collections::BTreeSet,
        fs::File,
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
    };

    thread_local! {
        /// `(device, inode)` of every object changed and not flushed since.
        static UNFLUSHED: RefCell<BTreeSet<(u64, u64)>> = const { RefCell::new(BTreeSet::new()) };
        static BARRIERS: Cell<usize> = const { Cell::new(0) };
        static FAIL: Cell<bool> = const { Cell::new(false) };
    }

    /// Clears this thread's observations and any requested failure.
    pub fn reset() {
        UNFLUSHED.take();
        BARRIERS.set(0);
        FAIL.set(false);
    }

    /// Returns how many barriers this thread completed since [`reset`].
    pub fn barriers() -> usize {
        BARRIERS.get()
    }

    /// Returns every file and directory at and below `root` that this thread
    /// changed without a flush of that same object since.
    pub fn unflushed(root: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(path) = pending.pop() {
            let status = std::fs::symlink_metadata(&path).expect("probed entry");
            if status.is_dir() {
                let entries = std::fs::read_dir(&path).expect("probed directory");
                pending.extend(entries.map(|entry| entry.expect("probed entry").path()));
            }
            if UNFLUSHED.with_borrow(|all| all.contains(&(status.dev(), status.ino()))) {
                found.push(path);
            }
        }
        found
    }

    /// Makes this thread's next barrier fail before it flushes anything, like
    /// a crash or write error after the last mutation.
    pub fn fail_next_barrier() {
        FAIL.set(true);
    }

    /// The identity of one open object.
    fn identity(file: &File) -> (u64, u64) {
        let status = file.metadata().expect("live descriptor");
        (status.dev(), status.ino())
    }

    /// Records one object left unflushed.
    pub(crate) fn changed(file: &File) {
        UNFLUSHED.with_borrow_mut(|all| all.insert(identity(file)));
    }

    /// Records that one object was flushed.
    pub(crate) fn flushed(file: &File) {
        UNFLUSHED.with_borrow_mut(|all| all.remove(&identity(file)));
    }

    /// Fails once when a failure was requested.
    pub(super) fn fire() -> Result<()> {
        if FAIL.replace(false) {
            return Err(Error::Runtime("simulated barrier failure".into()));
        }
        Ok(())
    }

    /// Records one completed barrier.
    pub(super) fn crossed() {
        BARRIERS.set(BARRIERS.get() + 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tree barrier reaches every file and directory, however nested, and
    /// never follows a link.
    #[test]
    fn tree_barrier_lists_every_object_without_following_links() {
        let root = tempfile::tempdir().expect("root");
        let outside = tempfile::tempdir().expect("outside");
        std::fs::write(outside.path().join("foreign"), "x").expect("foreign");
        let dir = Dir::open(root.path()).expect("dir");
        for path in ["top", "a/one", "a/b/two", "c/d/e/three"] {
            dir.write_flushed(Path::new(path), b"x", 0o600, Flush::Skipped)
                .expect("write");
        }
        dir.symlink_flushed(outside.path(), Path::new("a/link"), Flush::Skipped)
            .expect("link");
        let mut objects = Vec::new();
        dir.collect_objects(Path::new(""), &mut objects)
            .expect("collect");
        let mut paths: Vec<_> = objects
            .iter()
            .map(|(path, _)| path.to_str().expect("UTF-8"))
            .collect();
        paths.sort_unstable();
        assert_eq!(
            paths,
            [
                "a",
                "a/b",
                "a/b/two",
                "a/one",
                "c",
                "c/d",
                "c/d/e",
                "c/d/e/three",
                "top"
            ]
        );
        dir.barrier_tree(Flush::Skipped).expect("barrier");
    }

    /// An object that cannot be flushed fails the whole barrier.
    #[test]
    fn barrier_reports_an_unflushable_object() {
        let root = tempfile::tempdir().expect("root");
        let dir = Dir::open(root.path()).expect("dir");
        let mut directories: BTreeSet<PathBuf> = (0..100).map(|n| format!("d{n}").into()).collect();
        for path in &directories {
            dir.make_directory(path, Flush::Skipped).expect("directory");
        }
        dir.barrier_directories(&directories, Flush::Skipped)
            .expect("complete batch");
        directories.insert("missing".into());
        dir.barrier_directories(&directories, Flush::Skipped)
            .expect_err("a missing directory was never durable");
        dir.barrier_directories(&directories, Flush::Durable)
            .expect("a durable batch has nothing to flush");
    }
}
