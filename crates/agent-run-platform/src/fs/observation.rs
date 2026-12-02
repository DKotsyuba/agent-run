//! Descriptor-based admission and bounded positional reads of an explicit log.

use agent_run_domain::{Result, error::invalid};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    os::unix::fs::{FileExt, MetadataExt},
    path::{Component, Path, PathBuf},
};

const WINDOW: u64 = 64 * 1024;

/// Private locator carrying the pinned root and file identities. Store only an
/// opaque reference to this locator outside the worker account.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmittedLog {
    root: PathBuf,
    relative: PathBuf,
    uid: u32,
    device: u64,
    root_inode: u64,
    inode: u64,
    original_eof: u64,
}

/// Fixed refusal shared by path validation and identity mismatches.
fn unavailable() -> agent_run_domain::Error {
    invalid("process_output_unavailable")
}

impl AdmittedLog {
    /// Pin an existing worker-owned regular file under a frozen root. The
    /// caller supplies that account's reserved private paths as absolute paths.
    pub fn admit(root: &Path, path: &Path, uid: u32, reserved: &[PathBuf]) -> Result<Self> {
        let relative = if path.is_absolute() {
            path.strip_prefix(root).map_err(|_| unavailable())?
        } else {
            path
        };
        let full = root.join(relative);
        if root == Path::new("/")
            || !root.is_absolute()
            || root.components().count().saturating_add(relative.components().count()) > 64
            || root.components().chain(relative.components()).any(|component| {
                matches!(component, Component::ParentDir | Component::CurDir)
                    || matches!(component, Component::Normal(name) if
                        [".codex", ".claude", ".ssh", ".gnupg", ".aws", ".env", ".git", "auth.json", "credentials.json"].iter().any(|entry| name == *entry))
            })
            || reserved.iter().any(|path| full.starts_with(path))
        {
            return Err(unavailable());
        }
        let directory = super::Dir::open_searchable(root).map_err(|_| unavailable())?;
        let root_stat = directory.0.metadata().map_err(|_| unavailable())?;
        let file = open(&directory, relative, uid, root_stat.dev())?;
        let metadata = file.metadata().map_err(|_| unavailable())?;
        Ok(Self {
            root: root.into(),
            relative: relative.into(),
            uid,
            device: root_stat.dev(),
            root_inode: root_stat.ino(),
            inode: metadata.ino(),
            original_eof: metadata.len(),
        })
    }

    /// The absolute display path still requires launch-secret screening.
    pub fn display_path(&self) -> PathBuf {
        self.root.join(&self.relative)
    }

    /// Compare a safely admitted file to a separately observed device/inode.
    pub fn file_identity(&self) -> (u64, u64) {
        (self.device, self.inode)
    }

    /// Read the bounded owner suffix, including text present at admission.
    pub fn read_owner_suffix(&self) -> Result<LogSuffix> {
        self.read_window(0, None)
    }

    /// Read the bounded suffix after admission EOF. This discards incomplete
    /// lines at the read boundary and reports whether a full marker line was
    /// present. The caller must screen the raw text before projecting it.
    pub fn read_suffix(&self, marker_digest: Option<&str>) -> Result<LogSuffix> {
        self.read_window(self.original_eof, marker_digest)
    }

    /// Reopen the pinned inode and read a stable suffix at or above the floor.
    fn read_window(&self, floor: u64, marker_digest: Option<&str>) -> Result<LogSuffix> {
        let reopen = || {
            let directory = super::Dir::open_searchable(&self.root).map_err(|_| unavailable())?;
            let metadata = directory.0.metadata().map_err(|_| unavailable())?;
            if (metadata.dev(), metadata.ino()) != (self.device, self.root_inode) {
                return Err(unavailable());
            }
            let file = open(&directory, &self.relative, self.uid, self.device)?;
            if file.metadata().map_err(|_| unavailable())?.ino() != self.inode {
                return Err(unavailable());
            }
            Ok(file)
        };
        let file = reopen()?;
        let before = file.metadata().map_err(|_| unavailable())?;
        let eof = before.len();
        if eof < self.original_eof {
            return Err(unavailable());
        }
        let offset = floor.max(eof.saturating_sub(WINDOW - 1));
        let preceding = if offset == 0 {
            b'\n'
        } else {
            let mut byte = [0];
            file.read_exact_at(&mut byte, offset - 1)
                .map_err(|_| unavailable())?;
            byte[0]
        };
        let mut bytes = vec![0; (eof - offset) as usize];
        file.read_exact_at(&mut bytes, offset)
            .map_err(|_| unavailable())?;
        let after = reopen()?.metadata().map_err(|_| unavailable())?;
        if after.len() != eof
            || after.mtime() != before.mtime()
            || after.mtime_nsec() != before.mtime_nsec()
            || after.ctime() != before.ctime()
            || after.ctime_nsec() != before.ctime_nsec()
        {
            return Err(unavailable());
        }
        let (bytes, truncated) = if preceding == b'\n' {
            (&bytes[..], offset > floor)
        } else {
            let first = bytes.iter().position(|byte| *byte == b'\n');
            (first.map_or(&[][..], |index| &bytes[index + 1..]), true)
        };
        let text = std::str::from_utf8(bytes).map_err(|_| unavailable())?;
        if text
            .bytes()
            .any(|byte| byte.is_ascii_control() && !matches!(byte, b'\t' | b'\r' | b'\n' | 0x1b))
        {
            return Err(unavailable());
        }
        let marker_seen = marker_digest.is_some_and(|digest| {
            text.split_inclusive('\n').any(|line| {
                line.strip_suffix('\n').is_some_and(|line| {
                    let line = line.strip_suffix('\r').unwrap_or(line);
                    line.len() <= 128 && super::sha256(line.as_bytes()) == digest
                })
            })
        });
        Ok(LogSuffix {
            text: text.to_owned(),
            truncated,
            marker_seen,
        })
    }
}

/// A transient raw window. Keep this in the observing account until screened.
pub struct LogSuffix {
    pub text: String,
    pub truncated: bool,
    pub marker_seen: bool,
}

/// Open a Linux path without crossing any mounts beneath the admitted root.
/// Pin with O_PATH and validate type before opening for data access.
#[cfg(target_os = "linux")]
fn open(root: &super::Dir, path: &Path, uid: u32, device: u64) -> Result<File> {
    use std::{
        ffi::CString,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::ffi::OsStrExt,
        },
    };
    #[repr(C)]
    struct OpenHow {
        flags: u64,
        mode: u64,
        resolve: u64,
    }
    let path = CString::new(path.as_os_str().as_bytes()).map_err(|_| unavailable())?;
    let how = OpenHow {
        flags: (libc::O_PATH | libc::O_CLOEXEC) as u64,
        mode: 0,
        // RESOLVE_NO_XDEV | NO_MAGICLINKS | NO_SYMLINKS | BENEATH
        resolve: 0x01 | 0x02 | 0x04 | 0x08,
    };
    // SAFETY: path is terminated, root is live and the kernel reads one OpenHow.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            root.0.as_raw_fd(),
            path.as_ptr(),
            &how,
            std::mem::size_of_val(&how),
        )
    };
    if fd < 0 {
        return Err(unavailable());
    }
    // SAFETY: successful openat2 returned a new descriptor.
    let pinned = unsafe { File::from_raw_fd(fd as i32) };
    let metadata = pinned.metadata().map_err(|_| unavailable())?;
    if !metadata.is_file()
        || metadata.dev() != device
        || metadata.uid() != uid
        || metadata.nlink() != 1
    {
        return Err(unavailable());
    }
    // Explicit allowlist of local filesystem formats. Remote, FUSE, unusual
    // and unrecognized mounts cannot supply a log source.
    // SAFETY: fstatfs writes into the supplied struct of its expected ABI and size.
    let mut fs_info: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: pinned owns the live descriptor and fs_info is writable.
    if unsafe { libc::fstatfs(pinned.as_raw_fd(), &mut fs_info) } != 0
        || ![0xef53, 0x58465342, 0x9123683e, 0x01021994, 0x794c7630]
            .contains(&(fs_info.f_type as u64))
    {
        return Err(unavailable());
    }
    let reader =
        File::open(format!("/proc/self/fd/{}", pinned.as_raw_fd())).map_err(|_| unavailable())?;
    let actual = reader.metadata().map_err(|_| unavailable())?;
    if (actual.dev(), actual.ino(), actual.uid(), actual.nlink())
        != (device, metadata.ino(), uid, 1)
    {
        return Err(unavailable());
    }
    Ok(reader)
}

/// An unqualified filesystem traversal cannot supply output.
#[cfg(not(target_os = "linux"))]
fn open(_root: &super::Dir, _path: &Path, _uid: u32, _device: u64) -> Result<File> {
    Err(unavailable())
}
