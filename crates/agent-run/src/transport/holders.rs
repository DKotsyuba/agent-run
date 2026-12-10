//! Names the processes that keep a broker bind lock or socket busy.
//!
//! A refused startup that only says "already in use" cannot distinguish a live
//! broker from a surviving child that inherited a terminated broker's lock.
//! The scan is best effort, read-only and bounded: it inspects only
//! descriptors the caller may read and reports at most [`MAX_HOLDERS`] names.

use std::{os::fd::RawFd, path::Path};

/// Most holders named in one message.
const MAX_HOLDERS: usize = 4;

/// One process holding an open descriptor on the inspected object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Holder {
    /// Process id of the holder.
    pub pid: u32,
    /// Kernel command name (`comm`), sanitized and bounded.
    pub command: String,
}

/// Renders `holders` as ` (held by pid N (cmd), ...)`; empty when none is known.
pub(crate) fn describe(holders: &[Holder]) -> String {
    if holders.is_empty() {
        return String::new();
    }
    let named: Vec<String> = holders
        .iter()
        .take(MAX_HOLDERS)
        .map(|holder| format!("pid {} ({})", holder.pid, holder.command))
        .collect();
    let more = holders.len().saturating_sub(MAX_HOLDERS);
    let suffix = if more > 0 {
        format!(" and {more} more")
    } else {
        String::new()
    };
    format!(" (held by {}{suffix})", named.join(", "))
}

/// Holders of the regular file identified by `(dev, ino)`, other than this
/// process's own descriptor `own_fd`. Empty off Linux or when `/proc` is unreadable.
pub(crate) fn file_holders(dev: u64, ino: u64, own_fd: Option<RawFd>) -> Vec<Holder> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        scan(own_fd, |fd_path| {
            std::fs::metadata(fd_path).is_ok_and(|meta| meta.dev() == dev && meta.ino() == ino)
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (dev, ino, own_fd);
        Vec::new()
    }
}

/// Holders of a listening or connected socket bound to `path`.
pub(crate) fn socket_holders(path: &Path) -> Vec<Holder> {
    #[cfg(target_os = "linux")]
    {
        let wanted = socket_inodes(path);
        if wanted.is_empty() {
            return Vec::new();
        }
        scan(None, |fd_path| {
            std::fs::read_link(fd_path)
                .ok()
                .and_then(|target| socket_inode_of(&target.to_string_lossy()))
                .is_some_and(|inode| wanted.contains(&inode))
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        Vec::new()
    }
}

/// Parses `socket:[1234]`.
#[cfg(target_os = "linux")]
fn socket_inode_of(link: &str) -> Option<u64> {
    link.strip_prefix("socket:[")?
        .strip_suffix(']')?
        .parse()
        .ok()
}

/// Kernel inode numbers of every unix socket bound to `path`.
#[cfg(target_os = "linux")]
fn socket_inodes(path: &Path) -> Vec<u64> {
    let Ok(table) = std::fs::read_to_string("/proc/net/unix") else {
        return Vec::new();
    };
    let wanted = path.to_string_lossy();
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            // Num RefCount Protocol Flags Type St Inode Path
            let fields: Vec<&str> = line.split_whitespace().collect();
            (fields.len() >= 8 && fields[7] == wanted).then(|| fields[6].parse().ok())?
        })
        .collect()
}

/// Walks `/proc/<pid>/fd` and collects each process with a matching descriptor.
#[cfg(target_os = "linux")]
fn scan(own_fd: Option<RawFd>, matches: impl Fn(&Path) -> bool) -> Vec<Holder> {
    let own = std::process::id();
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    let mut holders = Vec::new();
    for entry in processes.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|n| n.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(fds) = std::fs::read_dir(entry.path().join("fd")) else {
            continue;
        };
        let held = fds.flatten().any(|fd| {
            let number = fd
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<RawFd>().ok());
            !(pid == own && number == own_fd && own_fd.is_some()) && matches(&fd.path())
        });
        if held {
            holders.push(Holder {
                pid,
                command: command_name(pid),
            });
        }
    }
    holders.sort_by_key(|holder| holder.pid);
    holders
}

/// The sanitized kernel command name of `pid`.
#[cfg(target_os = "linux")]
fn command_name(pid: u32) -> String {
    let raw = std::fs::read_to_string(format!("/proc/{pid}/comm")).unwrap_or_default();
    let clean: String = raw
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(32)
        .collect();
    if clean.is_empty() {
        "unknown".into()
    } else {
        clean
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::{fd::AsRawFd, unix::fs::MetadataExt};

    /// The description names pids, bounds the list and stays empty without holders.
    #[test]
    fn describe_is_bounded() {
        assert_eq!(describe(&[]), "");
        let holders: Vec<Holder> = (1..=6)
            .map(|pid| Holder {
                pid,
                command: "x".into(),
            })
            .collect();
        assert_eq!(
            describe(&holders),
            " (held by pid 1 (x), pid 2 (x), pid 3 (x), pid 4 (x) and 2 more)"
        );
    }

    /// A second descriptor of this process is found; the caller's own is skipped.
    #[test]
    fn file_holder_scan_skips_the_callers_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let first = std::fs::File::create(&path).unwrap();
        let meta = first.metadata().unwrap();
        assert!(file_holders(meta.dev(), meta.ino(), Some(first.as_raw_fd())).is_empty());
        let _second = std::fs::File::open(&path).unwrap();
        let found = file_holders(meta.dev(), meta.ino(), Some(first.as_raw_fd()));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].pid, std::process::id());
    }

    /// A bound socket is attributed to the process holding its listener.
    #[test]
    fn socket_holder_scan_finds_the_listener() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let found = socket_holders(&path);
        assert!(found.iter().any(|holder| holder.pid == std::process::id()));
    }
}
