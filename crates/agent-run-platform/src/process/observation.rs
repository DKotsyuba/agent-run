//! Bounded native process observation for the owner view.

use super::{Identity, inspect};
use std::io;

/// Native page with separate evidence for scan limits and failed inspections.
#[derive(Default)]
pub struct ProcessPage {
    pub identities: Vec<Identity>,
    pub complete: bool,
    pub truncated: bool,
}

/// Read one rotating PID page. A failed stat marks the page incomplete.
pub fn page(after: &mut i32) -> io::Result<ProcessPage> {
    let (ids, fits) = candidate_pids(*after)?;
    let mut page = ProcessPage {
        identities: Vec::new(),
        complete: fits,
        truncated: !fits,
    };
    for pid in ids {
        *after = pid;
        match inspect(pid) {
            Ok(identity) => page.identities.push(identity),
            Err(_) => page.complete = false,
        }
    }
    Ok(page)
}
const PAGE_LIMIT: usize = 4096;

/// Select the earliest cyclic PIDs without accumulating an unbounded host list.
#[cfg(target_os = "linux")]
fn candidate_pids(after: i32) -> io::Result<(Vec<i32>, bool)> {
    let mut selected = std::collections::BinaryHeap::new();
    let mut count = 0usize;
    for entry in std::fs::read_dir("/proc")? {
        let Some(pid) = super::safe_process_id(&entry?.file_name()) else {
            continue;
        };
        count = count.saturating_add(1);
        selected.push((pid <= after, pid));
        if selected.len() > PAGE_LIMIT {
            selected.pop();
        }
    }
    Ok((
        selected
            .into_sorted_vec()
            .into_iter()
            .map(|(_, pid)| pid)
            .collect(),
        count <= PAGE_LIMIT,
    ))
}

/// Select a rotating window from native Darwin process records.
#[cfg(target_os = "macos")]
fn candidate_pids(after: i32) -> io::Result<(Vec<i32>, bool)> {
    let mut ids = super::sysctl_process_ids()?;
    ids.sort_unstable();
    ids.dedup();
    let start = ids.partition_point(|pid| *pid <= after);
    Ok((
        ids.iter()
            .copied()
            .cycle()
            .skip(start)
            .take(ids.len().min(PAGE_LIMIT))
            .collect(),
        ids.len() <= PAGE_LIMIT,
    ))
}

/// Kernel state and cumulative resources from one verified incarnation.
pub struct Metrics {
    pub state: &'static str,
    pub cpu_seconds: f64,
    pub rss_bytes: u64,
}

/// Read native Linux stat counters and compare the start token in that record.
#[cfg(target_os = "linux")]
pub fn metrics(identity: &Identity) -> Option<Metrics> {
    let stat = super::read_proc_stat(identity.pid).ok()?;
    let p = super::stat_fields(&stat).ok()?;
    let number = |i| {
        std::str::from_utf8(p.get(i).copied()?)
            .ok()?
            .parse::<u64>()
            .ok()
    };
    let clock = super::boot_clock().ok()?;
    if identity.token != format!("linux:{}:{}", clock.boot_id, number(19)?) {
        return None;
    }
    // SAFETY: sysconf reads a fixed kernel constant.
    let page_size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    Some(Metrics {
        state: match *p.first()? {
            b"R" => "running",
            b"S" | b"D" | b"I" => "sleeping",
            b"T" | b"t" => "stopped",
            b"Z" | b"X" => "zombie",
            _ => "unknown",
        },
        cpu_seconds: number(11)?.checked_add(number(12)?)? as f64 / clock.hz,
        rss_bytes: number(21)?.checked_mul(page_size)?,
    })
}

/// Read task counters between start-token checks on macOS.
#[cfg(target_os = "macos")]
pub fn metrics(identity: &Identity) -> Option<Metrics> {
    let before = inspect(identity.pid).ok()?;
    if before.token != identity.token {
        return None;
    }
    // SAFETY: zero-initialized C records contain only numeric fields.
    let mut info: libc::proc_taskallinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as i32;
    // SAFETY: the initialized writable record is exactly size bytes.
    let actual = unsafe {
        libc::proc_pidinfo(
            identity.pid,
            libc::PROC_PIDTASKALLINFO,
            0,
            (&mut info as *mut libc::proc_taskallinfo).cast(),
            size,
        )
    };
    if actual != size || inspect(identity.pid).ok()?.token != identity.token {
        return None;
    }
    Some(Metrics {
        state: match info.pbsd.pbi_status {
            2 => "running",
            3 => "sleeping",
            4 => "stopped",
            5 => "zombie",
            _ => "unknown",
        },
        cpu_seconds: info
            .ptinfo
            .pti_total_user
            .saturating_add(info.ptinfo.pti_total_system) as f64
            / 1e9,
        rss_bytes: info.ptinfo.pti_resident_size,
    })
}

/// Observe an fd binding without opening the proc link for bytes. The target
/// still requires independent safe path admission and a post-read recheck.
#[cfg(target_os = "linux")]
pub fn stream_file(identity: &Identity, fd: u8) -> Option<(std::path::PathBuf, (u64, u64))> {
    use std::os::unix::fs::MetadataExt;
    if !matches!(fd, 1 | 2) || inspect(identity.pid).ok()?.token != identity.token {
        return None;
    }
    let link = format!("/proc/{}/fd/{fd}", identity.pid);
    let path = std::fs::read_link(&link).ok()?;
    if !path.is_absolute() {
        return None;
    }
    let stat = std::fs::metadata(link).ok()?;
    if !stat.is_file() || stat.nlink() != 1 || inspect(identity.pid).ok()?.token != identity.token {
        return None;
    }
    Some((path, (stat.dev(), stat.ino())))
}
