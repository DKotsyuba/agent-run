//! Observation-only process watches. A watch owns neither signals nor wait status.

use super::{Identity, inspect};
use serde::{Deserialize, Serialize};
use std::io;

const MAX_ANCESTORS: usize = 64;

/// Durable native identity. No executable, arguments or environment are retained.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchIdentity {
    pub pid: i32,
    pub uid: u32,
    pub boot_id: String,
    pub namespace_inode: u64,
    pub start_token: String,
    pub started_at_ms: u64,
}

/// Results of a fresh kernel observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Observation {
    Live,
    Exited,
    HostReboot,
    Unavailable,
}

/// Admission errors used to keep stale identity distinct from missing evidence.
#[derive(Debug)]
pub enum AdmissionError {
    Stale,
    Unavailable(io::Error),
}

impl From<io::Error> for AdmissionError {
    /// Preserve the kernel error for diagnostics within the observer.
    fn from(error: io::Error) -> Self {
        Self::Unavailable(error)
    }
}

/// Refuse incomplete or ambiguous kernel evidence.
fn unavailable() -> io::Error {
    io::Error::other("observation_unavailable")
}

/// Admit a local same-account PID while its identity and ancestry are visible.
/// Both ancestry traversals must agree and terminate at the exact harness.
pub fn admit(
    harness: &Identity,
    pid: i32,
    uid: u32,
    expected_token: Option<&str>,
) -> Result<WatchIdentity, AdmissionError> {
    let identity = inspect(pid)?;
    if identity.zombie || expected_token.is_some_and(|token| token != identity.token) {
        return Err(AdmissionError::Stale);
    }
    let before = ancestry(harness, &identity)?;
    let watch = capture(&identity)?;
    let after = ancestry(harness, &identity)?;
    if before != after || watch.uid != uid || poll(&watch) != Observation::Live {
        return Err(unavailable().into());
    }
    Ok(watch)
}

/// Admit a supervisor-captured member after exact harness and target
/// revalidation. The caller must prove this capture belongs to that attempt.
pub fn admit_captured(
    harness: &Identity,
    captured: &Identity,
    uid: u32,
    expected_token: Option<&str>,
) -> Result<WatchIdentity, AdmissionError> {
    if expected_token.is_some_and(|token| token != captured.token) {
        return Err(AdmissionError::Stale);
    }
    let root = inspect(harness.pid)?;
    if root.zombie || root.token != harness.token || captured.pid == harness.pid {
        return Err(unavailable().into());
    }
    let identity = capture(captured)?;
    if identity.uid != uid || poll(&identity) != Observation::Live {
        return Err(unavailable().into());
    }
    Ok(identity)
}

/// Verify each link and collect its start token so reuse or reparenting fails closed.
fn ancestry(harness: &Identity, target: &Identity) -> io::Result<Vec<String>> {
    let mut next = target.pid;
    let mut chain = Vec::new();
    for _ in 0..MAX_ANCESTORS {
        let current = inspect(next)?;
        if current.zombie || (chain.is_empty() && current.token != target.token) {
            break;
        }
        if current.pid == harness.pid {
            if !chain.is_empty() && current.token == harness.token {
                return Ok(chain);
            }
            break;
        }
        chain.push(current.token);
        next = current.ppid;
    }
    Err(unavailable())
}

/// Capture the exact incarnation and validate Linux namespace and effective UID.
#[cfg(target_os = "linux")]
pub fn capture(identity: &Identity) -> io::Result<WatchIdentity> {
    let incarnation = super::kernel_incarnation(identity)?;
    Ok(WatchIdentity {
        pid: identity.pid,
        uid: incarnation.uid,
        boot_id: incarnation.boot_id,
        namespace_inode: incarnation.pid_namespace_inode,
        start_token: identity.token.clone(),
        started_at_ms: (identity.birth * 1000.0).round() as u64,
    })
}

/// Return the verified boot scope of the observer.
#[cfg(target_os = "linux")]
fn boot_id() -> io::Result<String> {
    Ok(super::boot_clock()?.boot_id.clone())
}

/// Capture macOS identity and effective UID using the kernel BSD record.
#[cfg(target_os = "macos")]
pub fn capture(identity: &Identity) -> io::Result<WatchIdentity> {
    // SAFETY: proc_bsdinfo is plain data and the call fills at most one record.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as libc::c_int;
    // SAFETY: the live writable buffer is exactly the supplied size.
    let count = unsafe {
        libc::proc_pidinfo(
            identity.pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if count != size
        || format!("darwin:{}:{}", info.pbi_start_tvsec, info.pbi_start_tvusec) != identity.token
        || info.pbi_status == 5
    {
        return Err(unavailable());
    }
    Ok(WatchIdentity {
        pid: identity.pid,
        uid: info.pbi_uid,
        boot_id: boot_id()?,
        namespace_inode: 0,
        start_token: identity.token.clone(),
        started_at_ms: info.pbi_start_tvsec.saturating_mul(1000) + info.pbi_start_tvusec / 1000,
    })
}

/// Obtain a kernel-issued UUID that changes with each macOS boot.
#[cfg(target_os = "macos")]
fn boot_id() -> io::Result<String> {
    let mut bytes = [0u8; 64];
    let mut len = bytes.len();
    // SAFETY: fixed NUL-terminated name, writable length and buffer, no input buffer.
    let result = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            bytes.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    let value = std::ffi::CStr::from_bytes_until_nul(&bytes).map_err(|_| unavailable())?;
    uuid::Uuid::parse_str(value.to_str().map_err(|_| unavailable())?)
        .map(|uuid| uuid.to_string())
        .map_err(|_| unavailable())
}

/// Poll the exact stored identity. Procfs ENOENT alone can mean hidden.
pub fn poll(watch: &WatchIdentity) -> Observation {
    if watch.pid <= 1 {
        return Observation::Unavailable;
    }
    match boot_id() {
        Ok(boot) if boot != watch.boot_id => return Observation::HostReboot,
        Ok(_) => {}
        Err(_) => return Observation::Unavailable,
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        if !std::fs::metadata("/proc/self/ns/pid").is_ok_and(|ns| ns.ino() == watch.namespace_inode)
        {
            return Observation::Unavailable;
        }
    }
    match inspect(watch.pid) {
        Ok(current) if current.token != watch.start_token || current.zombie => Observation::Exited,
        Ok(current) if capture(&current).is_ok_and(|current| current == *watch) => {
            Observation::Live
        }
        Err(error)
            if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ESRCH))
                && pid_absent(watch.pid) =>
        {
            Observation::Exited
        }
        _ => Observation::Unavailable,
    }
}

/// Confirm kernel absence without delivering any signal.
fn pid_absent(pid: i32) -> bool {
    // SAFETY: pid is a validated positive PID. Signal zero only checks existence.
    let missing = unsafe { libc::kill(pid, 0) == -1 };
    missing && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

/// Own a Linux pidfd acquired between two successful exact identity checks.
#[cfg(target_os = "linux")]
pub struct ExitFd(std::os::fd::OwnedFd);

#[cfg(target_os = "linux")]
impl ExitFd {
    /// Acquire a descriptor for the verified incarnation; callers can poll on error.
    pub fn open(watch: &WatchIdentity) -> io::Result<Self> {
        use std::os::fd::FromRawFd;
        if poll(watch) != Observation::Live {
            return Err(unavailable());
        }
        // SAFETY: pidfd_open takes only a positive PID and zero flags.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, watch.pid, 0u32) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: a successful syscall returned a newly owned descriptor.
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd as i32) };
        if poll(watch) != Observation::Live {
            return Err(unavailable());
        }
        Ok(Self(fd))
    }

    /// Check readiness without reaping or blocking.
    pub fn exited(&self) -> io::Result<bool> {
        use std::os::fd::AsRawFd;
        let mut event = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: event points to one initialized writable pollfd; timeout is zero.
        let result = unsafe { libc::poll(&mut event, 1, 0) };
        if result < 0 || event.revents & (libc::POLLERR | libc::POLLNVAL) != 0 {
            return Err(unavailable());
        }
        Ok(event.revents & (libc::POLLIN | libc::POLLHUP) != 0)
    }
}
