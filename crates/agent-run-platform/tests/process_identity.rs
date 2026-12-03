//! Process birth identity parity with Python `tests/test_process_identity.py`,
//! including a differential check against psutil itself.
use agent_run_platform::process::{self, ProcessState};
use std::{
    process::Command,
    time::{Duration, Instant},
};

/// Mirrors `tests/test_process_identity.py::ProcessIdentityTests::test_observations_distinguish_proof_states`.
#[test]
fn current_process_birth_is_observed_and_reuse_is_distinct() {
    let identity = process::inspect(std::process::id() as i32).unwrap();
    assert_eq!(
        process::observe(
            Some(identity.pid),
            Some(&identity.token),
            Some(identity.birth)
        ),
        ProcessState::Alive
    );
    let wrong = if cfg!(target_os = "linux") {
        "linux:wrong:0"
    } else {
        "darwin:0:0"
    };
    assert_eq!(
        process::observe(Some(identity.pid), Some(wrong), Some(identity.birth)),
        ProcessState::Reused
    );
}
#[test]
fn missing_or_unproven_identity_is_not_automatically_death() {
    assert_eq!(process::observe(None, None, None), ProcessState::NotStarted);
    assert_eq!(
        process::observe(Some(std::process::id() as i32), None, None),
        ProcessState::Unknown
    );
    assert_eq!(process::observe(Some(0), None, None), ProcessState::Unknown);
}

// A missing OS PID is affirmative death evidence even when an old row has no
// birth-time proof; this is distinct from an unsafe/unavailable PID probe.
#[test]
fn missing_pid_without_birth_is_a_dead_verdict() {
    assert_eq!(
        process::observe(Some(i32::MAX), None, None),
        ProcessState::Dead
    );
}

#[test]
fn native_process_enumeration_includes_this_process() {
    let self_pid = std::process::id() as i32;
    assert!(
        process::processes()
            .expect("native process enumeration")
            .iter()
            .any(|identity| identity.pid == self_pid)
    );
}

#[test]
fn a_legacy_float_birth_is_compared_exactly_like_python() {
    // Python rows store only psutil's create_time float and compare it with `==`.
    let identity = process::inspect(std::process::id() as i32).unwrap();
    assert_eq!(
        process::observe(Some(identity.pid), None, Some(identity.birth)),
        ProcessState::Alive
    );
    let neighbour = f64::from_bits(identity.birth.to_bits() + 1);
    assert_eq!(
        process::observe(Some(identity.pid), None, Some(neighbour)),
        ProcessState::Reused
    );
}

/// Mirrors `tests/test_process_identity.py::ProcessIdentityTests::test_root_owned_real_child_has_stable_birth_identity`.
#[test]
fn an_exited_child_is_dead_before_and_after_reaping() {
    let mut child = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let identity = process::inspect(child.id() as i32).unwrap();
    let observe = || {
        process::observe(
            Some(identity.pid),
            Some(&identity.token),
            Some(identity.birth),
        )
    };
    assert_eq!(observe(), ProcessState::Alive);
    child.kill().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while observe() == ProcessState::Alive && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    // An unreaped zombie has already exited; its PID cannot be reused yet.
    assert_eq!(observe(), ProcessState::Dead);
    child.wait().unwrap();
    assert_eq!(observe(), ProcessState::Dead);
}

/// A missing old leader cannot grant ownership of a later group's live member.
#[cfg(target_os = "linux")]
#[test]
fn missing_old_leader_does_not_adopt_unverified_group_member() {
    use std::os::unix::process::CommandExt;

    struct OwnedChild(std::process::Child);
    impl Drop for OwnedChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let mut leader = OwnedChild(
        Command::new("/bin/sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .unwrap(),
    );
    let leader_pid = leader.0.id() as i32;
    let helper = OwnedChild(
        Command::new("/bin/sleep")
            .arg("60")
            .process_group(leader_pid)
            .spawn()
            .unwrap(),
    );
    let helper_pid = helper.0.id() as i32;
    assert_eq!(process::inspect(helper_pid).unwrap().group, leader_pid);

    let mut old_identity = process::inspect(leader_pid).unwrap();
    old_identity.token = "linux:00000000-0000-0000-0000-000000000000:1".into();
    leader.0.kill().unwrap();
    leader.0.wait().unwrap();

    let mut owner = process::OwnedProcess::adopt(old_identity);
    owner.refresh();
    let captured = owner
        .snapshot()
        .unwrap()
        .members
        .iter()
        .any(|member| member.pid == helper_pid);
    let signal_permitted = owner.signal_descendants(0);
    assert!(!owner.gone(), "a live group cannot be confirmed gone");
    assert!(
        !captured,
        "a group member with unverified ownership was captured"
    );
    assert!(
        !signal_permitted,
        "a signal was allowed to an unverified member"
    );
}

/// A coordinator admitted through its launcher remains observable after reparenting.
#[cfg(target_os = "linux")]
#[test]
fn process_watch_survives_detach_and_observes_exit() {
    use process::watch::{self, Observation};
    use std::{
        io::{BufRead, BufReader, Write},
        process::Stdio,
    };
    let temp = tempfile::tempdir().unwrap();
    let release = temp.path().join("release");
    assert!(
        Command::new("mkfifo")
            .arg(&release)
            .status()
            .unwrap()
            .success()
    );
    let mut launcher = Command::new("/bin/sh")
        .args([
            "-c",
            "/bin/cat \"$1\" >/dev/null & echo $!; read -r stop",
            "watch-launcher",
        ])
        .arg(&release)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut pid = String::new();
    BufReader::new(launcher.stdout.take().unwrap())
        .read_line(&mut pid)
        .unwrap();
    let pid = pid.trim().parse::<i32>().unwrap();
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let root = process::inspect(launcher.id() as i32).unwrap();
    let watch = watch::admit(&root, pid, uid, None).unwrap();
    let fd = watch::ExitFd::open(&watch).ok();
    assert_eq!(watch::poll(&watch), Observation::Live);
    let this_test = process::inspect(std::process::id() as i32).unwrap();
    assert!(watch::admit(&root, this_test.pid, uid, None).is_err());
    assert!(watch::admit(&root, pid, uid ^ 1, None).is_err());
    assert!(watch::admit(&root, pid, uid, Some("wrong")).is_err());
    let mut reused = watch.clone();
    reused.start_token.push('0');
    assert_eq!(watch::poll(&reused), Observation::Exited);
    let mut boot = watch.clone();
    boot.boot_id.push('0');
    assert_eq!(watch::poll(&boot), Observation::HostReboot);
    launcher.stdin.take().unwrap().write_all(b"exit\n").unwrap();
    launcher.wait().unwrap();
    assert!(watch::admit(&root, pid, uid, None).is_err());
    assert_eq!(watch::poll(&watch), Observation::Live);
    std::fs::write(&release, "complete\n").unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    while watch::poll(&watch) != Observation::Exited && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(watch::poll(&watch), Observation::Exited);
    if let Some(fd) = fd {
        assert!(fd.exited().unwrap());
    }
}

/// File admission pins identity, reads only appended text and refuses aliases.
#[cfg(target_os = "linux")]
#[test]
fn process_watch_log_is_positional_and_inode_fenced() {
    use agent_run_platform::fs::{observation::AdmittedLog, sha256};
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pipeline.log");
    std::fs::write(&file, "old\n").unwrap();
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let log = AdmittedLog::admit(dir.path(), &file, uid, &[]).unwrap();
    let mut writer = std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap();
    use std::io::{Seek, Write};
    writer.write_all(b"done\n").unwrap();
    let before = writer.stream_position().unwrap();
    let suffix = log.read_suffix(Some(&sha256(b"done"))).unwrap();
    assert_eq!(suffix.text, "done\n");
    assert!(suffix.marker_seen);
    let owner = log.read_owner_suffix().unwrap();
    assert_eq!(owner.text, "old\ndone\n");
    assert!(!owner.truncated);
    assert_eq!(writer.stream_position().unwrap(), before);
    let alias = dir.path().join("hard-link");
    std::fs::hard_link(&file, &alias).unwrap();
    assert!(log.read_suffix(None).is_err());
    std::fs::remove_file(alias).unwrap();
    let symlink = dir.path().join("symbolic-link");
    std::os::unix::fs::symlink(&file, &symlink).unwrap();
    assert!(AdmittedLog::admit(dir.path(), &symlink, uid, &[]).is_err());
    let magic = dir.path().join("magic-link");
    use std::os::fd::AsRawFd;
    std::os::unix::fs::symlink(format!("/proc/self/fd/{}", writer.as_raw_fd()), &magic).unwrap();
    assert!(AdmittedLog::admit(dir.path(), &magic, uid, &[]).is_err());
    writer.write_all(b"binary:\x01\n").unwrap();
    assert!(log.read_owner_suffix().is_err());
    std::fs::rename(&file, dir.path().join("rotated")).unwrap();
    std::fs::write(&file, "replacement\n").unwrap();
    assert!(log.read_suffix(None).is_err());
}
