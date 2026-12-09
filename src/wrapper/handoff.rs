//! Transfer the wrapper request to the running server's executable.
use super::{RetireOutcome, retired, try_retire};
use std::collections::{HashMap, HashSet};
#[cfg(target_os = "linux")]
use std::fs::File;
#[cfg(target_os = "macos")]
use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

#[cfg(target_os = "macos")]
mod watchdog;

/// Exit code when an older server predates a flag in this request and cannot safely be waited on
/// and retired (for example, a supervised server or a self-deadlocking nested call). Matches BSD
/// `EX_PROTOCOL` (76), distinct from `64` (`EX_USAGE`), `70` (`EX_SOFTWARE`), and `75`
/// (`EX_TEMPFAIL`).
pub(crate) const EXIT_SERVER_TOO_OLD: i32 = 76;

/// Poll interval while waiting for a busy older server to go idle so it can be replaced.
const SKEW_WAIT_POLL: Duration = Duration::from_millis(50);

/// Maximum frequency for repeating the waiting notice while waiting for an older server to go idle.
const SKEW_WAIT_REMIND: Duration = Duration::from_secs(60);

/// First release whose server answers `SHUTDOWN_IF_IDLE` (commit `43eab91d`, tag `v0.2.0`).
const SHUTDOWN_IF_IDLE_MIN_VERSION: &str = "0.2.0";

/// Returns `true` when `server_version` parses as a semver older than `0.2.0`, the first release
/// that answers `SHUTDOWN_IF_IDLE`. Unknown or unparsable versions return `false` so the wrapper
/// still probes and keeps waiting on a slow reply instead of refusing on guesswork.
pub(crate) fn server_predates_shutdown_if_idle(server_version: &str) -> bool {
    let min = crate::identity::parse_version(SHUTDOWN_IF_IDLE_MIN_VERSION)
        .expect("SHUTDOWN_IF_IDLE_MIN_VERSION must be valid semver");
    crate::identity::parse_version(server_version).is_some_and(|sv| sv < min)
}

/// Minimum server version required by a task-wrapper flag in the current request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MinServerVersion {
    pub(crate) flag: &'static str,
    pub(crate) version: &'static str,
}

/// Returns `required` when `server_version` is older than `required.version` (or unparsable).
/// When `required` is `None`, returns `None` even for an unparsable `server_version`, so ordinary
/// hand-off continues for requests that use no newer flags.
pub(crate) fn incompatible_flag(
    required: Option<MinServerVersion>,
    server_version: &str,
) -> Option<MinServerVersion> {
    let req = required?;
    let min_parsed = crate::identity::parse_version(req.version)
        .expect("task flag minimum versions must be valid semver");
    let too_old = match crate::identity::parse_version(server_version) {
        Some(sv) => sv < min_parsed,
        None => true,
    };
    too_old.then_some(req)
}

fn skew_message(pid: i32, old_ver: &str, flag: &str, min_ver: &str, refusing: bool) -> String {
    let shown_ver = if old_ver.is_empty() {
        "unknown"
    } else {
        old_ver
    };
    let action = if refusing {
        "refusing"
    } else {
        "waiting for it to go idle to replace it"
    };
    format!(
        "nicely: server {pid} is {shown_ver}, older than this request needs ({flag} ≥ {min_ver}); {action}"
    )
}

#[derive(serde::Deserialize)]
struct WatchLine {
    snapshot: Option<WatchSnapshot>,
}

#[derive(serde::Deserialize)]
struct WatchSnapshot {
    #[serde(default)]
    supervised: bool,
    #[serde(default)]
    running: Vec<WatchTask>,
}

#[derive(serde::Deserialize)]
struct WatchTask {
    pid: Option<i32>,
    pgid: Option<i32>,
}

/// Pure self-deadlock check against a `pid -> (ppid, pgid)` table: true if `my_pid` is a
/// descendant of (or shares a process group with) `server_pid` or any task currently running on
/// that server, so waiting for the server to go idle would wait on ourselves.
pub(crate) fn is_ancestor_or_same_pgrp(
    my_pid: i32,
    server_pid: i32,
    running_tasks: &[(Option<i32>, Option<i32>)],
    table: &HashMap<i32, (i32, i32)>,
) -> bool {
    if crate::is_served_by_parent(my_pid, server_pid, table) {
        return true;
    }
    let mut my_chain = HashSet::new();
    let mut my_pgids = HashSet::new();
    let mut cur = my_pid;
    while cur > 0 && my_chain.insert(cur) {
        let Some(&(ppid, pgid)) = table.get(&cur) else {
            break;
        };
        if pgid > 0 {
            my_pgids.insert(pgid);
        }
        cur = ppid;
    }
    for &(tpid, tpgid) in running_tasks {
        if let Some(pid) = tpid
            && (pid == my_pid
                || my_chain.contains(&pid)
                || crate::is_served_by_parent(my_pid, pid, table))
        {
            return true;
        }
        if let Some(pgid) = tpgid
            && pgid > 0
            && (my_chain.contains(&pgid) || my_pgids.contains(&pgid))
        {
            return true;
        }
    }
    false
}

fn has_nicely_ancestor(my_pid: i32) -> bool {
    let mut pid = my_pid;
    let mut seen = HashSet::new();
    while pid > 1 && seen.insert(pid) {
        let Some((ppid, _)) = crate::parent_and_name(pid) else {
            break;
        };
        if ppid <= 1 {
            break;
        }
        if let Some((_, name)) = crate::parent_and_name(ppid)
            && name.contains("nicely")
        {
            return true;
        }
        pid = ppid;
    }
    false
}

fn status_has_granted_leases(line: &str) -> bool {
    line.split_whitespace().any(|tok| {
        tok.strip_prefix("granted_leases=")
            .and_then(|v| v.parse::<usize>().ok())
            .is_some_and(|n| n > 0)
    })
}

fn server_has_granted_leases(sock: &Path) -> bool {
    let Ok(mut s) = UnixStream::connect(sock) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
    if writeln!(s, "STATUS").is_err() {
        return false;
    }
    let mut line = String::new();
    if BufReader::new(s).read_line(&mut line).unwrap_or(0) == 0 {
        return false;
    }
    status_has_granted_leases(&line)
}

/// Checks whether waiting for the busy server on `sock` to go idle would hang forever: either the
/// server is supervised, or this process runs inside one of its active tasks or `nicely run`
/// leases.
fn waiting_is_unsafe(sock: &Path, server_pid: i32) -> bool {
    let my_pid = std::process::id() as i32;
    let full = crate::runtime::sampler::full_proc_table();
    let table: HashMap<i32, (i32, i32)> = full
        .values()
        .map(|e| (e.key.pid, (e.ppid, e.pgid)))
        .collect();

    let mut running_tasks = Vec::new();
    if let Ok(mut s) = UnixStream::connect(sock) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        if writeln!(s, "WATCH").is_ok() {
            let mut line = String::new();
            if BufReader::new(s).read_line(&mut line).unwrap_or(0) > 0
                && let Ok(WatchLine {
                    snapshot: Some(snap),
                }) = serde_json::from_str(&line)
            {
                if snap.supervised {
                    return true;
                }
                running_tasks = snap.running.into_iter().map(|t| (t.pid, t.pgid)).collect();
            }
        }
    }

    if is_ancestor_or_same_pgrp(my_pid, server_pid, &running_tasks, &table) {
        return true;
    }

    // `nicely run` leases do not set `NICELY_PARENT` and do not appear in `snap.running`, but
    // they export `NICELY_GRANTED` and hold a lease keeping the server busy.
    if std::env::var_os("NICELY_GRANTED").is_some()
        && has_nicely_ancestor(my_pid)
        && server_has_granted_leases(sock)
    {
        return true;
    }

    false
}

/// Checks whether another `nicely` binary is serving `sock` and handles version skew before the
/// wrapper connects directly.
///
/// - If no other binary serves `sock`, returns `None` so the caller connects or starts its own
///   server.
/// - If the running server supports every flag in this request, a newer wrapper tries to retire
///   an idle unsupervised server via [`try_retire`] and returns `None` if it retired. Otherwise
///   it hands the request off to the server's own binary.
/// - If the request uses a CLI flag that the running server predates (`required_ver`), it never
///   hands off. It polls [`try_retire`] until the older server retires or exits, then returns
///   `None` so the caller can start its own server. If waiting cannot end safely — because the
///   server is supervised, predates `SHUTDOWN_IF_IDLE` (the request asking an idle server to exit
///   so a newer one can replace it), or this process runs inside one of the server's active tasks
///   — it prints a notice and returns `Some(EXIT_SERVER_TOO_OLD)`.
///
/// Returns `Some(exit_code)` when the request was handed off, failed verification, or was refused.
/// The caller must exit with that code and never run ungoverned.
pub(super) fn hand_off(
    sock: &Path,
    required_ver: Option<MinServerVersion>,
    supervised: bool,
) -> Option<i32> {
    let wait_started = Instant::now();
    let mut last_announced: Option<Instant> = None;
    let mut checked_pid: Option<i32> = None;

    // shortcut: the wait loop has no deadline and does not pause compatible hand-offs, so steady
    // traffic from other wrappers can keep an older server busy and starve a waiting request.
    // Upgrade by adding a server draining state or a wait deadline if mixed-version traffic causes
    // starvation.
    loop {
        let id = other_server(sock)?;
        let Some(req) = incompatible_flag(required_ver, &id.version) else {
            let my_ver = crate::identity::current_version();
            if !supervised && crate::identity::newer(&my_ver, &id.version) && retired(sock) {
                return None;
            }
            return Some(exec_server_binary(&id));
        };

        if supervised || id.supervised || server_predates_shutdown_if_idle(&id.version) {
            eprintln!(
                "{}",
                skew_message(id.pid, &id.version, req.flag, req.version, true)
            );
            return Some(EXIT_SERVER_TOO_OLD);
        }

        match try_retire(sock) {
            RetireOutcome::Retired => return None,
            RetireOutcome::Refused => {
                eprintln!(
                    "{}",
                    skew_message(id.pid, &id.version, req.flag, req.version, true)
                );
                return Some(EXIT_SERVER_TOO_OLD);
            }
            RetireOutcome::Disconnected => {
                other_server(sock)?;
                if last_announced.unwrap_or(wait_started).elapsed() >= SKEW_WAIT_REMIND {
                    eprintln!(
                        "{}",
                        skew_message(id.pid, &id.version, req.flag, req.version, false)
                    );
                    last_announced = Some(Instant::now());
                }
                thread::sleep(SKEW_WAIT_POLL);
            }
            RetireOutcome::Busy | RetireOutcome::TimedOut => {
                if checked_pid != Some(id.pid) {
                    if waiting_is_unsafe(sock, id.pid) {
                        eprintln!(
                            "{}",
                            skew_message(id.pid, &id.version, req.flag, req.version, true)
                        );
                        return Some(EXIT_SERVER_TOO_OLD);
                    }
                    checked_pid = Some(id.pid);
                }
                if last_announced.is_none_or(|t| t.elapsed() >= SKEW_WAIT_REMIND) {
                    eprintln!(
                        "{}",
                        skew_message(id.pid, &id.version, req.flag, req.version, false)
                    );
                    last_announced = Some(Instant::now());
                }
                thread::sleep(SKEW_WAIT_POLL);
            }
        }
    }
}

/// The live server on `sock`, if it runs another executable than this one.
pub fn other_server(sock: &Path) -> Option<crate::identity::Identity> {
    if !sock.exists() {
        return None;
    }
    let id = crate::identity::live(sock)?;
    let me = std::env::current_exe()
        .and_then(|e| e.canonicalize())
        .ok()?;
    (Path::new(&id.exe) != me).then_some(id)
}

/// Replaces or supervises this request with the server's binary, marked as handed off.
/// When the server's authoritative identity includes loaded main-image `(exe_dev, exe_ino)`,
/// validates the executable without relying on it to cooperate (Linux `fexecve`; macOS suspended
/// `posix_spawn` in its own process group + `PROC_PIDREGIONPATHINFO` + `SIGTTOU`-masked
/// `tcsetpgrp` foreground handoff/restore per ADR 0001 §8).
pub fn exec_server_binary(id: &crate::identity::Identity) -> i32 {
    if let (Some(exp_dev), Some(exp_ino)) = (id.exe_dev, id.exe_ino) {
        match verified_handoff(id, exp_dev, exp_ino) {
            Ok(rc) => return rc,
            Err(msg) => {
                eprintln!(
                    "nicely: this machine's server (pid {}, nicely {}) runs {}, which failed verification: {msg}; \
                     stop that server (kill {}) or restore its binary",
                    id.pid, id.version, id.exe, id.pid
                );
                return 70;
            }
        }
    }
    let e = Command::new(&id.exe)
        .args(std::env::args_os().skip(1))
        .env("NICELY_HANDOFF", "1")
        .exec();
    eprintln!(
        "nicely: this machine's server (pid {}, nicely {}) runs {}, which can't be run: {e}; \
         stop that server (kill {}) or restore its binary",
        id.pid, id.version, id.exe, id.pid
    );
    70
}

#[cfg(target_os = "linux")]
fn verified_handoff(
    id: &crate::identity::Identity,
    exp_dev: u64,
    exp_ino: u64,
) -> Result<i32, String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    let f = File::open(&id.exe).map_err(|e| format!("open: {e}"))?;
    let meta = f.metadata().map_err(|e| format!("fstat: {e}"))?;
    if (meta.dev(), meta.ino()) != (exp_dev, exp_ino) {
        return Err(format!(
            "loaded image mismatch: expected ({exp_dev},{exp_ino}), got ({},{})",
            meta.dev(),
            meta.ino()
        ));
    }
    let mut argv_c: Vec<CString> = Vec::new();
    argv_c.push(CString::new(id.exe.as_bytes()).map_err(|e| e.to_string())?);
    for a in std::env::args_os().skip(1) {
        argv_c.push(CString::new(a.as_bytes()).map_err(|e| e.to_string())?);
    }
    let mut argv_ptrs: Vec<*const libc::c_char> = argv_c.iter().map(|s| s.as_ptr()).collect();
    argv_ptrs.push(std::ptr::null());

    let mut env_c: Vec<CString> = Vec::new();
    for (k, v) in std::env::vars_os() {
        if k == "NICELY_HANDOFF" {
            continue;
        }
        let mut kv = k.as_bytes().to_vec();
        kv.push(b'=');
        kv.extend_from_slice(v.as_bytes());
        if let Ok(cs) = CString::new(kv) {
            env_c.push(cs);
        }
    }
    env_c.push(CString::new("NICELY_HANDOFF=1").unwrap());
    let mut env_ptrs: Vec<*const libc::c_char> = env_c.iter().map(|s| s.as_ptr()).collect();
    env_ptrs.push(std::ptr::null());

    unsafe {
        libc::fexecve(f.as_raw_fd(), argv_ptrs.as_ptr(), env_ptrs.as_ptr());
    }
    Err(format!("fexecve: {}", io::Error::last_os_error()))
}

#[cfg(target_os = "macos")]
unsafe fn tcsetpgrp_masked(tty_fd: i32, pgrp: libc::pid_t) -> bool {
    let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut old: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTTOU);
        libc::sigprocmask(libc::SIG_BLOCK, &set, &mut old);
        let ok = libc::tcsetpgrp(tty_fd, pgrp) == 0;
        libc::sigprocmask(libc::SIG_SETMASK, &old, std::ptr::null_mut());
        ok
    }
}

#[cfg(target_os = "macos")]
fn verified_handoff(
    id: &crate::identity::Identity,
    exp_dev: u64,
    exp_ino: u64,
) -> Result<i32, String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    const POSIX_SPAWN_SETPGROUP: libc::c_short = 0x0002;
    const POSIX_SPAWN_START_SUSPENDED: libc::c_short = 0x0080;

    let c_exe = CString::new(id.exe.as_bytes()).map_err(|e| e.to_string())?;
    let mut argv_c: Vec<CString> = Vec::new();
    argv_c.push(c_exe.clone());
    for a in std::env::args_os().skip(1) {
        argv_c.push(CString::new(a.as_bytes()).map_err(|e| e.to_string())?);
    }
    let mut argv_ptrs: Vec<*mut libc::c_char> = argv_c
        .iter()
        .map(|s| s.as_ptr() as *mut libc::c_char)
        .collect();
    argv_ptrs.push(std::ptr::null_mut());

    let mut env_c: Vec<CString> = Vec::new();
    for (k, v) in std::env::vars_os() {
        if k == "NICELY_HANDOFF" {
            continue;
        }
        let mut kv = k.as_bytes().to_vec();
        kv.push(b'=');
        kv.extend_from_slice(v.as_bytes());
        if let Ok(cs) = CString::new(kv) {
            env_c.push(cs);
        }
    }
    env_c.push(CString::new("NICELY_HANDOFF=1").unwrap());
    let mut env_ptrs: Vec<*mut libc::c_char> = env_c
        .iter()
        .map(|s| s.as_ptr() as *mut libc::c_char)
        .collect();
    env_ptrs.push(std::ptr::null_mut());

    let mut attr: libc::posix_spawnattr_t = std::ptr::null_mut();
    if unsafe { libc::posix_spawnattr_init(&mut attr) } != 0 {
        return Err(format!(
            "posix_spawnattr_init: {}",
            io::Error::last_os_error()
        ));
    }
    let rc_flags = unsafe {
        libc::posix_spawnattr_setflags(
            &mut attr,
            POSIX_SPAWN_START_SUSPENDED | POSIX_SPAWN_SETPGROUP,
        )
    };
    let rc_pgrp = unsafe { libc::posix_spawnattr_setpgroup(&mut attr, 0) };
    if rc_flags != 0 || rc_pgrp != 0 {
        unsafe { libc::posix_spawnattr_destroy(&mut attr) };
        return Err("failed to configure posix_spawnattr".into());
    }

    let mut child_pid: libc::pid_t = 0;
    let spawn_rc = unsafe {
        libc::posix_spawn(
            &mut child_pid,
            c_exe.as_ptr(),
            std::ptr::null(),
            &attr,
            argv_ptrs.as_ptr(),
            env_ptrs.as_ptr(),
        )
    };
    unsafe { libc::posix_spawnattr_destroy(&mut attr) };
    if spawn_rc != 0 {
        return Err(format!(
            "posix_spawn: {}",
            io::Error::from_raw_os_error(spawn_rc)
        ));
    }

    // Verify loaded main executable image BEFORE executing any instruction!
    let loaded = crate::identity::loaded_image_id(child_pid);
    if loaded != Some((exp_dev, exp_ino)) {
        unsafe {
            libc::kill(child_pid, libc::SIGKILL);
            let mut st: libc::c_int = 0;
            libc::waitpid(child_pid, &mut st, 0);
        }
        return Err(format!(
            "loaded image mismatch: expected ({exp_dev},{exp_ino}), got {loaded:?}"
        ));
    }

    let _watchdog = match watchdog::Watchdog::start(child_pid) {
        Ok(watchdog) => watchdog,
        Err(error) => {
            unsafe { libc::kill(child_pid, libc::SIGKILL) };
            watchdog::reap(child_pid);
            return Err(format!("starting the handoff watchdog: {error}"));
        }
    };

    // Transfer foreground controlling terminal (if owned by caller) before resuming child.
    let tty_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tty")
        .ok();
    let tty_fd = tty_file.as_ref().map_or(-1, |f| f.as_raw_fd());
    let caller_pgrp = unsafe { libc::getpgrp() };
    let mut transferred_tty = false;
    if tty_fd >= 0 && unsafe { libc::tcgetpgrp(tty_fd) } == caller_pgrp {
        transferred_tty = unsafe { tcsetpgrp_masked(tty_fd, child_pid) };
    }

    // Forward termination signals to the child's process group.
    if let Ok(mut sigs) = signal_hook::iterator::Signals::new([
        libc::SIGINT,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGQUIT,
    ]) {
        thread::spawn(move || {
            for sig in sigs.forever() {
                unsafe { libc::kill(-child_pid, sig) };
            }
        });
    }

    // Resume the verified child.
    unsafe { libc::kill(-child_pid, libc::SIGCONT) };

    let restore_tty = |transferred: bool, fd: i32, cpid: libc::pid_t, caller: libc::pid_t| {
        if transferred && fd >= 0 && unsafe { libc::tcgetpgrp(fd) } == cpid {
            let _ = unsafe { tcsetpgrp_masked(fd, caller) };
        }
    };

    loop {
        let mut st: libc::c_int = 0;
        let w = unsafe { libc::waitpid(child_pid, &mut st, libc::WUNTRACED) };
        if w < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            restore_tty(transferred_tty, tty_fd, child_pid, caller_pgrp);
            return Ok(1);
        }
        if libc::WIFSTOPPED(st) {
            restore_tty(transferred_tty, tty_fd, child_pid, caller_pgrp);
            // Mirror stop to the parent shell; wait until shell resumes us with SIGCONT.
            unsafe { libc::raise(libc::SIGSTOP) };
            // On resume: recheck foreground ownership before transferring back to child.
            if transferred_tty && tty_fd >= 0 && unsafe { libc::tcgetpgrp(tty_fd) } == caller_pgrp {
                let _ = unsafe { tcsetpgrp_masked(tty_fd, child_pid) };
            }
            unsafe { libc::kill(-child_pid, libc::SIGCONT) };
            continue;
        }
        restore_tty(transferred_tty, tty_fd, child_pid, caller_pgrp);
        if libc::WIFEXITED(st) {
            return Ok(libc::WEXITSTATUS(st));
        }
        if libc::WIFSIGNALED(st) {
            return Ok(128 + libc::WTERMSIG(st));
        }
        return Ok(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use clap::Parser;

    fn required(args: &[&str]) -> Option<MinServerVersion> {
        super::super::TaskOptions::try_parse_from(args)
            .unwrap()
            .required_server_version()
    }

    fn min(flag: &'static str, version: &'static str) -> Option<MinServerVersion> {
        Some(MinServerVersion { flag, version })
    }

    #[test]
    fn required_server_version_maps_each_flag_and_picks_highest() {
        // Compatible requests using only v0.8.0 flags need no minimum version.
        assert_eq!(
            required(&[
                "--cpus", "2", "--mem", "1G", "--class", "gate", "--", "echo"
            ]),
            None
        );

        // Each newer task flag maps to the release that introduced it.
        assert_eq!(
            required(&["--off-cpus", "2", "--", "echo"]),
            min("--off-cpus", "0.8.6")
        );
        assert_eq!(
            required(&["--unmeasured", "--", "echo"]),
            min("--unmeasured", "0.8.9")
        );
        assert_eq!(
            required(&["--container-mem", "2G", "--", "echo"]),
            min("--container-mem", "0.8.14")
        );

        // Multiple flags pick the highest semver numerically (0.8.14 > 0.8.9 > 0.8.6).
        assert_eq!(
            required(&[
                "--off-cpus",
                "2",
                "--unmeasured",
                "--container-mem",
                "1G",
                "--",
                "echo"
            ]),
            min("--container-mem", "0.8.14")
        );
        assert_eq!(
            required(&["--off-cpus", "2", "--unmeasured", "--", "echo"]),
            min("--unmeasured", "0.8.9")
        );
    }

    #[test]
    fn incompatible_flag_compares_versions_numerically_and_handles_unparsable() {
        let off_cpus = min("--off-cpus", "0.8.6");
        let unmeasured = min("--unmeasured", "0.8.9");
        let container_mem = min("--container-mem", "0.8.14");

        // Compatible requests stay compatible regardless of server version.
        assert_eq!(incompatible_flag(None, "0.8.0"), None);

        // Exact boundary checks.
        assert_eq!(incompatible_flag(off_cpus, "0.8.5"), off_cpus);
        assert_eq!(incompatible_flag(off_cpus, "0.8.6"), None);
        assert_eq!(incompatible_flag(unmeasured, "0.8.8"), unmeasured);
        assert_eq!(incompatible_flag(unmeasured, "0.8.9"), None);
        assert_eq!(incompatible_flag(container_mem, "0.8.13"), container_mem);
        assert_eq!(incompatible_flag(container_mem, "0.8.14"), None);
        assert_eq!(incompatible_flag(container_mem, "0.9.0"), None);

        // Numerical semver order, not text order ("0.8.9" < "0.8.14", "0.8.10" > "0.8.9").
        assert_eq!(incompatible_flag(container_mem, "0.8.9"), container_mem);
        assert_eq!(incompatible_flag(unmeasured, "0.8.10"), None);

        // Unknown or unparsable server version: too old only if a newer flag is required.
        for bad_ver in ["", "garbage", "0.8", "unknown"] {
            assert_eq!(
                incompatible_flag(None, bad_ver),
                None,
                "unparsable {bad_ver:?} with no newer flag keeps hand-off"
            );
            assert_eq!(
                incompatible_flag(container_mem, bad_ver),
                container_mem,
                "unparsable {bad_ver:?} with newer flag is treated as too old"
            );
        }
    }

    #[test]
    fn server_predates_shutdown_if_idle_checks_version_numerically() {
        assert!(server_predates_shutdown_if_idle("0.1.0"));
        assert!(server_predates_shutdown_if_idle("0.1.9"));
        assert!(!server_predates_shutdown_if_idle("0.2.0"));
        assert!(!server_predates_shutdown_if_idle("0.8.13"));
        assert!(!server_predates_shutdown_if_idle("0.10.0"));

        // Unknown or unparsable versions do not refuse before probing; they keep waiting on timeout.
        for bad_ver in ["", "garbage", "0.2", "unknown"] {
            assert!(
                !server_predates_shutdown_if_idle(bad_ver),
                "unparsable {bad_ver:?} must not refuse before probing"
            );
        }
    }

    #[test]
    fn try_retire_distinguishes_timeout_busy_refused_and_bye() {
        use std::os::unix::net::UnixListener;
        use std::sync::mpsc;

        assert_eq!(super::super::RETIRE_READ_TIMEOUT, Duration::from_secs(30));

        let dir = std::env::temp_dir().join(format!("nicely-retire-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("s");
        let listener = UnixListener::bind(&sock).unwrap();

        let (release_tx, release_rx) = mpsc::channel::<()>();
        let srv = thread::spawn(move || {
            let mut held = Vec::new();
            for reply in [None, Some("BUSY\n"), Some("SUPERVISED\n"), Some("BYE\n")] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut line = String::new();
                BufReader::new(stream.try_clone().unwrap())
                    .read_line(&mut line)
                    .unwrap();
                assert_eq!(line.trim(), "SHUTDOWN_IF_IDLE");
                if let Some(resp) = reply {
                    stream.write_all(resp.as_bytes()).unwrap();
                } else {
                    held.push(stream);
                }
            }
            let _ = release_rx.recv();
        });

        assert_eq!(
            super::super::try_retire_with_timeout(&sock, Duration::from_millis(50)),
            RetireOutcome::TimedOut
        );
        assert_eq!(
            super::super::try_retire_with_timeout(&sock, Duration::from_secs(2)),
            RetireOutcome::Busy
        );
        assert_eq!(
            super::super::try_retire_with_timeout(&sock, Duration::from_secs(2)),
            RetireOutcome::Refused
        );
        assert_eq!(
            super::super::try_retire_with_timeout(&sock, Duration::from_secs(2)),
            RetireOutcome::Retired
        );

        let _ = release_tx.send(());
        srv.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn self_deadlock_detects_descendants_and_same_process_group() {
        // pid -> (ppid, pgid)
        let table: HashMap<i32, (i32, i32)> = [
            (1, (0, 1)),
            (100, (1, 100)),   // old server
            (200, (1, 200)),   // running task wrapper
            (201, (200, 201)), // task shell (leads pgid 201)
            (202, (201, 201)), // nested nicely inside task
            (203, (1, 201)),   // reparented child still in task's pgid 201
            (300, (1, 300)),   // unrelated sibling process
        ]
        .into_iter()
        .collect();
        let running = [(Some(200), Some(201))];

        assert!(is_ancestor_or_same_pgrp(202, 100, &running, &table));
        assert!(is_ancestor_or_same_pgrp(203, 100, &running, &table));
        assert!(!is_ancestor_or_same_pgrp(300, 100, &running, &table));
        // Descendant of server itself also counts as unsafe.
        let mut with_srv_child = table.clone();
        with_srv_child.insert(101, (100, 101));
        assert!(is_ancestor_or_same_pgrp(101, 100, &[], &with_srv_child));

        assert!(status_has_granted_leases(
            "pool=8 nominal=8 free=4 granted_leases=1 tasks_running=0 tasks_waiting=0"
        ));
        assert!(!status_has_granted_leases(
            "pool=8 nominal=8 free=8 granted_leases=0 tasks_running=0 tasks_waiting=0"
        ));
    }
}
