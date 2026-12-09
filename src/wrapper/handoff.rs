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
use std::time::Duration;

#[cfg(target_os = "macos")]
mod watchdog;

/// Exit code when an older server predates a flag in this request and cannot safely be waited on
/// and retired (for example, a supervised server or a self-deadlocking nested call). Matches BSD
/// `EX_PROTOCOL` (76), distinct from `64` (`EX_USAGE`), `70` (`EX_SOFTWARE`), and `75`
/// (`EX_TEMPFAIL`).
pub(crate) const EXIT_SERVER_TOO_OLD: i32 = 76;

/// Poll interval while waiting for a busy older server to go idle so it can be replaced.
const SKEW_WAIT_POLL: Duration = Duration::from_millis(50);

/// Run-side task-wrapper flags added since v0.8.0 and the first version that accepted each.
pub(crate) const FLAG_MIN_VERSIONS: &[(&str, &str)] = &[
    ("--off-cpus", "0.8.6"),
    ("--unmeasured", "0.8.9"),
    ("--container-mem", "0.8.14"),
];

fn flag_takes_value(flag: &str) -> bool {
    matches!(
        flag,
        "--cpus"
            | "--off-cpus"
            | "--mem-per-worker"
            | "--mem"
            | "--container-mem"
            | "--class"
            | "--key"
    )
}

/// Returns `(flag, min_ver)` if `args` (wrapper argv before `--`) uses any flag newer than
/// `server_version`. When multiple flags are incompatible, returns the one needing the highest
/// minimum version.
///
/// An unknown or unparsable `server_version` is treated as too old only if `args` uses a flag
/// in [`FLAG_MIN_VERSIONS`]; otherwise `None` is returned so ordinary hand-off continues.
pub(crate) fn incompatible_flag(
    args: &[String],
    server_version: &str,
) -> Option<(&'static str, &'static str)> {
    let server_ver = crate::identity::parse_version(server_version);
    let mut expect_value = false;
    let mut best: Option<(&'static str, &'static str, (u64, u64, u64))> = None;

    for arg in args {
        if expect_value {
            expect_value = false;
            continue;
        }
        if arg == "--" {
            break;
        }
        let (flag, has_eq) = match arg.split_once('=') {
            Some((f, _)) => (f, true),
            None => (arg.as_str(), false),
        };
        if let Some(&(table_flag, min_ver)) = FLAG_MIN_VERSIONS.iter().find(|&&(f, _)| f == flag) {
            let min_parsed = crate::identity::parse_version(min_ver)
                .expect("FLAG_MIN_VERSIONS entries must be valid semver");
            let too_old = match server_ver {
                Some(sv) => sv < min_parsed,
                None => true,
            };
            if too_old && best.is_none_or(|(_, _, prev)| min_parsed > prev) {
                best = Some((table_flag, min_ver, min_parsed));
            }
        }
        if !has_eq && flag_takes_value(flag) {
            expect_value = true;
        }
    }

    best.map(|(f, v, _)| (f, v))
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

/// Another binary serves this machine (another version, or another copy of it): that binary's
/// client speaks the server's protocol, so run this request through it, with the same arguments.
/// A newer wrapper replaces an idle older server instead; a busy one is never restarted while
/// compatible. When the request uses a flag newer than the running server, never hand off: wait
/// for the old server to go idle and retire it via the existing idle-replace path, or refuse
/// (exit [`EXIT_SERVER_TOO_OLD`]) if waiting is unsafe (supervised server or self-deadlock).
/// Returns the exit code when the hand-off ran or failed: never run ungoverned behind a server's
/// back.
pub(super) fn hand_off(sock: &Path, args: &[String], supervised: bool) -> Option<i32> {
    let mut announced = false;
    let mut checked_pid: Option<i32> = None;

    loop {
        let id = other_server(sock)?;
        let Some((flag, min_ver)) = incompatible_flag(args, &id.version) else {
            let my_ver = crate::identity::current_version();
            if !supervised && crate::identity::newer(&my_ver, &id.version) && retired(sock) {
                return None;
            }
            return Some(exec_server_binary(&id));
        };

        if supervised || id.supervised {
            eprintln!("{}", skew_message(id.pid, &id.version, flag, min_ver, true));
            return Some(EXIT_SERVER_TOO_OLD);
        }

        match try_retire(sock) {
            RetireOutcome::Retired => return None,
            RetireOutcome::Refused => {
                eprintln!("{}", skew_message(id.pid, &id.version, flag, min_ver, true));
                return Some(EXIT_SERVER_TOO_OLD);
            }
            RetireOutcome::Disconnected => {
                other_server(sock)?;
                thread::sleep(SKEW_WAIT_POLL);
            }
            RetireOutcome::Busy => {
                if checked_pid != Some(id.pid) {
                    if waiting_is_unsafe(sock, id.pid) {
                        eprintln!("{}", skew_message(id.pid, &id.version, flag, min_ver, true));
                        return Some(EXIT_SERVER_TOO_OLD);
                    }
                    checked_pid = Some(id.pid);
                }
                if !announced {
                    eprintln!(
                        "{}",
                        skew_message(id.pid, &id.version, flag, min_ver, false)
                    );
                    announced = true;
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

    fn s(args: &[&str]) -> Vec<String> {
        args.iter().map(|a| (*a).to_string()).collect()
    }

    #[test]
    fn incompatible_flag_checks_versions_and_flag_forms() {
        // Compatible requests: no newer flags.
        assert_eq!(
            incompatible_flag(&s(&["--cpus", "2", "--", "echo", "hi"]), "0.8.0"),
            None
        );
        assert_eq!(
            incompatible_flag(
                &s(&[
                    "--cpus", "2", "--mem", "1G", "--class", "gate", "--", "echo"
                ]),
                "0.8.5"
            ),
            None
        );

        // Both `--flag value` and `--flag=value` forms.
        assert_eq!(
            incompatible_flag(&s(&["--container-mem", "2G", "--", "echo"]), "0.8.13"),
            Some(("--container-mem", "0.8.14"))
        );
        assert_eq!(
            incompatible_flag(&s(&["--container-mem=2G", "--", "echo"]), "0.8.13"),
            Some(("--container-mem", "0.8.14"))
        );
        assert_eq!(
            incompatible_flag(&s(&["--container-mem", "2G", "--", "echo"]), "0.8.14"),
            None
        );
        assert_eq!(
            incompatible_flag(&s(&["--container-mem=2G", "--", "echo"]), "0.9.0"),
            None
        );

        // --off-cpus (0.8.6) and --unmeasured (0.8.9).
        assert_eq!(
            incompatible_flag(&s(&["--off-cpus", "2", "--", "echo"]), "0.8.5"),
            Some(("--off-cpus", "0.8.6"))
        );
        assert_eq!(
            incompatible_flag(&s(&["--off-cpus=2", "--", "echo"]), "0.8.5"),
            Some(("--off-cpus", "0.8.6"))
        );
        assert_eq!(
            incompatible_flag(&s(&["--off-cpus", "2", "--", "echo"]), "0.8.6"),
            None
        );
        assert_eq!(
            incompatible_flag(&s(&["--unmeasured", "--", "echo"]), "0.8.8"),
            Some(("--unmeasured", "0.8.9"))
        );
        assert_eq!(
            incompatible_flag(&s(&["--unmeasured", "--", "echo"]), "0.8.9"),
            None
        );

        // Multiple newer flags: reports the highest minimum version needed.
        assert_eq!(
            incompatible_flag(
                &s(&[
                    "--off-cpus",
                    "2",
                    "--unmeasured",
                    "--container-mem=1G",
                    "--",
                    "echo"
                ]),
                "0.8.5"
            ),
            Some(("--container-mem", "0.8.14"))
        );
        assert_eq!(
            incompatible_flag(&s(&["--off-cpus=2", "--unmeasured", "--", "echo"]), "0.8.7"),
            Some(("--unmeasured", "0.8.9"))
        );

        // Arguments after `--` and values of other flags are ignored.
        assert_eq!(
            incompatible_flag(
                &s(&[
                    "--cpus",
                    "2",
                    "--",
                    "tool",
                    "--container-mem",
                    "2G",
                    "--unmeasured"
                ]),
                "0.8.0"
            ),
            None
        );
        assert_eq!(
            incompatible_flag(&s(&["--key", "--container-mem", "--", "echo"]), "0.8.0"),
            None
        );
        assert_eq!(
            incompatible_flag(&s(&["--key=--container-mem", "--", "echo"]), "0.8.0"),
            None
        );

        // Unknown or unparsable old version: too old only if a table flag is used.
        for bad_ver in ["", "garbage", "0.8", "unknown"] {
            assert_eq!(
                incompatible_flag(&s(&["--cpus", "2", "--", "echo"]), bad_ver),
                None,
                "unparsable {bad_ver:?} with no table flag keeps hand-off"
            );
            assert_eq!(
                incompatible_flag(&s(&["--container-mem", "2G", "--", "echo"]), bad_ver),
                Some(("--container-mem", "0.8.14")),
                "unparsable {bad_ver:?} with table flag is treated as too old"
            );
        }
    }

    #[test]
    fn skew_messages_match_expected_format() {
        assert_eq!(
            skew_message(1234, "0.8.13", "--container-mem", "0.8.14", false),
            "nicely: server 1234 is 0.8.13, older than this request needs (--container-mem ≥ 0.8.14); waiting for it to go idle to replace it"
        );
        assert_eq!(
            skew_message(1234, "0.8.13", "--container-mem", "0.8.14", true),
            "nicely: server 1234 is 0.8.13, older than this request needs (--container-mem ≥ 0.8.14); refusing"
        );
        assert_eq!(
            skew_message(1234, "", "--unmeasured", "0.8.9", true),
            "nicely: server 1234 is unknown, older than this request needs (--unmeasured ≥ 0.8.9); refusing"
        );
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
