use super::{RetireOutcome, try_retire};
use std::collections::{HashMap, HashSet};
#[cfg(target_os = "linux")]
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(target_os = "macos")]
mod watchdog;

pub(crate) const EXIT_SERVER_TOO_OLD: i32 = 76;

pub(crate) const RUN_MEM_MIN_VERSION: &str = "0.11.1";

pub(crate) static REQUEUE_MS: AtomicU64 = AtomicU64::new(0);

fn requeue_env() -> Option<(&'static str, String)> {
    let ms = REQUEUE_MS.load(Ordering::Relaxed);
    (ms > 0).then(|| ("NICELY_REQUEUE", ms.to_string()))
}

const SKEW_WAIT_POLL: Duration = Duration::from_millis(50);

const SKEW_WAIT_REMIND: Duration = Duration::from_secs(60);

const SHUTDOWN_IF_IDLE_MIN_VERSION: &str = "0.2.0";

pub(crate) fn server_predates_shutdown_if_idle(server_version: &str) -> bool {
    let min = crate::identity::parse_version(SHUTDOWN_IF_IDLE_MIN_VERSION)
        .expect("SHUTDOWN_IF_IDLE_MIN_VERSION must be valid semver");
    crate::identity::parse_version(server_version).is_some_and(|sv| sv < min)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MinServerVersion {
    pub(crate) flag: &'static str,
    pub(crate) version: &'static str,
}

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

    if std::env::var_os("NICELY_GRANTED").is_some()
        && has_nicely_ancestor(my_pid)
        && server_has_granted_leases(sock)
    {
        return true;
    }

    false
}

pub(super) enum HandOffOutcome {
    ContinueHere,
    ExitWith(i32),
}

pub(super) fn hand_off(
    sock: &Path,
    required_ver: Option<MinServerVersion>,
    supervised: bool,
) -> HandOffOutcome {
    let mut last_announced: Option<Instant> = None;
    let mut checked_pid: Option<i32> = None;

    loop {
        let Some(id) = other_server(sock) else {
            return HandOffOutcome::ContinueHere;
        };
        let Some(req) = incompatible_flag(required_ver, &id.version) else {
            let my_ver = crate::identity::current_version();
            if !supervised
                && !server_predates_shutdown_if_idle(&id.version)
                && crate::identity::newer(&my_ver, &id.version)
                && matches!(try_retire(sock), RetireOutcome::Retired)
            {
                return HandOffOutcome::ContinueHere;
            }
            return HandOffOutcome::ExitWith(exec_server_binary(&id));
        };

        let refuse = || {
            eprintln!(
                "{}",
                skew_message(id.pid, &id.version, req.flag, req.version, true)
            );
            HandOffOutcome::ExitWith(EXIT_SERVER_TOO_OLD)
        };

        if supervised || id.supervised || server_predates_shutdown_if_idle(&id.version) {
            return refuse();
        }

        match try_retire(sock) {
            RetireOutcome::Retired => return HandOffOutcome::ContinueHere,
            RetireOutcome::Refused => return refuse(),
            RetireOutcome::Disconnected if other_server(sock).is_none() => {
                return HandOffOutcome::ContinueHere;
            }
            RetireOutcome::Disconnected => {}
            RetireOutcome::Busy | RetireOutcome::TimedOut => {
                if checked_pid != Some(id.pid) {
                    if waiting_is_unsafe(sock, id.pid) {
                        return refuse();
                    }
                    checked_pid = Some(id.pid);
                }
            }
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

// Constraint: older nicely binaries hand off with NICELY_HANDOFF=1, so `1` must keep
// meaning a marker that never hands on.
fn handoff_marker(id: &crate::identity::Identity) -> &str {
    if crate::identity::parse_version(&id.version).is_some() {
        &id.version
    } else {
        "1"
    }
}

pub fn server_to_hand_to(sock: &Path, handed: Option<&str>) -> Option<crate::identity::Identity> {
    let id = other_server(sock)?;
    match handed {
        None => Some(id),
        Some(v) => (crate::identity::parse_version(v).is_some() && v != id.version).then_some(id),
    }
}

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

// Constraint: std::env::remove_var is sound only while the process is single-threaded.
pub(super) unsafe fn take_handoff_markers() -> (Option<String>, Option<u64>) {
    let handed = std::env::var_os("NICELY_HANDOFF").map(|v| v.to_string_lossy().into_owned());
    let requeue_ms = std::env::var("NICELY_REQUEUE")
        .ok()
        .and_then(|v| v.parse::<u64>().ok());
    unsafe {
        std::env::remove_var("NICELY_HANDOFF");
        std::env::remove_var("NICELY_REQUEUE");
    }
    (handed, requeue_ms)
}

// Constraint: a server binary older than RUN_MIN_CLIENT_VERSION leaves NICELY_HANDOFF set in
// the environment of the command it runs, where a nested wrapper would take it for its own.
fn exec_server_binary_for_run(id: &crate::identity::Identity) -> i32 {
    let min = crate::identity::parse_version(crate::identity::RUN_MIN_CLIENT_VERSION)
        .expect("RUN_MIN_CLIENT_VERSION must be valid semver");
    let server_removes_marker_from_command_env =
        crate::identity::parse_version(&id.version).is_some_and(|v| v >= min);
    hand_to(
        id,
        server_removes_marker_from_command_env.then(|| handoff_marker(id)),
    )
}

pub fn route_run(sock: &Path, handed: Option<&str>, mem_flag: Option<&'static str>) -> Option<i32> {
    if let Some(id) = crate::identity::live(sock)
        && crate::identity::newer(&crate::identity::current_version(), &id.version)
        && let Some(req) = incompatible_flag(
            mem_flag.map(|flag| MinServerVersion {
                flag,
                version: RUN_MEM_MIN_VERSION,
            }),
            &id.version,
        )
    {
        let skew = skew_message(id.pid, &id.version, req.flag, req.version, true);
        eprintln!("{skew}");
        return Some(EXIT_SERVER_TOO_OLD);
    }
    server_to_hand_to(sock, handed).map(|id| exec_server_binary_for_run(&id))
}

pub fn exec_server_binary(id: &crate::identity::Identity) -> i32 {
    hand_to(id, Some(handoff_marker(id)))
}

fn hand_to(id: &crate::identity::Identity, marker: Option<&str>) -> i32 {
    if let (Some(exp_dev), Some(exp_ino)) = (id.exe_dev, id.exe_ino) {
        match verified_handoff(id, exp_dev, exp_ino, marker) {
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
    let mut c = Command::new(&id.exe);
    c.args(std::env::args_os().skip(1))
        .env_remove("NICELY_HANDOFF");
    if let Some(m) = marker {
        c.env("NICELY_HANDOFF", m);
    }
    if let Some((k, v)) = requeue_env() {
        c.env(k, v);
    }
    let e = c.exec();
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
    marker: Option<&str>,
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
    if let Some(m) = marker {
        env_c.push(CString::new(format!("NICELY_HANDOFF={m}")).map_err(|e| e.to_string())?);
    }
    if let Some((k, v)) = requeue_env() {
        env_c.push(CString::new(format!("{k}={v}")).unwrap());
    }
    let mut env_ptrs: Vec<*const libc::c_char> = env_c.iter().map(|s| s.as_ptr()).collect();
    env_ptrs.push(std::ptr::null());

    unsafe {
        libc::fexecve(f.as_raw_fd(), argv_ptrs.as_ptr(), env_ptrs.as_ptr());
    }
    Err(format!("fexecve: {}", io::Error::last_os_error()))
}

#[cfg(target_os = "macos")]
fn verified_handoff(
    id: &crate::identity::Identity,
    exp_dev: u64,
    exp_ino: u64,
    marker: Option<&str>,
) -> Result<i32, String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicI32};

    const POSIX_SPAWN_SETPGROUP: libc::c_short = 0x0002;
    const POSIX_SPAWN_START_SUSPENDED: libc::c_short = 0x0080;

    let own_pgrp = crate::tty::should_create_own_pgrp();
    let job_control_parent = crate::supervise::has_job_control_parent();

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
        if k == "NICELY_HANDOFF" || k == crate::supervise::NO_JOB_CONTROL_ENV {
            continue;
        }
        let mut kv = k.as_bytes().to_vec();
        kv.push(b'=');
        kv.extend_from_slice(v.as_bytes());
        if let Ok(cs) = CString::new(kv) {
            env_c.push(cs);
        }
    }
    if let Some(m) = marker {
        env_c.push(CString::new(format!("NICELY_HANDOFF={m}")).map_err(|e| e.to_string())?);
    }
    if let Some((k, v)) = requeue_env() {
        env_c.push(CString::new(format!("{k}={v}")).unwrap());
    }
    if !job_control_parent {
        env_c.push(CString::new(format!("{}=1", crate::supervise::NO_JOB_CONTROL_ENV)).unwrap());
    }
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
    // Constraint: POSIX_SPAWN_SETPGROUP moves the child out of the caller's process group, which
    // the terminal treats as the foreground job when own_pgrp is false.
    let flags = if own_pgrp {
        POSIX_SPAWN_START_SUSPENDED | POSIX_SPAWN_SETPGROUP
    } else {
        POSIX_SPAWN_START_SUSPENDED
    };
    let rc_flags = unsafe { libc::posix_spawnattr_setflags(&mut attr, flags) };
    let rc_pgrp = if own_pgrp {
        unsafe { libc::posix_spawnattr_setpgroup(&mut attr, 0) }
    } else {
        0
    };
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

    // Constraint: the child is spawned suspended; check its loaded image before anything resumes it.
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

    let tty = if own_pgrp {
        crate::tty::TtyForeground::acquire(child_pid)
    } else {
        crate::tty::TtyForeground::none()
    };

    let _forwards_signals_until_dropped = crate::supervise::PendingSignals::install(own_pgrp)
        .ok()
        .map(|pending| {
            pending.spawn_forwarder(
                child_pid,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicI32::new(0)),
            )
        });

    if own_pgrp {
        unsafe { libc::kill(-child_pid, libc::SIGCONT) };
    } else {
        unsafe { libc::kill(child_pid, libc::SIGCONT) };
    }

    let watch_stops = tty.handed_to_child() && job_control_parent;
    let wait_flags = if watch_stops { libc::WUNTRACED } else { 0 };
    loop {
        let mut st: libc::c_int = 0;
        let w = unsafe { libc::waitpid(child_pid, &mut st, wait_flags) };
        if w < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            tty.give_terminal_to_caller();
            return Ok(1);
        }
        if libc::WIFSTOPPED(st) {
            if watch_stops {
                tty.give_terminal_to_caller();
                // Constraint: a job-control shell sees the job stop only when this process stops, and
                // may give the terminal to another job before its SIGCONT, so the terminal goes back
                // to the child only while this process still holds it.
                unsafe { libc::raise(libc::SIGSTOP) };
                tty.give_terminal_to_child();
                unsafe { libc::kill(-child_pid, libc::SIGCONT) };
            }
            continue;
        }
        tty.give_terminal_to_caller();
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
    fn required_server_version_picks_highest_and_allows_compatible_requests() {
        assert_eq!(
            required(&[
                "--cpus", "2", "--mem", "1G", "--class", "gate", "--", "echo"
            ]),
            None
        );

        let cmem_pw_ver = super::super::CONTAINER_MEM_PER_WORKER_MIN_VERSION;
        assert_eq!(
            required(&[
                "--off-cpus",
                "2",
                "--unmeasured",
                "--container-mem",
                "1G",
                "--container-mem-per-worker",
                "500M",
                "--",
                "echo"
            ]),
            min("--container-mem-per-worker", cmem_pw_ver)
        );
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
        let cmem_pw_ver = super::super::CONTAINER_MEM_PER_WORKER_MIN_VERSION;
        let container_mem_pw = min("--container-mem-per-worker", cmem_pw_ver);

        assert_eq!(incompatible_flag(None, "0.8.0"), None);

        assert_eq!(incompatible_flag(off_cpus, "0.8.5"), off_cpus);
        assert_eq!(incompatible_flag(off_cpus, "0.8.6"), None);
        assert_eq!(incompatible_flag(unmeasured, "0.8.8"), unmeasured);
        assert_eq!(incompatible_flag(unmeasured, "0.8.9"), None);
        assert_eq!(incompatible_flag(container_mem, "0.8.13"), container_mem);
        assert_eq!(incompatible_flag(container_mem, "0.8.14"), None);
        assert_eq!(incompatible_flag(container_mem, "0.9.0"), None);
        assert_eq!(
            incompatible_flag(container_mem_pw, "0.8.20"),
            container_mem_pw
        );
        assert_eq!(incompatible_flag(container_mem_pw, cmem_pw_ver), None);

        assert_eq!(incompatible_flag(container_mem, "0.8.9"), container_mem);
        assert_eq!(incompatible_flag(unmeasured, "0.8.10"), None);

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

        for bad_ver in ["", "garbage", "0.2", "unknown"] {
            assert!(
                !server_predates_shutdown_if_idle(bad_ver),
                "unparsable {bad_ver:?} must not refuse before probing"
            );
        }
    }

    #[test]
    fn self_deadlock_detects_descendants_and_same_process_group() {
        let table: HashMap<i32, (i32, i32)> = [
            (1, (0, 1)),
            (100, (1, 100)),
            (200, (1, 200)),
            (201, (200, 201)),
            (202, (201, 201)),
            (203, (1, 201)),
            (300, (1, 300)),
        ]
        .into_iter()
        .collect();
        let running = [(Some(200), Some(201))];

        assert!(is_ancestor_or_same_pgrp(202, 100, &running, &table));
        assert!(is_ancestor_or_same_pgrp(203, 100, &running, &table));
        assert!(!is_ancestor_or_same_pgrp(300, 100, &running, &table));
        assert!(is_ancestor_or_same_pgrp(
            203,
            100,
            &[(None, Some(201))],
            &table
        ));
        let mut with_srv_child = table.clone();
        with_srv_child.insert(101, (100, 101));
        assert!(is_ancestor_or_same_pgrp(101, 100, &[], &with_srv_child));
    }
}
