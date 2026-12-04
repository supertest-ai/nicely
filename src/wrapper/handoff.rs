//! Transfer the wrapper request to the running server's executable.
use super::retired;
#[cfg(target_os = "linux")]
use std::fs::File;
#[cfg(target_os = "macos")]
use std::fs::OpenOptions;
use std::io;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
#[cfg(target_os = "macos")]
use std::thread;

#[cfg(target_os = "macos")]
mod watchdog;

/// Another binary serves this machine (another version, or another copy of it): that binary's
/// client speaks the server's protocol, so run this request through it, with the same arguments.
/// A newer wrapper replaces an idle older server instead; a busy one is never restarted. Returns
/// the exit code when the hand-off failed: never run ungoverned behind a server's back.
pub(super) fn hand_off(sock: &Path) -> Option<i32> {
    let id = other_server(sock)?;
    let my_ver = crate::identity::current_version();
    if crate::identity::newer(&my_ver, &id.version) && retired(sock) {
        return None;
    }
    Some(exec_server_binary(&id))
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
