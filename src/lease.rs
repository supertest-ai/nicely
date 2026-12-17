//! `nicely run` runs a command with a jobserver. The jobserver comes from the enclosing task, or
//! from a lease on the server.
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use crate::cli::RunOptions;
use crate::supervise::supervise;
use crate::{
    enc, fdpass, identity, is_served_by_parent, jobserver_flags, open_jobserver_fds,
    parent_socket_pid, parse_grant_line, private_runtime_dir, runtime, sock_path, token_fifo,
    wrapper,
};

/// Validates whether `NICELY_PARENT` names a live enclosing task wrapper. The check doesn't block.
/// `NICELY_PARENT_START` makes the check safe against PID reuse. A parent without
/// `NICELY_PARENT_START` is not trusted.
fn parent_is_live(path: &Path, expected_start: Option<u64>) -> bool {
    let Some(parent_pid) = parent_socket_pid(path) else {
        return false;
    };
    let my_pid = std::process::id() as i32;
    let full = runtime::sampler::full_proc_table();
    let table: HashMap<i32, (i32, i32)> = full
        .values()
        .map(|e| (e.key.pid, (e.ppid, e.pgid)))
        .collect();
    if !is_served_by_parent(my_pid, parent_pid, &table) {
        return false;
    }
    let Some(actual_key) = runtime::sampler::proc_key_of(parent_pid) else {
        return false;
    };
    expected_start == Some(actual_key.start_time)
}

struct UnlinkOnDrop(PathBuf);
impl Drop for UnlinkOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn attach_jobserver(c: &mut Command, path: &Path) -> io::Result<(File, File)> {
    let (r_file, w_file) = open_jobserver_fds(path)?;
    let (r_fd, w_fd) = (r_file.as_raw_fd(), w_file.as_raw_fd());
    let flags = jobserver_flags(r_fd, w_fd, path);
    c.env("MAKEFLAGS", &flags)
        .env("CARGO_MAKEFLAGS", &flags)
        .env_remove("MFLAGS");
    // Clear FD_CLOEXEC only in the forked child, before exec. Clearing the flag there is race-free
    // in multi-threaded callers.
    unsafe {
        c.pre_exec(move || {
            libc::fcntl(r_fd, libc::F_SETFD, 0);
            libc::fcntl(w_fd, libc::F_SETFD, 0);
            Ok(())
        });
    }
    Ok((r_file, w_file))
}

/// Runs `nicely run`'s command with a jobserver. The jobserver is the enclosing task's, or a lease
/// from the server.
pub(crate) fn run(n: usize, options: &RunOptions, machine_cpus: usize) -> i32 {
    let (class, cmd) = (&options.class, &options.command);
    // The hand-off markers are for this process alone. The command must not see the hand-off
    // markers. Changing the environment is safe here because this process has no threads yet.
    let handed = std::env::var_os("NICELY_HANDOFF").map(|v| v.to_string_lossy().into_owned());
    unsafe {
        std::env::remove_var("NICELY_HANDOFF");
        crate::supervise::take_handoff_no_job_control();
    }
    if let Some(parent_os) = std::env::var_os("NICELY_PARENT") {
        let parent_path = PathBuf::from(&parent_os);
        let expected_start = std::env::var("NICELY_PARENT_START")
            .ok()
            .and_then(|v| v.parse::<u64>().ok());
        if parent_is_live(&parent_path, expected_start) {
            let bound = std::env::var("NICELY_CPUS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&c| c >= 1)
                .unwrap_or(machine_cpus);
            let granted = n.min(bound).max(1);
            let fifo_path = PathBuf::from(format!(
                "{}-r{}.fifo",
                parent_path.display(),
                std::process::id()
            ));
            let _keeper = match token_fifo(&fifo_path, granted.saturating_sub(1)) {
                Ok(f) => f,
                Err(e) => {
                    eprintln!("nicely: cannot create private jobserver fifo: {e}");
                    return 70;
                }
            };
            let _unlink = UnlinkOnDrop(fifo_path.clone());
            let mut c = Command::new(&cmd[0]);
            c.args(&cmd[1..]).env("NICELY_GRANTED", granted.to_string());
            let _fds = match attach_jobserver(&mut c, &fifo_path) {
                Ok(fds) => fds,
                Err(e) => {
                    eprintln!("nicely: cannot open private jobserver fifo: {e}");
                    return 70;
                }
            };
            // A command inside a live task stays in the task's process group. This process forwards
            // no signals to that command. The kernel delivers those signals itself.
            let mut child = match c.spawn() {
                Ok(ch) => ch,
                Err(e) => {
                    eprintln!("nicely: {:?}: {e}", c.get_program());
                    return 127;
                }
            };
            drop(_fds);
            let status = child.wait().unwrap();
            return match (status.code(), status.signal()) {
                (Some(code), _) => code,
                (None, Some(sig)) => 128 + sig,
                _ => 1,
            };
        }
        drop_stale_parent(&parent_path);
    }

    let t0 = Instant::now();
    let s = match reach_server(handed.as_deref(), options) {
        Ok(s) => s,
        Err(rc) => return rc,
    };
    // This process makes the lease's FIFO in this process's own runtime directory. The server gets
    // only the FIFO's descriptor. This process unlinks the FIFO.
    let made = private_runtime_dir().and_then(|dir| {
        let path = dir.join(format!("r{}.fifo", std::process::id()));
        token_fifo(&path, 0).map(|f| (path, f))
    });
    let (fifo_path, fifo) = match made {
        Ok(made) => made,
        Err(e) => {
            eprintln!("nicely: cannot create jobserver fifo: {e}");
            return 70;
        }
    };
    // shortcut: a `nicely run` killed while waiting leaves this FIFO behind in the killed process's
    // runtime directory. That directory is a tmpfs cleared at logout. Sweep `r<pid>.fifo` files if
    // they pile up.
    let _unlink = UnlinkOnDrop(fifo_path.clone());
    let granted = match request(&s, n, options, &fifo) {
        Ok(granted) => granted,
        Err(refusal) => return refused(&refusal),
    };
    // The server holds its own copy of the descriptor.
    drop(fifo);
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        eprintln!(
            "nicely: granted {granted}/{n} ({class}) after {:?}: {}",
            t0.elapsed(),
            fifo_path.display()
        );
    }
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]).env("NICELY_GRANTED", granted.to_string());
    let _fds = match attach_jobserver(&mut c, &fifo_path) {
        Ok(fds) => fds,
        Err(e) => {
            eprintln!("nicely: cannot open jobserver fifo: {e}");
            return 70;
        }
    };
    let rc = supervise(
        c,
        |_, _| {},
        |line| {
            let _ = writeln!(&s, "{line}");
        },
    )
    // A CMD that can't start gets exit code 127. This process still unlinks the FIFO afterwards.
    .map_or(127, |outcome| outcome.rc);
    drop(_fds);
    rc
}

/// Forgets a `NICELY_PARENT` that no live task serves. Afterwards, neither the command nor a server
/// binary this request is handed to sees NICELY_PARENT or NICELY_PARENT_START. Changing the
/// environment is safe here because this process has no threads yet. The notice prints only while
/// governing is on, because off mode prints nothing.
fn drop_stale_parent(parent: &Path) {
    if crate::config::current().0 {
        eprintln!(
            "nicely: no task serves NICELY_PARENT={}: asking the server instead",
            parent.display()
        );
    }
    unsafe {
        std::env::remove_var("NICELY_PARENT");
        std::env::remove_var("NICELY_PARENT_START");
    }
}

/// Runs CMD with no jobserver and no Nicely task variables. A jobserver client then picks its own
/// job count.
fn run_off(cmd: &[String]) -> i32 {
    let e = Command::new(&cmd[0])
        .args(&cmd[1..])
        .env_remove("MAKEFLAGS")
        .env_remove("CARGO_MAKEFLAGS")
        .env_remove("MFLAGS")
        .env_remove("NICELY_GRANTED")
        .env_remove("NICELY_TASK_ID")
        .env_remove("NICELY_CONTAINER_ARGS")
        .exec();
    eprintln!("nicely: {}: {e}", cmd[0]);
    127
}

/// Connects a top-level request to the server, as a task wrapper connects. Governing is on when
/// `NICELY=1` is set or `config.toml` turns governing on. With governing off, CMD runs with no
/// jobserver. `Err` then holds CMD's exit code. `Err` also holds the exit code of a hand-off to the
/// server's own binary, of a refusal by a server too old for a memory flag, or of a failure to
/// reach a server. With no server listening, this process waits for a supervised server, or else
/// starts a server.
fn reach_server(handed: Option<&str>, options: &RunOptions) -> Result<UnixStream, i32> {
    if !crate::config::current().0 {
        return Err(run_off(&options.command));
    }
    // Governing may be on through config.toml alone. Older wrappers in CMD read only NICELY. An
    // older binary this request is handed to also reads only NICELY. Setting the variable is safe
    // here because this process has no threads yet.
    unsafe { std::env::set_var("NICELY", "1") };
    let (sock, mem_flag) = (sock_path(), options.mem_flag());
    if let Err(msg) = wrapper::check_socket_path(&sock) {
        eprintln!("nicely: {msg}");
        return Err(70);
    }
    if let Some(rc) = wrapper::route_run(&sock, handed, mem_flag) {
        return Err(rc);
    }
    let s = match UnixStream::connect(&sock) {
        Ok(s) => return Ok(s),
        Err(_) if crate::config::supervised() => wrapper::wait_for_server(&sock),
        Err(_) => wrapper::start_server(&sock, handed.is_none()),
    }
    .map_err(|e| {
        eprintln!("nicely: cannot reach server at {}: {e}", sock.display());
        70
    })?;
    // The configured server command may start a binary other than this one. Another process may
    // also have started a server first. `route_run` routes the request to whichever server listens.
    match wrapper::route_run(&sock, handed, mem_flag) {
        Some(rc) => Err(rc),
        None => Ok(s),
    }
}

/// Returns the exit code for a server's refusal. The code is 69 when the server can never serve
/// the request. A task wrapper uses the same code. The code is 70 for any other refusal.
fn refused(refusal: &str) -> i32 {
    if refusal.starts_with("ERR unavailable ") {
        return wrapper::unavailable(refusal);
    }
    eprintln!("nicely: server refused: {refusal}");
    70
}

/// Sends `REQ` with the descriptor of `fifo`, a FIFO this client made. The call then blocks until
/// `GRANT`. Returns the tokens granted, or the server's refusal.
fn request(s: &UnixStream, n: usize, options: &RunOptions, fifo: &File) -> Result<usize, String> {
    let moon_target = std::env::var("MOON_TARGET").ok();
    let task = wrapper::labels::task_label(moon_target.as_deref(), None, &options.command);
    let req = format!(
        "REQ {n} {} proto={} mem={} mem_pw={} task={}\n",
        options.class,
        identity::PROTOCOL,
        options.mem_fixed.unwrap_or(0),
        options.mem_per_worker.unwrap_or(0),
        enc(&task)
    );
    fdpass::send_with_fd(s, req.as_bytes(), std::os::fd::AsFd::as_fd(fifo))
        .map_err(|e| e.to_string())?;
    let mut line = String::new();
    BufReader::new(s)
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    parse_grant_line(&line).ok_or_else(|| line.trim().to_string())
}
