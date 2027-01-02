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
    // Constraint: clear FD_CLOEXEC only in the forked child: anywhere else another thread's fork
    // could inherit the descriptors.
    unsafe {
        c.pre_exec(move || {
            libc::fcntl(r_fd, libc::F_SETFD, 0);
            libc::fcntl(w_fd, libc::F_SETFD, 0);
            Ok(())
        });
    }
    Ok((r_file, w_file))
}

pub(crate) fn run(n: usize, options: &RunOptions, machine_cpus: usize) -> i32 {
    let (class, cmd) = (&options.class, &options.command);
    // Constraint: changing the environment is unsound once threads run; this process has none yet.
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
            // Constraint: the command stays in the task's process group, so the kernel already
            // delivers its signals; forwarding them would deliver each twice.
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
    let _unlink = UnlinkOnDrop(fifo_path.clone());
    let granted = match request(&s, n, options, &fifo) {
        Ok(granted) => granted,
        Err(refusal) => return refused(&refusal),
    };
    drop(fifo);
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        eprintln!(
            "nicely: granted {granted}/{n} ({class}) after {:?}: {}",
            t0.elapsed(),
            fifo_path.display()
        );
    }
    let mut own_slice = match wrapper::RunSlice::start(&s) {
        Ok(own_slice) => own_slice,
        Err(e) => {
            eprintln!("nicely: {e}; not starting {}", cmd[0]);
            return 70;
        }
    };
    let mut c = match &own_slice {
        Some(own_slice) => own_slice.command(cmd),
        None => {
            let mut c = Command::new(&cmd[0]);
            c.args(&cmd[1..]);
            c
        }
    };
    c.env("NICELY_GRANTED", granted.to_string());
    let _fds = match attach_jobserver(&mut c, &fifo_path) {
        Ok(fds) => fds,
        Err(e) => {
            eprintln!("nicely: cannot open jobserver fifo: {e}");
            return 70;
        }
    };
    let rc = supervise(
        c,
        |_, _| {
            if let Some(own_slice) = &mut own_slice {
                own_slice.open_gate();
            }
        },
        |line| {
            let _ = writeln!(&s, "{line}");
        },
    )
    .map_or(127, |outcome| outcome.rc);
    drop(_fds);
    rc
}

// Constraint: changing the environment is unsound once threads run; this process has none yet.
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

fn reach_server(handed: Option<&str>, options: &RunOptions) -> Result<UnixStream, i32> {
    if !crate::config::current().0 {
        return Err(run_off(&options.command));
    }
    // Constraint: older nicely binaries, in CMD or handed this request, read only NICELY, not
    // config.toml. Changing the environment is unsound once threads run; there are none yet.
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
    match wrapper::route_run(&sock, handed, mem_flag) {
        Some(rc) => Err(rc),
        None => Ok(s),
    }
}

fn refused(refusal: &str) -> i32 {
    if refusal.starts_with("ERR unavailable ") {
        return wrapper::unavailable(refusal);
    }
    eprintln!("nicely: server refused: {refusal}");
    70
}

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
