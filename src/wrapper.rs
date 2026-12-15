//! `nicely [--cpus N|A..B|A..|A..all] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--class C] [--unmeasured] -- CMD... {cpus}`
//!
//! Asks the lease server for CPUs and memory and blocks until at least the minimum fits. It runs CMD
//! with the grant substituted (`{cpus}`, `{workers}`, `{mem}` in MB; also NICELY_CPUS, NICELY_WORKERS,
//! NICELY_MEM_MB) and returns the grant when CMD exits. If the wrapper dies, the server reclaims the
//! grant when its socket closes.
//!
//! Off (NICELY set and not `1`, or unset with no `govern = true` in the config file, see config.rs):
//! it becomes CMD at the top of `--cpus`, touching nothing.
//!
//! Nesting: the wrapper serves the same request on a socket of its own (NICELY_PARENT), carved out of
//! its grant. A nested wrapper (a gate run that calls `moon run`) subdivides the parent's grant
//! instead of asking the machine. So it never waits on the pool while its parent holds a grant (no
//! hold-and-wait).
//!
//! Memory: each run records the task's measured peak (Linux: its cgroup's memory.peak; macOS: its
//! process tree's phys_footprint) under the task's key (--key, else MOON_TARGET, else the command).
//! The next grant asks for the highest of the last 10 runs plus 25%, or the declared
//! --mem-per-worker / --mem if that's more: history raises a declaration, never lowers it.
//!
//! Linux: CMD runs in a systemd user scope in a slice of the task's own, nicely_<pid>.slice, sized to
//! the grant: CPUQuota = cpus, MemoryMax = 1.5 x mem, MemorySwapMax = 0 (memory limits only if it
//! declared memory: history sizes an undeclared task's charge, never a limit). CMD gets its name as
//! NICELY_CGROUP_PARENT, for `docker create --cgroup-parent`, so its containers share the limits. Past the cap the kernel OOM-kills inside the task, and the wrapper says so and
//! exits non-zero. There is no MemoryHigh: past it the kernel throttles the task in D state
//! indefinitely when there is nothing to reclaim. Measured on a 24-core Linux host: 11 minutes stuck at
//! 110 MB with memory.high=100M, memory.max=150M and swap off, never reaching max. NICELY_CGROUP=0
//! turns the scope off.
//!
//! macOS: no unprivileged kernel memory limit exists. memorystatus_control and coalition_create
//! return EPERM, and RLIMIT_AS/DATA/RSS can't be set. So a watchdog polls the task's tree plus
//! process group every 200 ms and kills it all past 1.5 x mem, with the same message.
//!
//! The class acts only in the server's queue (admission order and the interactive reserve). It never
//! changes the task's OS priority: a clamp ranks governed work below ungoverned work, and on a
//! saturated Mac a background-QoS task starves outright. `nice` stays as the caller set it.
//!
//! Group: the run a task belongs to, for `nicely serve --sched group` (oldest run first). It is
//! NICELY_GROUP, else the pid of the nearest `moon` ancestor, else the wrapper's own pid; the wrapper
//! exports it to CMD, so everything under one run shares it.
mod handoff;
pub(crate) mod slice;
use handoff::hand_off;
pub use handoff::{
    exec_server_binary, exec_server_binary_for_run, other_server, server_to_hand_to,
};
pub(crate) use slice::{GATE_ARG, launch as launch_gate};

use crate::pool::{self, Grant, Want};
use crate::{
    class, dec, enc, now_ms, parent_and_name, runtime_dir, snapshot, sock_path, supervise,
    task_usage,
};
use clap::Parser;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// "1.5G", "300M", "512K", or plain MB.
pub(crate) fn size_mb(v: &str) -> Option<usize> {
    let (num, mul) = match v.chars().last()? {
        'G' | 'g' => (&v[..v.len() - 1], 1024.0),
        'M' | 'm' => (&v[..v.len() - 1], 1.0),
        'K' | 'k' => (&v[..v.len() - 1], 1.0 / 1024.0),
        _ => (v, 1.0),
    };
    num.parse::<f64>().ok().map(|n| (n * mul).round() as usize)
}

/// Parsed `--cpus` range: `N`, `A..B`, `A..`, or `A..all`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CpuRange {
    min: usize,
    /// `None` means open-ended (`A..` or `A..all`), resolved to the machine's available CPUs.
    max: Option<usize>,
}

impl CpuRange {
    /// Resolves to `(cpu_min, cpu_max)`. Open-ended ceilings use `machine_cpus`, floored at `min`
    /// so `cpu_max >= cpu_min` holds even when `min > machine_cpus` (matching `A..A`).
    fn resolve(self, machine_cpus: usize) -> (usize, usize) {
        let max = match self.max {
            Some(b) => b,
            None => machine_cpus.max(self.min),
        };
        (self.min, max)
    }
}

/// "4", "2..8", "1..", or "1..all".
fn cpu_range(v: &str) -> Option<CpuRange> {
    let range = match v.split_once("..") {
        Some((a, "" | "all")) => CpuRange {
            min: a.parse().ok()?,
            max: None,
        },
        Some((a, b)) => {
            let min = a.parse().ok()?;
            let max = b.parse().ok()?;
            if max < min {
                return None;
            }
            CpuRange {
                min,
                max: Some(max),
            }
        }
        None => {
            let n = v.parse().ok()?;
            CpuRange {
                min: n,
                max: Some(n),
            }
        }
    };
    (range.min >= 1).then_some(range)
}

/// Minimum server version required for `--container-mem-per-worker` (`cmem_pw=` WANT token).
/// Must match the release version this flag ships in.
pub(crate) const CONTAINER_MEM_PER_WORKER_MIN_VERSION: &str = "0.8.21";

/// Minimum server version required for `--provisional` (and `--probe-json`).
/// Must match the release version these flags ship in.
pub(crate) const PROVISIONAL_MIN_VERSION: &str = "0.8.24";

/// Conservative default CPU range booked for a `--provisional` task with no `--cpus` declaration.
const PROVISIONAL_DEFAULT_CPUS: CpuRange = CpuRange {
    min: 1,
    max: Some(2),
};

/// Conservative default fixed memory (MB) booked for a `--provisional` task with no memory
/// declaration and no prior measured history (booked without enabling a hard kill cap).
pub(crate) const PROVISIONAL_DEFAULT_MEM_MB: usize = 512;

/// Declared container memory (MB) at `width`: `C(w) = fixed + per_worker * w`.
pub(crate) fn container_mem_at(fixed: usize, per_worker: usize, width: usize) -> usize {
    fixed.saturating_add(width.saturating_mul(per_worker))
}

fn usage() -> i32 {
    eprintln!(
        "usage: nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class interactive|gate|background] [--key K] [--unmeasured] [--provisional] [--probe-json] -- CMD... ({{cpus}} {{workers}} {{mem}})"
    );
    64
}

/// Human-readable labels for `nicely top` and the server's log.
pub mod labels {
    use std::path::Path;

    /// The task: MOON_TARGET (`web:e2e`), else --key, else the command's basename.
    pub fn task_label(moon_target: Option<&str>, key: Option<&str>, cmd: &[String]) -> String {
        match moon_target.filter(|t| !t.is_empty()).or(key) {
            Some(l) => l.to_string(),
            None => cmd.first().map_or_else(String::new, |c| name(Path::new(c))),
        }
    }

    /// The run: NICELY_LABEL, else the git branch at `cwd`, else the worktree's (or cwd's) name.
    /// Reads .git directly: no git process per task.
    pub fn run_label(over: Option<&str>, cwd: &Path) -> String {
        if let Some(l) = over.filter(|l| !l.is_empty()) {
            return l.to_string();
        }
        for dir in cwd.ancestors() {
            let dot = dir.join(".git");
            let git_dir = if dot.is_dir() {
                dot
            } else if let Some(p) = std::fs::read_to_string(&dot)
                .ok()
                .and_then(|f| Some(f.trim().strip_prefix("gitdir:")?.trim().to_string()))
            {
                dir.join(p) // a worktree; an absolute path replaces `dir`
            } else {
                continue;
            };
            let head = std::fs::read_to_string(git_dir.join("HEAD")).unwrap_or_default();
            return match head.trim().strip_prefix("ref: refs/heads/") {
                Some(branch) => branch.to_string(),
                None => name(dir), // detached
            };
        }
        name(cwd)
    }

    fn name(p: &Path) -> String {
        p.file_name().map_or_else(
            || p.display().to_string(),
            |n| n.to_string_lossy().into_owned(),
        )
    }
}

/// `nicely: waiting for 6 cpu / 2.7G: position 2, blocked by reservation for fix-login… ›
/// web:e2e, expected start ~1m40s`, from a WAIT line's fields.
pub(crate) fn wait_line(kv: &[&str]) -> String {
    let m: std::collections::HashMap<&str, String> = kv
        .iter()
        .filter_map(|f| f.split_once('='))
        .map(|(k, v)| (k, dec(v)))
        .collect();
    let g = |k: &str| m.get(k).cloned().unwrap_or_default();
    let reason = g("reason");
    let blocked = match reason.as_str() {
        "reservation" | "priority" => {
            let head = g("head");
            let (run, task) = head.split_once(" › ").unwrap_or(("", &head));
            let run = if run.chars().count() > 14 {
                format!("{}…", run.chars().take(13).collect::<String>())
            } else {
                run.to_string()
            };
            format!("{reason} for {run} › {task}")
        }
        _ => format!("{reason} ({})", g("why")),
    };
    let start = snapshot::start_text(g("start").parse().ok(), g("at_least") == "1");
    format!(
        "nicely: waiting for {} cpu{}: position {}, blocked by {blocked}, expected start {start}",
        g("cpus"),
        snapshot::mem(g("mem").parse().unwrap_or(0)),
        g("pos")
    )
}

/// The pid of the nearest ancestor process named `moon`: the run this task is part of.
fn moon_ancestor() -> Option<String> {
    let mut pid = std::os::unix::process::parent_id() as i32;
    while pid > 1 {
        let (ppid, name) = parent_and_name(pid)?;
        if name == "moon" {
            return Some(pid.to_string());
        }
        pid = ppid;
    }
    None
}

fn on_path(exe: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join(exe).is_file()))
}

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
struct TaskOptions {
    #[arg(long, value_parser = |v: &str| cpu_range(v).ok_or("expected N, MIN..MAX, MIN.., or MIN..all"))]
    cpus: Option<CpuRange>,
    /// The width when not governing (off, or no server), instead of the `--cpus` ceiling.
    #[arg(long, value_parser = |v: &str| v.parse::<usize>().ok().filter(|&n| n >= 1).ok_or("expected a whole number >= 1"))]
    off_cpus: Option<usize>,
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    mem_per_worker: Option<usize>,
    #[arg(long = "mem", allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    mem_fixed: Option<usize>,
    /// Fixed memory (MB) of containers started by this task (booked against the macOS Docker VM
    /// budget when present, and folded into the host memory booking everywhere).
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    container_mem: Option<usize>,
    /// Per-worker memory (MB) of containers started by this task: `C(w) = Cfix + Cpw * w` at the
    /// granted width `w`.
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    container_mem_per_worker: Option<usize>,
    #[arg(long = "class", allow_hyphen_values = true)]
    class: Option<String>,
    #[arg(long, allow_hyphen_values = true)]
    key: Option<String>,
    /// Its real work runs where nicely can't measure it (a `docker build`'s, in the daemon): it's
    /// granted its declaration at its whole width, and its history sizes nothing.
    #[arg(long)]
    unmeasured: bool,
    /// Marks a declaration as an initial estimate (distinct from `--unmeasured`, which takes
    /// precedence if both are set): uses conservative defaults when governed with no prior
    /// measured history and prints a one-run sizing proposal on stderr at exit.
    #[arg(long)]
    provisional: bool,
    /// Emits the one-run sizing proposal as a single compact JSON line on stderr.
    #[arg(long)]
    probe_json: bool,
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

impl TaskOptions {
    /// Highest minimum server version required by any task-wrapper flag set on this request, or
    /// `None` if every flag used existed in v0.8.0.
    ///
    /// Every new task-wrapper flag must be mapped here with the release version that introduces it
    /// (see `CONTRIBUTING.md`). Exhaustive destructuring ensures adding a field to `TaskOptions`
    /// fails to compile until it is accounted for here.
    fn required_server_version(&self) -> Option<handoff::MinServerVersion> {
        let Self {
            cpus: _,
            off_cpus,
            mem_per_worker: _,
            mem_fixed: _,
            container_mem,
            container_mem_per_worker,
            class: _,
            key: _,
            unmeasured,
            provisional,
            probe_json,
            command: _,
        } = self;
        let flags = [
            (off_cpus.is_some(), "--off-cpus", "0.8.6"),
            (*unmeasured, "--unmeasured", "0.8.9"),
            (container_mem.is_some(), "--container-mem", "0.8.14"),
            (
                container_mem_per_worker.is_some(),
                "--container-mem-per-worker",
                CONTAINER_MEM_PER_WORKER_MIN_VERSION,
            ),
            (*probe_json, "--probe-json", PROVISIONAL_MIN_VERSION),
            (*provisional, "--provisional", PROVISIONAL_MIN_VERSION),
        ];
        flags
            .into_iter()
            .filter(|(present, _, _)| *present)
            .max_by_key(|(_, _, ver)| {
                crate::identity::parse_version(ver)
                    .expect("task flag minimum versions must be valid semver")
            })
            .map(|(_, flag, version)| handoff::MinServerVersion { flag, version })
    }
}

const REPEATED_SIZING_FLAGS: &[&str] = &[
    "--cpus",
    "--mem",
    "--mem-per-worker",
    "--container-mem",
    "--container-mem-per-worker",
    "--off-cpus",
    "--key",
    "--class",
];

pub fn main(args: &[String], nproc: usize) -> i32 {
    if let Err((flag, first, second)) =
        crate::cli::check_duplicate_flags::<TaskOptions>(args, REPEATED_SIZING_FLAGS)
    {
        eprintln!("nicely: {flag} given more than once ({first:?} and {second:?})");
        return 64;
    }
    let Ok(options) = TaskOptions::try_parse_from(args) else {
        return usage();
    };
    let required_ver = options.required_server_version();
    let cls = options
        .class
        .unwrap_or_else(|| std::env::var("NICELY_CLASS").unwrap_or_else(|_| "background".into()));
    if class(&cls).is_none() {
        return usage();
    }
    // A stale test fixture must not stop a command.
    let machine_cpus = crate::machine::from_env()
        .ok()
        .flatten()
        .map_or(nproc, |machine| machine.cpus);
    let (cpu_min, cpu_max) = options
        .cpus
        .unwrap_or(CpuRange {
            min: 1,
            max: Some(1),
        })
        .resolve(machine_cpus);
    let mut want = Want {
        cpu_min,
        cpu_max,
        mem_per_worker: options.mem_per_worker.unwrap_or(0),
        mem_fixed: options.mem_fixed.unwrap_or(0),
        mem_cap: None,
    };
    let container_mem_mb = options.container_mem.unwrap_or(0);
    let container_mem_per_worker_mb = options.container_mem_per_worker.unwrap_or(0);
    let container_mem_declared = container_mem_mb > 0 || container_mem_per_worker_mb > 0;
    // Only a declaration limits memory: history sizes what an undeclared task is charged, but a
    // measurement can miss its real work (a `docker build`'s, in the daemon), so it never caps it.
    // `--container-mem` also counts as declared memory when the server folds it into the host booking.
    let client_mem_declared = want.mem_fixed + want.mem_per_worker > 0;
    // Ungoverned width: --off-cpus when given (capped at the machine), else the ceiling.
    let off_cpus = options.off_cpus.map_or(cpu_max, |n| n.min(machine_cpus));
    let key = options.key;
    let cmd = &options.command;
    if !crate::config::current().0 {
        return run_off(&want, off_cpus, machine_cpus, cmd);
    }
    let unmeasured = options.unmeasured;
    let provisional = options.provisional;
    let probe_disabled = std::env::var("NICELY_PROBE").as_deref() == Ok("0");
    let probe_json = options.probe_json || std::env::var("NICELY_PROBE_JSON").as_deref() == Ok("1");
    let any_sizing_declared = options.cpus.is_some()
        || options.mem_fixed.is_some()
        || options.mem_per_worker.is_some()
        || options.container_mem.is_some()
        || options.container_mem_per_worker.is_some();
    if unmeasured {
        want.cpu_min = want.cpu_max;
    }
    // Governed, maybe by the config file: tell a server binary we hand off to and the wrappers in
    // CMD, which may be older versions that read only NICELY. (No threads yet.)
    unsafe { std::env::set_var("NICELY", "1") };
    let moon_target = std::env::var("MOON_TARGET").ok();
    let has_named_key = key.is_some() || moon_target.as_deref().is_some_and(|t| !t.is_empty());
    let task_label = labels::task_label(moon_target.as_deref(), key.as_deref(), cmd);
    let run_label = labels::run_label(
        std::env::var("NICELY_LABEL").ok().as_deref(),
        &std::env::current_dir().unwrap_or_default(),
    );

    // Memory: what it declared, raised to what this task measured on its recent runs.
    let key = key.or(moon_target).unwrap_or_else(|| cmd.join(" "));
    let hist = history::load(&key);
    // What ran here of an unmeasured run says nothing of its work: its runs size nothing, and an
    // unmeasured task is sized by nothing. (Wall time is wall time: its duration still counts.)
    let measured: Vec<history::Run> = if unmeasured {
        vec![]
    } else {
        hist.iter().filter(|r| !r.unmeasured).copied().collect()
    };
    let had_measured_history = !measured.is_empty();
    let hist_cap = history::cap(&measured);
    // Keep unmutated declared/fallback wants so a no-server fallback does not apply --provisional
    // defaults. When both --provisional and --unmeasured are passed, --unmeasured wins.
    let declared = want;
    let kept_fit = (!unmeasured).then(|| history::kept_fit(&key)).flatten();
    let (fallback_want, _) =
        history::size_memory(&measured, kept_fit, declared, container_mem_declared);
    if provisional && !unmeasured && options.cpus.is_none() {
        let (pmin, pmax) = PROVISIONAL_DEFAULT_CPUS.resolve(machine_cpus);
        want.cpu_min = pmin;
        want.cpu_max = pmax.min(machine_cpus.max(1));
    }
    let hist_mb;
    (want, hist_mb) = history::size_memory(&measured, kept_fit, want, container_mem_declared);
    if provisional && !unmeasured && !client_mem_declared && hist_mb.is_none() {
        want.mem_fixed = PROVISIONAL_DEFAULT_MEM_MB;
    }

    let group = std::env::var("NICELY_GROUP")
        .ok()
        .filter(|g| !g.is_empty() && !g.contains(char::is_whitespace))
        .or_else(moon_ancestor)
        .unwrap_or_else(|| std::process::id().to_string());

    // A nested task stays in its parent's scope: a scope of its own would be a sibling, and its
    // memory would escape the parent's measurement and MemoryMax. Its own cap is then the watchdog's.
    let nested = std::env::var_os("NICELY_PARENT").is_some();
    let top_level_linux = cfg!(target_os = "linux") && !nested;
    // Why a top-level Linux task can't have a scope though nothing turned scopes off.
    let no_scope = (top_level_linux && !cgroup_off())
        .then(no_user_manager)
        .flatten();
    let scoped = top_level_linux && !cgroup_off() && no_scope.is_none();
    // No cgroup of its own or its parent's: the kernel doesn't hold it to its grant.
    let unscoped = top_level_linux && !scoped;

    // Nested: ask the wrapper we run under; otherwise the server.
    let target = std::env::var_os("NICELY_PARENT").map_or_else(sock_path, PathBuf::from);
    // Fail closed if the target socket or our nested socket exceeds `sun_path` or `NAME_MAX` (43-16).
    let dir = runtime_dir();
    let sub = dir.join(format!("n{}.sock", std::process::id()));
    for sock_check in [&target, &sub] {
        if let Err(msg) = check_socket_path(sock_check) {
            eprintln!("nicely: {msg}");
            return 70;
        }
    }
    // The hand-off markers are for this wrapper alone, not for the command. (No threads yet.)
    let mut handed = std::env::var_os("NICELY_HANDOFF").map(|v| v.to_string_lossy().into_owned());
    unsafe { std::env::remove_var("NICELY_HANDOFF") };
    // A queued wrapper that handed off passes on its original arrival, for this one to re-ask with.
    let handed_arrival_ms = std::env::var("NICELY_REQUEUE")
        .ok()
        .and_then(|v| v.parse::<u64>().ok());
    unsafe { std::env::remove_var("NICELY_REQUEUE") };
    if let Some(ms) = handed_arrival_ms {
        handoff::REQUEUE_MS.store(ms, std::sync::atomic::Ordering::Relaxed);
    }
    unsafe { crate::supervise::take_handoff_no_job_control() };
    // A supervisor owns the server: nothing asks it to retire, and nothing starts one.
    let supervised = crate::config::supervised();
    let conn = loop {
        if !nested
            && handed.is_none()
            && let Some(rc) = hand_off(&target, required_ver, supervised)
        {
            return rc;
        }
        let conn = match UnixStream::connect(&target) {
            Err(_) if !nested && supervised => wait_for_server(&target),
            conn => conn,
        };
        match conn {
            Ok(s) if !nested => {
                // A server may have started after the lookup above or, for a request handed off,
                // replaced the one it was handed to: rediscover it.
                if let Some(id) = server_to_hand_to(&target, handed.as_deref()) {
                    drop(s);
                    if handed.take().is_some()
                        || handoff::incompatible_flag(required_ver, &id.version).is_some()
                    {
                        continue;
                    }
                    return exec_server_binary(&id);
                }
                break Ok(s);
            }
            Ok(s) => break Ok(s),
            Err(e) if nested || supervised => break Err(e),
            Err(_) => match autostart(&target, handed.as_deref(), required_ver) {
                AutostartOutcome::Connected(s) => break Ok(s),
                AutostartOutcome::HandOff(rc) => return rc,
                AutostartOutcome::Retry => {
                    handed = None;
                    continue;
                }
                AutostartOutcome::Failed(e) => break Err(e),
            },
        }
    };
    let task_id = resolve_task_id(nested, std::env::var("NICELY_TASK_ID").ok().as_deref());
    // Tags only label the record: bad ones are dropped with one warning, never failing the task.
    let tags = std::env::var("NICELY_TAGS").map_or_else(
        |_| String::new(),
        |raw| match crate::engine::wire::parse_tags(&raw) {
            Ok(_) => raw,
            Err(why) => {
                eprintln!("nicely: ignoring NICELY_TAGS: {why}");
                String::new()
            }
        },
    );
    let (stream, grant_reply) = match conn {
        Ok(mut s) => {
            let w = &want;
            let want_line = format!(
                "WANT {} {} {} {} {cls} {} {group} task={} run={} pid={} enforce={} wait=1 proto={}{}{}{}{}{}{}{}{}{}{} task_id={task_id}{}{}",
                w.cpu_min,
                w.cpu_max,
                w.mem_per_worker,
                w.mem_fixed,
                history::duration(&hist),
                enc(&task_label),
                enc(&run_label),
                std::process::id(),
                if scoped { "cgroup" } else { "watchdog" },
                crate::identity::PROTOCOL,
                mem_cap_key(w),
                hist_mb.map_or_else(String::new, |m| format!(" hist={m}")),
                history::cores(&measured).map_or_else(String::new, |c| format!(" cores={c}")),
                history::cap(&measured).map_or_else(String::new, |c| format!(" cap={c}")),
                history::peak_mc(&measured).map_or_else(String::new, |mc| format!(" peak_mc={mc}")),
                model_key(&history::model(&measured)),
                if container_mem_mb > 0 {
                    format!(" cmem={container_mem_mb}")
                } else {
                    String::new()
                },
                if container_mem_per_worker_mb > 0 {
                    format!(" cmem_pw={container_mem_per_worker_mb}")
                } else {
                    String::new()
                },
                if unmeasured { " unmeasured=1" } else { "" },
                if unscoped { " unscoped=1" } else { "" },
                std::env::var("T3CODE_THREAD_ID")
                    .map_or_else(|_| String::new(), |t| format!(" thread={}", enc(&t))),
                if tags.is_empty() {
                    String::new()
                } else {
                    format!(" tags={}", enc(&tags))
                }
            );
            // While it waits, the server says where it stands once a second; say so on stderr every
            // NICELY_WAIT_EVERY seconds (15), so whoever reads the output knows it's queued, not hung.
            let every = std::env::var("NICELY_WAIT_EVERY")
                .ok()
                .and_then(|v| v.parse().ok())
                .map_or(Duration::from_secs(15), Duration::from_secs_f64);
            let asked = std::time::Instant::now();
            let mut said: Option<std::time::Instant> = None;
            // How often the server went away while this task waited.
            let mut lost = 0;
            let arrived_ms = handed_arrival_ms.unwrap_or_else(|| now_ms() as u64);
            'ask: loop {
                // Re-asking after the server went away: keep the original place in the queue.
                if lost > 0 || handed_arrival_ms.is_some() {
                    let _ = writeln!(s, "{want_line} arrived_ms={arrived_ms}");
                } else {
                    let _ = writeln!(s, "{want_line}");
                }
                let mut r = BufReader::new(s.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    let n = r.read_line(&mut line).unwrap_or(0);
                    // The server stopped before granting (a supervisor restarting it, an upgrade): ask
                    // the one that replaces it with the original arrival, so the task keeps its place.
                    if n == 0 && !nested && lost < REQUEUES {
                        lost += 1;
                        handoff::REQUEUE_MS.store(arrived_ms, std::sync::atomic::Ordering::Relaxed);
                        eprintln!(
                            "nicely: the server went away while this task waited; asking again"
                        );
                        s = match reconnect(&target, supervised, handed.as_deref(), required_ver) {
                            Ok(s) => s,
                            Err(rc) => return rc,
                        };
                        continue 'ask;
                    }
                    match line.split_whitespace().collect::<Vec<_>>().as_slice() {
                        ["WAIT", kv @ ..] => {
                            if said.unwrap_or(asked).elapsed() >= every {
                                eprintln!("{}", wait_line(kv));
                                said = Some(std::time::Instant::now());
                            }
                        }
                        ["GRANT", ..] => match parse_grant_line(&line) {
                            Some(reply) => {
                                if let Some(kind) = reply.alone {
                                    eprintln!("nicely: warning: {}", kind.summary());
                                }
                                if said.is_some() {
                                    eprintln!(
                                        "nicely: granted {} cpu{} after {}",
                                        reply.grant.cpus,
                                        snapshot::mem(
                                            reply.grant.mem.saturating_add(reply.cmem_host_mb)
                                        ),
                                        snapshot::dur(asked.elapsed().as_secs_f64())
                                    );
                                }
                                break 'ask (Some(s), reply);
                            }
                            None => return refused(&line),
                        },
                        ["ERR", "unavailable", ..] => return unavailable(&line),
                        _ => return refused(&line),
                    }
                }
            }
        }
        Err(e) => {
            // System mode: a sandbox may hide the socket, so say which file named it.
            let from = crate::config::system()
                .filter(|_| !nested)
                .map_or_else(String::new, |sys| {
                    format!(" (set in {})", sys.file.display())
                });
            eprintln!(
                "nicely: no server at {}{from} ({e}): running ungoverned with {off_cpus} CPUs",
                target.display(),
            );
            let (grant, cmem_host_mb) = fallback_grant(
                &fallback_want,
                &declared,
                container_mem_mb,
                container_mem_per_worker_mb,
                off_cpus,
            );
            (
                None,
                GrantReply {
                    grant,
                    cmem_host_mb,
                    cmem_vm_mb: 0,
                    alone: None,
                    asked_client_mb: None,
                    mem_ceiling_mb: None,
                    host_pid: None,
                },
            )
        }
    };
    let grant = grant_reply.grant;
    let cmem_host_mb = grant_reply.cmem_host_mb;
    let cmem_vm_mb = grant_reply.cmem_vm_mb;
    if std::env::var_os("NICELY_VERBOSE").is_some() {
        if cmem_host_mb > 0 {
            eprintln!(
                "nicely: granted {} CPUs, {} MB (+ {} MB container) for {key:?}",
                grant.cpus, grant.mem, cmem_host_mb
            );
        } else if cmem_vm_mb > 0 {
            eprintln!(
                "nicely: granted {} CPUs, {} MB (+ {} MB container VM) for {key:?}",
                grant.cpus, grant.mem, cmem_vm_mb
            );
        } else {
            eprintln!(
                "nicely: granted {} CPUs, {} MB for {key:?}",
                grant.cpus, grant.mem
            );
        }
    }

    // Nested wrappers subdivide this grant; their records go up the way this grant came down.
    let _ = crate::private_runtime_dir();
    let _ = std::fs::remove_file(&sub);
    sweep_private_fifos(&sub);
    let nested_cmem_mb = cmem_host_mb.max(cmem_vm_mb);
    let nest = Arc::new((
        Mutex::new(Nested {
            free_cpu: grant.cpus,
            free_mem: grant.mem,
            free_cmem: nested_cmem_mb,
            queue: VecDeque::new(),
            next: 0,
            open: 0,
        }),
        Condvar::new(),
    ));
    let governed = stream.is_some();
    let up = Up {
        stream: Arc::new(Mutex::new(stream)),
        parent: task_label,
    };
    if let Ok(l) = UnixListener::bind(&sub) {
        let (nest, up) = (nest.clone(), up.clone());
        thread::spawn(move || serve_nested(l, grant, nested_cmem_mb, nest, up));
    }

    let n = grant.cpus.to_string();
    let mem = grant.mem.to_string();
    let mut argv = substitute(cmd, &n, &mem);
    // Named after this wrapper's host pid, from the server: a sandbox's pid namespace gives
    // another wrapper this one's own pid, and the server finds a task's units by the host pid.
    let unit_pid = grant_reply
        .host_pid
        .unwrap_or_else(|| std::process::id() as i32);
    let unit = format!("nicely-{unit_pid}");
    // The hard memory limit, MB; 0: none.
    // Never kill a job for exceeding a booking the machine couldn't hold: when an oversize job
    // runs alone and its grant was clamped to the budget, compute its cap from what it ASKED for
    // at its lowest width, bounded on Linux by the host's hard memory ceiling if one exists.
    // On a Linux task slice, client processes and containers share the slice's MemoryMax, so the
    // slice cap covers client + host-booked container memory (`cap_mb(asked_client + asked_cmem)`).
    // Without a slice (macOS watchdog, or Linux without a slice), enforcement covers only the
    // client's process tree while containers get their own `--memory` cap via
    // `NICELY_CONTAINER_ARGS`, so the client cap stays `cap_mb(asked_client)`.
    let declared_cmem_at_grant =
        container_mem_at(container_mem_mb, container_mem_per_worker_mb, grant.cpus);
    let (cap_client_mb, cap_cmem_host_mb) =
        effective_grant_mem(&grant_reply, declared_cmem_at_grant);
    let cap_host_mb = cap_client_mb.saturating_add(cap_cmem_host_mb);
    let slice_cap = hard_cap_mb(
        true,
        client_mem_declared,
        cap_client_mb,
        cap_cmem_host_mb,
        grant_reply.mem_ceiling_mb,
    );
    // A hard CPU ceiling at the grant (cpu.max). NICELY_CPU_LIMIT=none leaves CPU to the worker
    // count alone, so a task may use cores that sit idle.
    let cpu_limit = std::env::var("NICELY_CPU_LIMIT").as_deref() != Ok("none");
    // The grant's limits go on a slice of the task's own, with CMD's scope in it, so work CMD hands
    // to a daemon placed there (`docker create --cgroup-parent "$NICELY_CGROUP_PARENT"`) is capped
    // and measured with the task. (`-` nests slices, hence `_`.) Without one, the scope has them.
    let slice = format!("nicely_{unit_pid}.slice");
    if scoped {
        sweep_stale_slices();
    }
    // Held from before the slice is made until it is torn down: the user's sweep stops only a slice
    // whose lock it can take (ADR 0002 §5).
    let slice_lock = scoped
        .then(|| slice::LifetimeLock::take(&slice::lock_path(&slice)).ok())
        .flatten();
    let sliced = slice_lock.is_some() && start_slice(&slice, grant.cpus, slice_cap, cpu_limit);
    // No command runs before the server holds the slice's kill handle, and CMD starts through a
    // launch gate, so a wrapper that dies first leaves nothing to start late (ADR 0002 §4).
    let registered = if sliced && governed {
        up.register_kill_handle(&slice, unit_pid)
    } else {
        slice::Registration::Refused
    };
    if registered == slice::Registration::Lost {
        stop_slice(&slice);
        drop(slice_lock);
        eprintln!(
            "nicely: the server went away before {} started, so nothing would stop what it leaves \
             behind; not starting it",
            argv[0]
        );
        return 70;
    }
    // Without a gate, a wrapper that dies before CMD enters the slice could leave it starting
    // after the server has seen the slice empty and released its charge.
    let gate = match registered {
        slice::Registration::Kept => match slice::Gate::new() {
            Ok(gate) => Some(gate),
            Err(err) => {
                stop_slice(&slice);
                drop(slice_lock);
                eprintln!(
                    "nicely: cannot make the launch gate for {} ({err}), so nothing would keep it \
                     from starting after this wrapper is gone; not starting it",
                    argv[0]
                );
                return 70;
            }
        },
        _ => None,
    };
    let (cap, cap_grant_mb) = if sliced {
        (slice_cap, cap_host_mb)
    } else {
        (
            hard_cap_mb(
                false,
                client_mem_declared,
                cap_client_mb,
                cap_cmem_host_mb,
                grant_reply.mem_ceiling_mb,
            ),
            cap_client_mb,
        )
    };
    if scoped {
        let mut pre: Vec<String> = ["systemd-run", "--user", "--scope", "-q", "--unit", &unit]
            .map(String::from)
            .into();
        if sliced {
            pre.push(format!("--slice={slice}"));
        } else if cpu_limit {
            pre.extend(["-p".to_string(), format!("CPUQuota={}%", grant.cpus * 100)]);
        }
        if cap > 0 && !sliced {
            for p in [format!("MemoryMax={cap}M"), "MemorySwapMax=0".into()] {
                pre.extend(["-p".to_string(), p]);
            }
        }
        pre.push("--".into());
        if let Some(gate) = &gate {
            pre.extend(gate.launcher());
        }
        // Chromium moves itself into a scope of its own over the session bus, escaping the limits;
        // without a bus it stays. (systemd-run itself needs the bus, so this goes on CMD only.)
        pre.extend(["env", "DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent"].map(String::from));
        argv.splice(0..0, pre);
    }
    let mut c = Command::new(&argv[0]);
    if let Some(gate) = &gate {
        gate.pass_to(&mut c);
    }
    c.args(&argv[1..])
        .env("NICELY_CPUS", &n)
        .env("NICELY_WORKERS", &n)
        .env("NICELY_MEM_MB", &mem)
        .env("NICELY_PARENT", &sub)
        .env("NICELY_GROUP", &group);
    if let Some(pk) = crate::runtime::sampler::proc_key_of(std::process::id() as i32) {
        c.env("NICELY_PARENT_START", pk.start_time.to_string());
    } else {
        c.env_remove("NICELY_PARENT_START");
    }
    if scoped {
        c.env("DBUS_SESSION_BUS_ADDRESS", user_bus()); // for systemd-run; CMD goes without (`env`)
    }
    // A nested task keeps its parent's: its containers count in the parent's grant, as it does.
    if sliced {
        c.env("NICELY_CGROUP_PARENT", &slice);
    } else if !nested {
        c.env_remove("NICELY_CGROUP_PARENT");
    }
    if !governed {
        c.env_remove("NICELY_CONTAINER_ARGS");
        c.env_remove("NICELY_TASK_ID");
    } else if !nested {
        let cmem_for_cap = if container_mem_declared {
            declared_cmem_at_grant.max(cap_cmem_host_mb).max(cmem_vm_mb)
        } else {
            0
        };
        let container_cap = container_cap_mb(cmem_for_cap, cap, grant_reply.mem_ceiling_mb);
        c.env("NICELY_TASK_ID", &task_id);
        c.env(
            "NICELY_CONTAINER_ARGS",
            container_args(sliced.then_some(slice.as_str()), container_cap, &task_id),
        );
    } else {
        c.env("NICELY_TASK_ID", &task_id);
    }

    // Every 200 ms: the task's memory (Linux: its slice's memory.peak, containers in it included,
    // plus CMD's scope peak so folded --container-mem history stays client-only, else its scope's,
    // which is gone with the scope; otherwise its process tree plus process group, phys_footprint
    // on macOS). Without a cgroup this is also the enforcement: past the cap the whole task is
    // killed. Its CPU time likewise: the slice's or scope's cpu.stat, else the tree's own plus
    // reaped children's time.
    let peak = Arc::new(AtomicU64::new(0));
    let scope_peak = Arc::new(AtomicU64::new(0));
    let cpu_ms = Arc::new(AtomicU64::new(0));
    let peak_mc = Arc::new(AtomicU64::new(0));
    let throttled_usec = Arc::new(AtomicU64::new(0));
    let throttled_seen = Arc::new(AtomicBool::new(false));
    let over = Arc::new(AtomicBool::new(false));
    let sampler_done = Arc::new(AtomicBool::new(false));
    let twin = Arc::new(Mutex::new(
        crate::runtime::sampler::RootfulTwinTracker::new(Path::new("/sys/fs/cgroup"), unit_pid),
    ));
    let watch = {
        let (
            peak,
            scope_peak,
            cpu_ms,
            peak_mc,
            throttled_usec,
            throttled_seen,
            over,
            sampler_done,
            twin,
        ) = (
            peak.clone(),
            scope_peak.clone(),
            cpu_ms.clone(),
            peak_mc.clone(),
            throttled_usec.clone(),
            throttled_seen.clone(),
            over.clone(),
            sampler_done.clone(),
            twin.clone(),
        );
        let cg = cgroup(sliced, unit_pid);
        let scope_cg = sliced.then(|| scope_cgroup(unit_pid));
        move |child_pid: i32, own_pgrp: bool| {
            // From launch, not from when the sampler first gets a CPU: a startup burst counts.
            let mut window = PeakWindow::new(std::time::Instant::now());
            thread::spawn(move || {
                loop {
                    if sampler_done.load(Relaxed) {
                        break;
                    }
                    let mb = if scoped {
                        let (ms, mb, thr) = if sliced {
                            let mut t = twin.lock().unwrap_or_else(|e| e.into_inner());
                            sample_sliced(Path::new(&cg), &mut t)
                        } else {
                            cgroup_usage(&cg)
                        };
                        cpu_ms.fetch_max(ms, Relaxed);
                        if let Some(us) = thr {
                            throttled_usec.fetch_max(us, Relaxed);
                            throttled_seen.store(true, Relaxed);
                        }
                        if let Some(ref scg) = scope_cg {
                            scope_peak.fetch_max(cgroup_mem_peak_mb(scg), Relaxed);
                        }
                        mb
                    } else {
                        let (kb, cpu, pids) = task_usage(child_pid, own_pgrp);
                        cpu_ms.fetch_max((cpu * 1000.0) as u64, Relaxed);
                        let own_peak = crate::runtime::sampler::largest_peak_kb(&pids);
                        if cap > 0 && (kb >> 10) as usize > cap && !over.swap(true, Relaxed) {
                            if own_pgrp {
                                unsafe { libc::killpg(child_pid, libc::SIGKILL) };
                            }
                            for p in pids {
                                unsafe { libc::kill(p, libc::SIGKILL) };
                            }
                        }
                        kb.max(own_peak) >> 10
                    };
                    peak.fetch_max(mb, Relaxed);
                    if let Some(mc) =
                        window.observe(std::time::Instant::now(), cpu_ms.load(Relaxed))
                    {
                        peak_mc.fetch_max(mc, Relaxed);
                    }
                    thread::sleep(Duration::from_millis(200));
                }
            });
        }
    };
    if let Some(why) = &no_scope {
        eprintln!(
            "nicely: {why}: running without a systemd scope, so the kernel won't hold this task to \
             its grant (NICELY_CGROUP=0 runs so without this warning)"
        );
    }
    let reaped_before = reaped_peak_mb();
    let reaped_cpu_before = reaped_cpu_ms();
    let run_start_wall_ms = now_ms() as u64;
    let started = std::time::Instant::now();
    // This wrapper and its descendants write complete lines to the same connection.
    let Some(outcome) = supervise(
        c,
        move |pid, own_pgrp| {
            if let Some(gate) = gate {
                gate.open();
            }
            watch(pid, own_pgrp)
        },
        |line| up.send(line),
    ) else {
        std::process::exit(127)
    };
    let mut rc = outcome.rc;
    let stopped = outcome.cancelled;
    let stopped_sig = outcome.stopped_sig;
    let dur_ms = started.elapsed().as_millis() as u64;
    let run_end_wall_ms = now_ms() as u64;
    // Before this wrapper reaps any child of its own (systemctl, below).
    let reaped_cpu = reaped_cpu_ms().saturating_sub(reaped_cpu_before);
    // Nested wrappers have exited with the task: let their records go up before this one closes.
    // (Bounded: a daemon the task left behind may keep a nested grant.)
    let _ = nest
        .1
        .wait_timeout_while(nest.0.lock().unwrap(), Duration::from_secs(5), |n| {
            n.open > 0
        });
    let _ = std::fs::remove_file(&sub);
    sweep_private_fifos(&sub);
    // Linux without a scope: the sampler can miss a short peak on a busy machine; the kernel's
    // high-water mark for the reaped tree can't. It's the largest single process, a floor under the
    // tree's peak, and it survives exec, so it counts only if it rose during the task. In a scope,
    // memory.peak is already the kernel's high-water mark, of what was charged to the task; resident
    // size would add file pages charged elsewhere. macOS: resident size counts clean file pages,
    // which phys_footprint leaves out; there the sampler reads each process's own high-water mark
    // instead (largest_peak_kb).
    let reaped = if cfg!(target_os = "macos") || scoped {
        0
    } else {
        Some(reaped_peak_mb())
            .filter(|&r| r > reaped_before)
            .unwrap_or(0)
    };
    sampler_done.store(true, Relaxed);
    // The slice outlives CMD: read it last, then stop it, and with it any work left in it (a
    // container still running would go on using a grant that's been given back). On an unclean
    // close (e.g. SIGKILL), the server kills what is in the slice through its kill handle; a
    // server of the slice's own user also stops it (reap_task_slice), and otherwise the user's
    // next wrapper stops it once empty (sweep_stale_slices).
    let (slice_oom, twin_detected, container_left_running) = if sliced {
        let cg = cgroup(true, unit_pid);
        let (ms, mb, thr, detected, leftovers) = {
            let mut t = twin.lock().unwrap_or_else(|e| e.into_inner());
            let (ms, mb, thr) = sample_sliced(Path::new(&cg), &mut t);
            let detected = t.detected();
            let leftovers = t.leftover_containers();
            (ms, mb, thr, detected, leftovers)
        };
        cpu_ms.fetch_max(ms, Relaxed);
        peak.fetch_max(mb, Relaxed);
        if let Some(us) = thr {
            throttled_usec.fetch_max(us, Relaxed);
            throttled_seen.store(true, Relaxed);
        }
        if leftovers.0 {
            eprintln!("{}", format_leftover_warning(&slice, &leftovers.1));
        }
        let oom = std::fs::read_to_string(format!("{cg}/memory.events")).is_ok_and(|v| {
            v.lines()
                .any(|l| l.strip_prefix("oom_kill ").is_some_and(|n| n != "0"))
        });
        // SIGKILL first: `stop` alone waits out each unit's stop timeout (90 s) for a container
        // whose PID 1 ignores the SIGTERM. (cgroup.kill: Linux 5.14+; older, just the wait.)
        let _ = std::fs::write(format!("{cg}/cgroup.kill"), "1");
        stop_slice(&slice);
        (oom, detected, leftovers.0)
    } else {
        (false, false, false)
    };
    drop(slice_lock);
    let peak = peak
        .load(Relaxed)
        .max(reaped)
        .max(outcome.leader_peak_kb >> 10);
    let kernel_oom = (scoped && oom_killed(&unit)) || slice_oom;
    // Without a cap, nothing of nicely's killed it: the machine ran out of memory.
    let killed = over.load(Relaxed) || (cap > 0 && kernel_oom);
    if kernel_oom && cap == 0 {
        eprintln!("nicely: the kernel OOM-killed in the task (no memory declared, so no cap)");
    }
    if killed {
        // Otherwise it looks like a flaky test: say why it died.
        let shown = if peak > 0 {
            format!("{peak} MB")
        } else {
            format!(">= {cap} MB")
        };
        eprintln!(
            "nicely: killed, exceeded memory grant {cap_grant_mb} MB (cap {cap} MB, peak {shown})"
        );
        rc = if rc == 0 { 137 } else { rc };
        up.send(&format!(
            "OOM {cap_grant_mb} {cap} {}",
            peak.max(cap as u64)
        ));
    }
    let reported_peak = if killed { peak.max(cap as u64) } else { peak };
    // The kernel's count for the reaped command and the descendants it waited for is exact, and
    // has the last moments the sampler missed; the sampler has descendants nobody waited for.
    let cpu_ms = cpu_ms.load(Relaxed).max(reaped_cpu);
    // A run shorter than a window is its own: its average.
    let peak_mc = peak_mc.load(Relaxed).max(cpu_ms * 1000 / dur_ms.max(1));
    let scope_peak_mb = scope_peak.load(Relaxed);
    let container_peak_mb =
        observed_container_peak_mb(sliced, container_mem_declared, peak, scope_peak_mb);
    // Additive lines older hops ignore (CONTRIBUTING: versions on one machine).
    up.send(&format!("CPU {cpu_ms}"));
    up.send(&format!("PEAK_MC {peak_mc}"));
    if throttled_seen.load(Relaxed) {
        up.send(&format!("THROTTLED_USEC {}", throttled_usec.load(Relaxed)));
    }
    if let Some(cmb) = container_peak_mb {
        up.send(&format!("CONTAINER_PEAK_MB {cmb}"));
    }
    if twin_detected {
        up.send("CONTAINER_CGROUP rootful-twin");
    }
    if container_left_running {
        up.send("CONTAINER_LEFT_RUNNING 1");
    }
    up.send(&format!("EXIT {rc} {reported_peak}"));
    let (daemon_peak_mb, daemon_shared, daemon_anon_peak_mb) = if unmeasured && !nested {
        up.finish_and_read_daemon_stats()
    } else {
        (None, None, None)
    };
    let (mb, client_only) = history_for_run(
        sliced,
        &grant_reply,
        declared_cmem_at_grant,
        peak,
        scope_peak_mb,
        killed,
        cap,
    );
    let workers = grant.cpus;
    // A run torn down because CMD stopped (SIGTTIN/SIGTTOU/SIGSTOP/SIGTSTP) must never feed
    // sizing: omit it from the memory history ring, width fit, duration estimate, and probe.
    if stopped_sig.is_none() {
        history::record(
            &key,
            history::Run {
                failed: !killed && (rc != 0 || stopped),
                unmeasured,
                client_only,
                workers,
                mb,
                killed,
                dur_ms,
                cpu_ms: Some(cpu_ms),
                peak_mc: Some(peak_mc),
                container_peak_mb,
                daemon_peak_mb,
                daemon_anon_peak_mb,
                daemon_shared,
                rootful_twin: twin_detected,
            },
        );
        if crate::probe::should_probe(crate::probe::ProbeGate {
            governed,
            probe_disabled,
            provisional,
            unmeasured,
            any_sizing_declared,
            has_named_key,
            had_measured_history,
        }) {
            let platform = if cfg!(target_os = "macos") {
                crate::probe::ProbePlatform::MacOs
            } else if sliced {
                crate::probe::ProbePlatform::LinuxSliced
            } else {
                crate::probe::ProbePlatform::LinuxUnsliced
            };
            let requested_cpus_max = hist_cap.map_or(want.cpu_max, |c| {
                want.cpu_max.min((c.ceil() as usize).max(want.cpu_min))
            });
            let (outside_cores, mem_pressure) = crate::probe::recent_sample_load(
                &crate::record_dir(),
                run_start_wall_ms,
                run_end_wall_ms,
            );
            let proposal = crate::probe::evaluate(&crate::probe::ProbeInput {
                key,
                cmd: cmd.clone(),
                platform,
                machine_cpus,
                requested_cpus_max,
                granted_cpus: grant.cpus,
                dur_ms,
                cpu_ms,
                peak_mc,
                slice_peak_mb: peak,
                scope_peak_mb: if sliced { scope_peak_mb } else { peak },
                throttled_usec: throttled_seen
                    .load(Relaxed)
                    .then(|| throttled_usec.load(Relaxed)),
                outside_cores,
                mem_pressure,
            });
            if probe_json {
                eprintln!("{}", proposal.format_json());
            } else {
                eprintln!("{}", proposal.format_text());
            }
        }
    }
    rc
}

/// The request: the declaration, its memory raised to what recent runs measured
/// (`history::size_memory`), which never lowers the declared booking across the declared CPU range.
/// A task that declared no memory (0) asks for what it measured. When `client_only` is true
/// (`--container-mem` declared), only runs with `client_only == true` size memory so containers
/// are not double-counted. Otherwise only runs with `client_only == false` size memory so
/// undeclared containers are not under-booked. Also returns the history estimate itself, or `None`
/// when no matching history exists. Uses no kept fit ([`history::kept_fit`]): for tests and the
/// simulator; the wrapper calls `history::size_memory` with the key's kept fit.
#[cfg(test)]
pub(crate) fn sized(want: Want, h: &[history::Run], client_only: bool) -> (Want, Option<usize>) {
    history::size_memory(h, None, want, client_only)
}

/// The WANT line's optional booking ceiling key: `" mem_cap_mb=N"`, or nothing when uncapped.
pub(crate) fn mem_cap_key(w: &Want) -> String {
    w.mem_cap
        .filter(|&c| c > 0)
        .map_or_else(String::new, |cap| format!(" mem_cap_mb={cap}"))
}

/// The WANT line's model key: " model=serial:work:spread,..." per run, or nothing.
pub(crate) fn model_key(m: &[(u64, u64, f64)]) -> String {
    let runs: Vec<String> = m.iter().map(|(s, p, w)| format!("{s}:{p}:{w}")).collect();
    if runs.is_empty() {
        String::new()
    } else {
        format!(" model={}", runs.join(","))
    }
}

/// The most cores a task keeps busy at once over a `PEAK_WINDOW`, from its cumulative CPU time.
struct PeakWindow(VecDeque<(std::time::Instant, u64)>);

impl PeakWindow {
    /// Counting from `start`, with no CPU time yet, so a burst at startup is measured too.
    fn new(start: std::time::Instant) -> Self {
        PeakWindow(VecDeque::from([(start, 0)]))
    }
    /// The milli-cores over the latest window ending `now`, at `total` ms of CPU time: from the
    /// latest sample at least `PEAK_WINDOW` old; None until one is.
    fn observe(&mut self, now: std::time::Instant, total: u64) -> Option<u64> {
        let w = &mut self.0;
        w.push_back((now, total));
        while w.len() > 1 && now - w[1].0 >= PEAK_WINDOW {
            w.pop_front();
        }
        let (t0, c0) = w[0];
        let ms = (now - t0).as_millis() as u64;
        (now - t0 >= PEAK_WINDOW).then(|| total.saturating_sub(c0) * 1000 / ms)
    }
}

/// What a run's peak cores are averaged over: the server's window for the load on the machine, so
/// a learned limit and the load it is compared with mean the same thing.
const PEAK_WINDOW: Duration = Duration::from_secs(1);

/// Validates a Unix domain socket path against `sizeof(sockaddr_un.sun_path)` and `NAME_MAX`
/// before connecting or creating anything (43-16).
pub(crate) fn check_socket_path(path: &Path) -> Result<(), String> {
    use std::os::unix::ffi::OsStrExt;
    let sun_limit = {
        let dummy: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        std::mem::size_of_val(&dummy.sun_path)
    };
    let bytes = path.as_os_str().as_bytes();
    if bytes.len() >= sun_limit {
        return Err(format!(
            "socket path {} is {} bytes (limit is {} bytes)",
            path.display(),
            bytes.len(),
            sun_limit - 1
        ));
    }
    for comp in path.components() {
        let clen = comp.as_os_str().as_bytes().len();
        if clen > 255 {
            return Err(format!(
                "socket path {} has a component of {clen} bytes (limit is 255 bytes)",
                path.display()
            ));
        }
    }
    Ok(())
}

/// For `nicely serve --supervised`: retires the unsupervised server on `sock` if it's idle. False
/// if it stays: busy, supervised itself, or unknown.
pub fn took_over(sock: &Path) -> bool {
    let Some(id) = crate::identity::live(sock) else {
        return false;
    };
    if id.supervised || handoff::server_predates_shutdown_if_idle(&id.version) || !retired(sock) {
        return false;
    }
    eprintln!(
        "nicely: took over from the idle server (pid {}, nicely {})",
        id.pid, id.version
    );
    true
}

pub(super) enum RetireOutcome {
    /// Server replied `BYE` and released its lock.
    Retired,
    /// Server replied `BUSY`: tasks or other clients are still active.
    Busy,
    /// Read timed out before the server replied (for example, a heavily loaded server).
    TimedOut,
    /// Could not connect or peer closed without a reply (server exiting or gone).
    Disconnected,
    /// Server refused permanently (`SUPERVISED` or another unexpected reply).
    Refused,
}

fn retire_read_timeout() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NICELY_TEST_RETIRE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms);
    }
    Duration::from_secs(30)
}

/// Sends `SHUTDOWN_IF_IDLE` to the server on `sock`. If the server replies `BYE`, waits for its
/// process to exit and release `<sock>.lock` before returning [`RetireOutcome::Retired`].
/// Returns [`RetireOutcome::TimedOut`] when the read times out so callers can keep waiting on a
/// loaded server, and [`RetireOutcome::Refused`] on `SUPERVISED` or any unknown reply.
pub(super) fn try_retire(sock: &Path) -> RetireOutcome {
    let Ok(mut s) = UnixStream::connect(sock) else {
        return RetireOutcome::Disconnected;
    };
    let _ = s.set_read_timeout(Some(retire_read_timeout()));
    if writeln!(s, "SHUTDOWN_IF_IDLE").is_err() {
        return RetireOutcome::Disconnected;
    }
    let mut reply = String::new();
    match BufReader::new(s).read_line(&mut reply) {
        Ok(0) => return RetireOutcome::Disconnected,
        Ok(_) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            return RetireOutcome::TimedOut;
        }
        Err(_) => return RetireOutcome::Disconnected,
    }
    match reply.trim() {
        "BYE" => {
            // The server releases `<sock>.lock` when its process exits; wait for that so the
            // replacement server can take the lock immediately.
            if let Ok(lock) = File::open(sock.with_extension("lock")) {
                let t = Instant::now();
                while unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } != 0
                    && t.elapsed() < Duration::from_secs(30)
                {
                    thread::sleep(Duration::from_millis(20));
                }
            }
            RetireOutcome::Retired
        }
        "BUSY" => RetireOutcome::Busy,
        _ => RetireOutcome::Refused,
    }
}

/// Asks the server to exit if it's idle, and waits until it has (its lock is free). False if it
/// stays: busy, supervised, or a version that doesn't know the request.
fn retired(sock: &Path) -> bool {
    matches!(try_retire(sock), RetireOutcome::Retired)
}

const PROBE_MAX_BYTES: usize = 64 * 1024;
const FAIL_MARKER_TTL_SECS: u64 = 15;

fn probe_deadline() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NICELY_TEST_DEADLINE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms);
    }
    Duration::from_secs(5)
}

fn start_timeout() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NICELY_TEST_START_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms);
    }
    Duration::from_secs(30)
}

/// Outcome of a bounded subprocess probe, distinguishing wall-clock timeout from fast failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Ok(String),
    TimedOut,
    Failed,
}

/// Runs a probe command in its own process group with a strict wall deadline and output cap;
/// does not wait on lingering child helpers that keep stdout open after the probe exits (43-4, 43-5).
pub(crate) fn run_bounded_probe_outcome(
    mut cmd: Command,
    deadline: Instant,
    max_bytes: usize,
) -> ProbeOutcome {
    if Instant::now() >= deadline {
        return ProbeOutcome::TimedOut;
    }
    let Ok(mut child) = cmd
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    else {
        return ProbeOutcome::Failed;
    };
    let pgid = child.id() as i32;
    let Some(stdout) = child.stdout.take() else {
        return ProbeOutcome::Failed;
    };
    let fd = stdout.as_raw_fd();
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFL);
        libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK);
    }

    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    let mut overflow = false;

    let drain_nonblock = |fd: i32, out: &mut Vec<u8>, buf: &mut [u8], overflow: &mut bool| {
        loop {
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n > 0 {
                let n = n as usize;
                if out.len().saturating_add(n) > max_bytes {
                    *overflow = true;
                    break;
                }
                out.extend_from_slice(&buf[..n]);
            } else {
                break;
            }
        }
    };

    let status = loop {
        drain_nonblock(fd, &mut out, &mut buf, &mut overflow);
        if overflow {
            unsafe { libc::killpg(pgid, libc::SIGKILL) };
            let _ = child.wait();
            return ProbeOutcome::Failed;
        }
        if Instant::now() >= deadline {
            unsafe { libc::killpg(pgid, libc::SIGKILL) };
            let _ = child.wait();
            return ProbeOutcome::TimedOut;
        }
        match child.try_wait() {
            Ok(Some(st)) => {
                // One final non-blocking drain of bytes written before exit (ignoring lingering helpers).
                drain_nonblock(fd, &mut out, &mut buf, &mut overflow);
                unsafe { libc::killpg(pgid, libc::SIGKILL) };
                break st;
            }
            Ok(None) => {
                let rem = deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(20));
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                unsafe { libc::poll(&mut pfd, 1, rem.as_millis() as i32) };
            }
            Err(_) => {
                unsafe { libc::killpg(pgid, libc::SIGKILL) };
                let _ = child.wait();
                return ProbeOutcome::Failed;
            }
        }
    };

    if overflow || !status.success() {
        return ProbeOutcome::Failed;
    }
    if Instant::now() > deadline {
        return ProbeOutcome::TimedOut;
    }
    match String::from_utf8(out) {
        Ok(s) => ProbeOutcome::Ok(s),
        Err(_) => ProbeOutcome::Failed,
    }
}

/// Runs a probe command in its own process group with a strict wall deadline and 64 KiB output
/// cap; does not wait on lingering child helpers that keep stdout open after the probe exits (43-4, 43-5).
pub(crate) fn run_bounded_probe(
    cmd: Command,
    deadline: Instant,
    max_bytes: usize,
) -> Option<String> {
    match run_bounded_probe_outcome(cmd, deadline, max_bytes) {
        ProbeOutcome::Ok(out) => Some(out),
        ProbeOutcome::TimedOut | ProbeOutcome::Failed => None,
    }
}

fn fnv1a_hash(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn mise_env_fingerprint(home: &Path) -> String {
    let mut parts = vec![format!("HOME={}", home.display())];
    for key in [
        "MISE_DATA_DIR",
        "MISE_CONFIG_DIR",
        "MISE_CACHE_DIR",
        "MISE_STATE_DIR",
        "MISE_GLOBAL_CONFIG_FILE",
    ] {
        if let Ok(v) = std::env::var(key) {
            parts.push(format!("{key}={v}"));
        }
    }
    #[cfg(debug_assertions)]
    if let Ok(v) = std::env::var("NICELY_TEST_MISE") {
        parts.push(format!("TEST_MISE={v}"));
    }
    // Include mtimes of common global mise config paths so config edits recover immediately.
    let cfg_dir = std::env::var_os("MISE_CONFIG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config/mise"));
    for candidate in [
        cfg_dir.join("config.toml"),
        home.join(".tool-versions"),
        std::env::var_os("MISE_GLOBAL_CONFIG_FILE")
            .map(PathBuf::from)
            .unwrap_or_default(),
    ] {
        if !candidate.as_os_str().is_empty()
            && let Ok(m) = std::fs::metadata(&candidate)
            && let Ok(mt) = m.modified()
            && let Ok(dur) = mt.duration_since(std::time::UNIX_EPOCH)
        {
            parts.push(format!("mt:{}={}", candidate.display(), dur.as_nanos()));
        }
    }
    format!("{:016x}", fnv1a_hash(&parts.join("|")))
}

fn fail_marker_path(sock: &Path, key: &str) -> PathBuf {
    let h = fnv1a_hash(&format!("{}|{key}", sock.display()));
    crate::state_dir().join(format!("autostart-fail-{h:016x}.marker"))
}

fn fail_marker_active(sock: &Path, key: &str) -> bool {
    let p = fail_marker_path(sock, key);
    let Ok(m) = std::fs::metadata(&p) else {
        return false;
    };
    let Ok(mt) = m.modified() else {
        return false;
    };
    mt.elapsed()
        .is_ok_and(|age| age < Duration::from_secs(FAIL_MARKER_TTL_SECS))
}

fn write_fail_marker(sock: &Path, key: &str) {
    let p = fail_marker_path(sock, key);
    if let Some(parent) = p.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(&p, key.as_bytes());
}

/// Probes `mise which nicely` from `$HOME` with sanitized `MISE_*` env and verifies the returned
/// single absolute executable path reports a newer `nicely X.Y.Z` version (43-1..43-7).
fn find_default_binary(sock: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::PermissionsExt;

    let home = std::env::var_os("HOME").map(PathBuf::from)?;
    if home.as_os_str().is_empty() || !home.is_dir() {
        return None;
    }

    let lookup_key = format!("lookup_failed:{}", mise_env_fingerprint(&home));
    if fail_marker_active(sock, &lookup_key) {
        return None;
    }

    let deadline = Instant::now() + probe_deadline();
    let mise_bin = {
        #[cfg(debug_assertions)]
        let test_mise = std::env::var("NICELY_TEST_MISE")
            .ok()
            .filter(|v| !v.is_empty());
        #[cfg(not(debug_assertions))]
        let test_mise: Option<String> = None;
        test_mise.unwrap_or_else(|| "mise".to_string())
    };

    let mut c = Command::new(&mise_bin);
    c.args(["which", "nicely"]).current_dir(&home);
    // Clear every MISE_* except the five data/config/cache/state vars, and disable auto-install.
    for (k, _) in std::env::vars_os() {
        let ks = k.to_string_lossy();
        if ks.starts_with("MISE_")
            && !matches!(
                ks.as_ref(),
                "MISE_DATA_DIR"
                    | "MISE_CONFIG_DIR"
                    | "MISE_CACHE_DIR"
                    | "MISE_STATE_DIR"
                    | "MISE_GLOBAL_CONFIG_FILE"
            )
        {
            c.env_remove(&k);
        }
    }
    c.env("MISE_AUTO_INSTALL", "0");

    let Some(which_out) = run_bounded_probe(c, deadline, PROBE_MAX_BYTES) else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    let trimmed = which_out.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() || trimmed.contains('\n') || trimmed.contains('\r') {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let cand = PathBuf::from(trimmed);
    if !cand.is_absolute() {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let Ok(meta) = std::fs::metadata(&cand) else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    if !meta.is_file() || (meta.permissions().mode() & 0o111) == 0 {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let cand_canon = cand.canonicalize().ok()?;
    let me_canon = std::env::current_exe().ok()?.canonicalize().ok()?;
    if cand_canon == me_canon {
        return None;
    }

    // Probe `<candidate> --version` within the same 5 s deadline.
    let mut vc = Command::new(&cand_canon);
    vc.arg("--version");
    let Some(ver_out) = run_bounded_probe(vc, deadline, PROBE_MAX_BYTES) else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    let ver_line = ver_out.trim_end_matches(['\r', '\n']);
    if ver_line.contains('\n') || ver_line.contains('\r') {
        write_fail_marker(sock, &lookup_key);
        return None;
    }
    let Some(cand_ver) = ver_line.strip_prefix("nicely ") else {
        write_fail_marker(sock, &lookup_key);
        return None;
    };
    let my_ver = crate::identity::current_version();
    if !crate::identity::newer(cand_ver, &my_ver) {
        return None;
    }
    Some(cand_canon)
}

enum AutostartOutcome {
    Connected(UnixStream),
    HandOff(i32),
    /// Another older server won the start race and predates a flag in this request; loop back
    /// through `hand_off` to wait/retire or refuse instead of handing off.
    Retry,
    Failed(io::Error),
}

fn spawn_and_wait(
    exe: &Path,
    sock: &Path,
    log: &Path,
    args: &str,
    source: crate::engine::types::ServeArgsSource,
) -> io::Result<UnixStream> {
    let mut c = if server_scope() {
        let mut c = Command::new("systemd-run");
        c.args(["--user", "--scope", "-q", "--collect", "--unit"])
            .arg(format!("nicely-serve-{}", std::process::id()))
            .arg("--")
            .arg(exe)
            .env("DBUS_SESSION_BUS_ADDRESS", user_bus());
        c
    } else {
        Command::new(exe)
    };
    let stderr_file = OpenOptions::new().create(true).append(true).open(log)?;
    c.arg("serve")
        .args(args.split_whitespace())
        .env(crate::config::SERVE_ARGS_SOURCE_ENV, source.as_str())
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr_file);
    unsafe {
        c.pre_exec(|| {
            libc::setsid();
            Ok(())
        })
    };
    let mut server = c.spawn()?;
    let timeout = start_timeout();
    let t = Instant::now();
    let mut exited_code: Option<i32> = None;
    loop {
        if let Ok(s) = UnixStream::connect(sock) {
            return Ok(s);
        }
        if exited_code.is_none() {
            match server.try_wait() {
                Ok(Some(st)) => {
                    let code = st.code();
                    if code == Some(75) || code == Some(0) {
                        // Exit 75: another server holds the lock — keep polling for incumbent (43-15).
                        // Exit 0: daemonized / forked server (43-11) — keep polling for socket.
                        exited_code = code;
                    } else {
                        return Err(io::Error::other(format!(
                            "the server it started exited ({st}); see {}",
                            log.display()
                        )));
                    }
                }
                Ok(None) => {}
                Err(e) => return Err(e),
            }
        }
        if t.elapsed() > timeout {
            if exited_code.is_none() {
                let _ = server.kill();
                let _ = server.wait();
            }
            return Err(io::Error::other(
                "the server it started isn't listening before timeout",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Starts a server via [`start_server`] when none is listening.
///
/// If another binary won the race and now serves the socket, this wrapper normally hands off to
/// it. A request already handed off (`handed`, its `NICELY_HANDOFF` value) connects as it is
/// unless that server has changed version since ([`server_to_hand_to`]). When it has, or when
/// the winning server is older than `required_ver`, we return [`AutostartOutcome::Retry`] so the
/// caller goes back through [`hand_off`] to hand off, wait, replace, or refuse.
fn autostart(
    sock: &Path,
    handed: Option<&str>,
    required_ver: Option<handoff::MinServerVersion>,
) -> AutostartOutcome {
    match start_server(sock, handed.is_none()) {
        Ok(s) => {
            if let Some(id) = server_to_hand_to(sock, handed) {
                drop(s);
                if handed.is_some()
                    || handoff::incompatible_flag(required_ver, &id.version).is_some()
                {
                    return AutostartOutcome::Retry;
                }
                return AutostartOutcome::HandOff(exec_server_binary(&id));
            }
            AutostartOutcome::Connected(s)
        }
        Err(e) => AutostartOutcome::Failed(e),
    }
}

/// Supervised and no server answers: wait for the supervisor to (re)start it. Waits as long as a
/// wrapper waits for a server it starts itself (`start_timeout`).
fn wait_for_server(sock: &Path) -> io::Result<UnixStream> {
    let timeout = start_timeout();
    let t = Instant::now();
    loop {
        match UnixStream::connect(sock) {
            Ok(s) => return Ok(s),
            Err(_) if t.elapsed() < timeout => thread::sleep(Duration::from_millis(50)),
            Err(e) => {
                return Err(io::Error::other(format!(
                    "{e}; waited {} for the supervised server",
                    snapshot::dur(timeout.as_secs_f64())
                )));
            }
        }
    }
}

/// `nicely ensure`, for a supervisor: a server answers on `sock` afterwards. A live one is left
/// alone, whatever its version (wrappers own upgrades); otherwise one starts as a wrapper's would.
pub fn ensure(sock: &Path) -> i32 {
    if crate::config::supervised() {
        if UnixStream::connect(sock).is_ok() {
            println!("nicely: server running on {}", sock.display());
            return 0;
        }
        eprintln!(
            "nicely: no server on {}, and supervised is set, so nicely ensure doesn't start one: \
             check the supervisor running `nicely serve --supervised`",
            sock.display()
        );
        return 1;
    }
    match ensure_with(sock, || start_server(sock, true)) {
        Ok(started) => {
            let how = if started { "started" } else { "running" };
            println!("nicely: server {how} on {}", sock.display());
            0
        }
        Err(e) => {
            eprintln!("nicely: can't start a server on {}: {e}", sock.display());
            1
        }
    }
}

/// Whether `start` ran: only when no server answers on `sock`.
fn ensure_with(sock: &Path, start: impl FnOnce() -> io::Result<UnixStream>) -> io::Result<bool> {
    if UnixStream::connect(sock).is_ok() {
        return Ok(false);
    }
    start().map(|_| true)
}

/// No server: start the user's newer default `nicely` (with `try_default`, if any) or our own
/// binary detached, and connect once it listens. Serializes racing starters under `<sock>.start`;
/// a server that started meanwhile is connected to as it is (43-1..43-15).
fn start_server(sock: &Path, try_default: bool) -> io::Result<UnixStream> {
    use std::os::unix::fs::MetadataExt;

    let _ = std::fs::create_dir_all(runtime_dir());
    let lock = File::create(sock.with_extension("start"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // Always check for a live socket first (43-13, 43-14): another wrapper may have started a
    // server while we waited on the lock.
    if let Ok(s) = UnixStream::connect(sock) {
        return Ok(s);
    }

    let state = crate::state_dir();
    std::fs::create_dir_all(&state)?;
    let log = state.join("serve.log");
    let resolved = crate::config::serve_args();
    if let Some(warn) = &resolved.ignored_env_warning {
        eprintln!("{warn}");
    }

    // Try a newer default nicely first (unless already handed off or recently failed).
    if try_default && let Some(cand) = find_default_binary(sock) {
        let cand_key = std::fs::metadata(&cand)
            .ok()
            .map(|m| {
                let mt = m
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_nanos());
                format!(
                    "cand:{}:{}:{}:{mt}:{:016x}",
                    cand.display(),
                    m.dev(),
                    m.ino(),
                    fnv1a_hash(&resolved.args)
                )
            })
            .unwrap_or_else(|| format!("cand:{}", cand.display()));

        if !fail_marker_active(sock, &cand_key) {
            match spawn_and_wait(&cand, sock, &log, &resolved.args, resolved.source) {
                Ok(s) => return Ok(s),
                Err(_) => write_fail_marker(sock, &cand_key),
            }
        }
    }

    spawn_and_wait(
        &std::env::current_exe()?,
        sock,
        &log,
        &resolved.args,
        resolved.source,
    )
}

/// CMD with `{cpus}` and `{workers}` replaced by the CPUs, `{mem}` by the MB.
fn substitute(cmd: &[String], cpus: &str, mem: &str) -> Vec<String> {
    cmd.iter()
        .map(|a| {
            a.replace("{cpus}", cpus)
                .replace("{workers}", cpus)
                .replace("{mem}", mem)
        })
        .collect()
}

/// Ungoverned fallback grant when no server is reachable: keeps the declared client booking at
/// `off_cpus` as a floor even when `--off-cpus` lies outside the declared `--cpus` range
/// (including `off_cpus > want.cpu_max`, where a flatter learned fit could otherwise drop below
/// `declared.mem_fixed + off_cpus * declared.mem_per_worker`), and books container memory
/// `C(off_cpus) = container_mem_mb + container_mem_per_worker_mb * off_cpus`.
fn fallback_grant(
    sized_want: &Want,
    declared: &Want,
    container_mem_mb: usize,
    container_mem_per_worker_mb: usize,
    off_cpus: usize,
) -> (Grant, usize) {
    let fitted = pool::mem_for(sized_want, off_cpus);
    let floor = pool::mem_for(declared, off_cpus);
    let cmem = container_mem_at(container_mem_mb, container_mem_per_worker_mb, off_cpus);
    (
        Grant {
            cpus: off_cpus,
            mem: fitted.max(floor),
        },
        cmem,
    )
}

/// Off: exec CMD at its ungoverned width (`--off-cpus`, else the ceiling), capped by available CPUs.
fn run_off(want: &Want, width: usize, nproc: usize, cmd: &[String]) -> i32 {
    let cpus = width.min(nproc);
    let n = cpus.to_string();
    let mem = pool::mem_for(want, cpus).to_string();
    let argv = substitute(cmd, &n, &mem);
    let e = Command::new(&argv[0])
        .args(&argv[1..])
        .env("NICELY_CPUS", &n)
        .env("NICELY_WORKERS", &n)
        .env("NICELY_MEM_MB", &mem)
        .env_remove("NICELY_CONTAINER_ARGS")
        .env_remove("NICELY_TASK_ID")
        .exec();
    eprintln!("nicely: {}: {e}", argv[0]);
    127
}

/// The largest resident size, MB, of any descendant this process has reaped (directly, or through
/// children that reaped theirs): getrusage(RUSAGE_CHILDREN).ru_maxrss.
fn reaped_peak_mb() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) };
    let maxrss = ru.ru_maxrss.max(0) as u64;
    if cfg!(target_os = "macos") {
        maxrss >> 20 // bytes
    } else {
        maxrss >> 10 // KB
    }
}

/// A cgroup's CPU time (ms) from its `cpu.stat` (`usage_usec`: user + system, every process ever in
/// it, so a descendant that left the process tree still counts).
fn cpu_stat_ms(stat: &str) -> Option<u64> {
    crate::runtime::sampler::parse_cpu_stat_usec(stat).map(|us| us / 1000)
}

/// A cgroup's CPU throttled time (microseconds) from its `cpu.stat` (`throttled_usec`).
fn cpu_stat_throttled_usec(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|l| l.strip_prefix("throttled_usec ")?.parse::<u64>().ok())
}

/// User + system CPU time (ms) of this process's reaped children and the descendants they reaped.
fn reaped_cpu_ms() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) };
    let ms = |t: libc::timeval| t.tv_sec as u64 * 1000 + t.tv_usec as u64 / 1000;
    ms(ru.ru_utime) + ms(ru.ru_stime)
}

/// The cgroup directory of CMD's own scope: inside `nicely_<pid>.slice` when `sliced`, else under
/// `app.slice`.
fn task_scope_dir(cgroup_root: &Path, uid: u32, pid: i32, sliced: bool) -> PathBuf {
    let slice = crate::runtime::sampler::task_slice_dir(cgroup_root, uid, pid);
    let parent = if sliced {
        slice
    } else {
        slice.with_file_name("app.slice")
    };
    parent.join(format!("nicely-{pid}.scope"))
}

/// The cgroup a task's usage is read from: its slice, else its scope, named after `pid`.
fn cgroup(sliced: bool, pid: i32) -> String {
    let uid = unsafe { libc::getuid() };
    let dir = if sliced {
        crate::runtime::sampler::task_slice_dir(Path::new("/sys/fs/cgroup"), uid, pid)
    } else {
        task_scope_dir(Path::new("/sys/fs/cgroup"), uid, pid, false)
    };
    dir.display().to_string()
}

/// The cgroup of CMD's own scope (excluding sibling container units in a task slice).
fn scope_cgroup(pid: i32) -> String {
    let uid = unsafe { libc::getuid() };
    task_scope_dir(Path::new("/sys/fs/cgroup"), uid, pid, true)
        .display()
        .to_string()
}

/// A cgroup's memory high-water mark (MB): `memory.peak` (Linux 5.19+), falling back to
/// `memory.current` when `memory.peak` is unavailable. Returns `0` if the cgroup does not exist.
fn cgroup_mem_peak_mb(cg: &str) -> u64 {
    let read_mb = |file: &str| {
        std::fs::read_to_string(format!("{cg}/{file}"))
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|b| b >> 20)
    };
    read_mb("memory.peak")
        .or_else(|| read_mb("memory.current"))
        .unwrap_or(0)
}

/// A cgroup's CPU time (ms), memory high-water mark (MB), and `throttled_usec` so far.
fn cgroup_usage(cg: &str) -> (u64, u64, Option<u64>) {
    let stat = std::fs::read_to_string(format!("{cg}/cpu.stat")).ok();
    let ms = stat.as_deref().and_then(cpu_stat_ms);
    let throttled = stat.as_deref().and_then(cpu_stat_throttled_usec);
    let mb = cgroup_mem_peak_mb(cg);
    (ms.unwrap_or(0), mb, throttled)
}

/// Formats the single-line stderr warning emitted when containers in rootful Docker's root-level
/// slice (`/sys/fs/cgroup/nicely_<pid>.slice`) are still running after the wrapped command exits.
pub(crate) fn format_leftover_warning(slice: &str, ids: &[String]) -> String {
    if ids.is_empty() {
        format!(
            "nicely: warning: processes still running in {slice} after exit (cannot stop rootful system slice)"
        )
    } else {
        format!(
            "nicely: warning: container(s) still running in {slice} after exit (cannot stop rootful system slice): {}",
            ids.join(", ")
        )
    }
}

/// Samples a sliced Linux task's `(cpu_ms, mem_mb, throttled_usec)`:
/// - Without containers in a rootful Docker root-level slice: reads the user slice's `cpu.stat`
///   and `memory.peak`.
/// - With containers detected by `tracker`: sums the user slice's `memory.current` and the
///   root-level slice's `memory.current` (caller takes the max of the sum, never summing two
///   `memory.peak`s) and sums both slices' `cpu.stat` `usage_usec`.
pub(crate) fn sample_sliced(
    own_cg: &Path,
    tracker: &mut crate::runtime::sampler::RootfulTwinTracker,
) -> (u64, u64, Option<u64>) {
    let own_stat = std::fs::read_to_string(own_cg.join("cpu.stat")).ok();
    let own_usec = own_stat
        .as_deref()
        .and_then(crate::runtime::sampler::parse_cpu_stat_usec)
        .unwrap_or(0);
    let throttled = own_stat.as_deref().and_then(cpu_stat_throttled_usec);

    if let Some(twin) = tracker.sample() {
        let own_mem_bytes =
            crate::runtime::sampler::read_cgroup_u64(own_cg, "memory.current").unwrap_or(0);
        // The kernel's own-slice peak catches client spikes between samples.
        let sum_mb = (own_mem_bytes.saturating_add(twin.mem_bytes) >> 20)
            .max(cgroup_mem_peak_mb(&own_cg.display().to_string()));
        let total_ms = own_usec.saturating_add(twin.cpu_usec) / 1000;
        (total_ms, sum_mb, throttled)
    } else {
        let mb = cgroup_mem_peak_mb(&own_cg.display().to_string());
        (own_usec / 1000, mb, throttled)
    }
}

fn effective_grant_mem(reply: &GrantReply, declared_cmem_at_grant: usize) -> (usize, usize) {
    let cap_client_mb = reply
        .asked_client_mb
        .unwrap_or(reply.grant.mem)
        .max(reply.grant.mem);
    let cap_cmem_host_mb = if let Some(kind) = reply.alone {
        let asked_cmem_mb = if declared_cmem_at_grant > 0 {
            let from_kind = match kind {
                crate::engine::types::OversizeKind::HostMem { asked_mb, .. } => {
                    asked_mb.saturating_sub(cap_client_mb)
                }
                crate::engine::types::OversizeKind::ContainerVm { asked_mb, .. } => asked_mb,
                crate::engine::types::OversizeKind::Both {
                    asked_host_mb,
                    asked_vm_mb,
                    ..
                } => asked_vm_mb.max(asked_host_mb.saturating_sub(cap_client_mb)),
            };
            from_kind.max(declared_cmem_at_grant)
        } else {
            0
        };
        reply.cmem_host_mb.max(asked_cmem_mb)
    } else {
        reply.cmem_host_mb
    };
    (cap_client_mb, cap_cmem_host_mb)
}

fn history_for_run(
    sliced: bool,
    reply: &GrantReply,
    declared_cmem_at_grant: usize,
    peak: u64,
    scope_peak: u64,
    killed: bool,
    cap: usize,
) -> (u64, bool) {
    let (cap_client_mb, cap_cmem_host_mb) = effective_grant_mem(reply, declared_cmem_at_grant);
    let mb = history_peak_mb(
        sliced,
        cap_cmem_host_mb,
        peak,
        scope_peak,
        killed,
        cap,
        cap_client_mb,
    );
    let client_only = history_client_only(sliced, declared_cmem_at_grant > 0, cap_cmem_host_mb);
    (mb, client_only)
}

/// Memory peak (MB) recorded in history for a completed run: the client's own when its container
/// memory went to the host booking of a sliced run (the slice's peak includes the containers),
/// else the observed peak. A killed run records at least twice the client's own cap
/// (`cap_mb(client_mem)`), so the next run gets past it even when the sampler never saw the scope
/// (gone once CMD exits).
fn history_peak_mb(
    sliced: bool,
    cmem_host_mb: usize,
    peak: u64,
    scope_peak: u64,
    killed: bool,
    cap: usize,
    client_mem: usize,
) -> u64 {
    if sliced && cmem_host_mb > 0 {
        let client_cap = cap_mb(client_mem) as u64;
        if killed {
            scope_peak.max(client_cap) * 2
        } else {
            scope_peak
        }
    } else if killed {
        peak.max(cap as u64) * 2
    } else {
        peak
    }
}

/// Returns whether the recorded history peak covers only the wrapped command without its
/// containers. True when container memory was declared (`--container-mem` or
/// `--container-mem-per-worker`) and either the run has no Linux task slice (its process-tree peak
/// already excludes containers) or the task slice booked container memory on the host
/// (`cmem_host_mb > 0`, so `history_peak_mb` recorded the wrapped command's own cgroup scope peak).
fn history_client_only(sliced: bool, container_mem_declared: bool, cmem_host_mb: usize) -> bool {
    container_mem_declared && (!sliced || cmem_host_mb > 0)
}

/// Slice peak minus client scope peak on a Linux task slice with declared container memory; `None`
/// otherwise (telemetry only; approximate because the two peaks can occur at different moments).
fn observed_container_peak_mb(
    sliced: bool,
    container_mem_declared: bool,
    slice_peak_mb: u64,
    scope_peak_mb: u64,
) -> Option<u64> {
    (sliced && container_mem_declared && scope_peak_mb > 0)
        .then(|| slice_peak_mb.saturating_sub(scope_peak_mb))
}

/// Starts the transient slice `name` with the grant's limits (`cpus`, and `cap` MB of memory, 0:
/// none), which hold for everything in it. (systemd-run can't make a slice, and `systemctl
/// set-property` on one leaves its drop-ins in /run.) A slice of that name that already exists is
/// never stopped: it isn't this wrapper's (a dead wrapper's is the server's to reap), so the task
/// runs without one.
fn start_slice(name: &str, cpus: usize, cap: usize, cpu_limit: bool) -> bool {
    let mut props: Vec<String> = vec![];
    let mut prop = |k: &str, v: usize| props.extend([k.into(), "t".into(), v.to_string()]);
    if cpu_limit {
        prop("CPUQuotaPerSecUSec", cpus * 1_000_000);
    }
    if cap > 0 {
        prop("MemoryMax", cap << 20);
        prop("MemorySwapMax", 0);
    }
    let start = || {
        Command::new("busctl")
            .args([
                "--user",
                "call",
                "org.freedesktop.systemd1",
                "/org/freedesktop/systemd1",
                "org.freedesktop.systemd1.Manager",
                "StartTransientUnit",
                "ssa(sv)a(sa(sv))",
                name,
                "fail",
                &(props.len() / 3).to_string(),
            ])
            .args(&props)
            .arg("0")
            .env("DBUS_SESSION_BUS_ADDRESS", user_bus())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };
    // The start job, not just its queueing: until it ends the slice may have no cgroup.
    let started = || {
        systemctl()
            .args(["start", name])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };
    on_path("busctl") && start() && started()
}

/// Stops a slice and everything in it.
fn stop_slice(name: &str) -> bool {
    systemctl()
        .args(["stop", name])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

struct SliceReapGuard(i32);

fn slice_reap_locks() -> &'static (Mutex<std::collections::HashSet<i32>>, Condvar) {
    static LOCKS: std::sync::OnceLock<(Mutex<std::collections::HashSet<i32>>, Condvar)> =
        std::sync::OnceLock::new();
    LOCKS.get_or_init(|| (Mutex::new(std::collections::HashSet::new()), Condvar::new()))
}

/// Serializes in-process slice reaps (`reap_task_slice`) per wrapper PID
/// without blocking unrelated slices.
fn lock_slice_reap(pid: i32) -> SliceReapGuard {
    let (lock, cv) = slice_reap_locks();
    let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
    while !active.insert(pid) {
        active = cv.wait(active).unwrap_or_else(|e| e.into_inner());
    }
    SliceReapGuard(pid)
}

impl Drop for SliceReapGuard {
    fn drop(&mut self) {
        let (lock, cv) = slice_reap_locks();
        let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
        active.remove(&self.0);
        cv.notify_all();
    }
}

fn dir_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(path).ok()?;
    Some((m.dev(), m.ino()))
}

/// True when `expected.pid` is currently held by a process with a different `start_time` (the PID
/// was recycled). `None` (exited and reaped) and a matching `start_time` (still an unreaped zombie
/// or closing) are not reused.
fn pid_reused(
    expected: crate::engine::types::ProcKey,
    lookup: impl FnOnce(i32) -> Option<crate::engine::types::ProcKey>,
) -> bool {
    lookup(expected.pid).is_some_and(|cur| cur.start_time != expected.start_time)
}

/// Kills and stops a task slice if it still exists, still has the same cgroup directory inode,
/// and `still_stale()` still holds. Opens `cgroup.kill` before validating staleness so the write
/// only targets the cgroup observed as stale, never a fresh slice recreated under a reused PID.
/// Returns `true` if `stop` was invoked.
fn reap_slice_if(
    slice_dir: &Path,
    name: &str,
    still_stale: impl Fn() -> bool,
    stop: impl FnOnce(&str),
) -> bool {
    let Some(id_before) = dir_identity(slice_dir) else {
        return false;
    };
    let kill_file = OpenOptions::new()
        .write(true)
        .open(slice_dir.join("cgroup.kill"))
        .ok();
    if !still_stale() || dir_identity(slice_dir) != Some(id_before) {
        return false;
    }
    if let Some(mut f) = kill_file {
        let _ = f.write_all(b"1");
    }
    if !still_stale() || dir_identity(slice_dir) != Some(id_before) {
        return false;
    }
    stop(name);
    true
}

/// Reaps the Linux task slice (`nicely_<pid>.slice`) left behind when a wrapper disconnects
/// uncleanly. Validates the wrapper's `ProcKey` start time and cgroup directory inode so a
/// recycled PID's live slice is never touched.
pub(crate) fn reap_task_slice(peer: crate::engine::types::ProcKey) {
    if peer.pid <= 0 {
        return;
    }
    let _guard = lock_slice_reap(peer.pid);
    let uid = unsafe { libc::getuid() };
    let slice_dir =
        crate::runtime::sampler::task_slice_dir(Path::new("/sys/fs/cgroup"), uid, peer.pid);
    let name = format!("nicely_{}.slice", peer.pid);
    let still_stale = || !pid_reused(peer, crate::runtime::sampler::proc_key_of);
    reap_slice_if(&slice_dir, &name, still_stale, |n| {
        stop_slice(n);
    });
}

fn parse_slice_pid(name: &str) -> Option<i32> {
    name.strip_prefix("nicely_")?
        .strip_suffix(".slice")?
        .parse::<i32>()
        .ok()
        .filter(|&pid| pid > 0)
}

/// At a wrapper's start: stops this user's empty task slices that no wrapper holds, over the
/// user's own bus (ADR 0002 §5). A killed wrapper can't stop its own; the server's kill handle has
/// emptied it.
pub(crate) fn sweep_stale_slices() {
    let uid = unsafe { libc::getuid() };
    let slice = crate::runtime::sampler::task_slice_dir(Path::new("/sys/fs/cgroup"), uid, 0);
    if let Some(dir) = slice.parent() {
        sweep_slices(dir, &slice::lock_dir(), |n| {
            stop_slice(n);
        });
    }
}

/// Calls `stop` on each task slice under `user_cg` whose lifetime lock in `lock_dir` it can take
/// without waiting and which is then empty, and removes every lock file no one holds. Never judges
/// a slice by pid, and never stops a populated one: that is the server's kill handle's to empty.
/// A wrapper about to make its slice holds its lock, so neither its lock nor its slice goes.
fn sweep_slices(user_cg: &Path, lock_dir: &Path, mut stop: impl FnMut(&str)) {
    let names = |dir: &Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .collect()
    };
    let slices: std::collections::BTreeSet<String> = names(user_cg)
        .into_iter()
        .chain(
            names(lock_dir)
                .into_iter()
                .filter_map(|n| n.strip_suffix(".lock").map(str::to_string)),
        )
        .filter(|n| parse_slice_pid(n).is_some())
        .collect();
    for name in slices {
        let Ok(Some(_lock)) =
            slice::LifetimeLock::try_take(&slice::lock_for(&lock_dir.join(&name)))
        else {
            continue;
        };
        // Read under the lock: no wrapper can make this slice or start work in it now.
        let empty = std::fs::read_to_string(user_cg.join(&name).join("cgroup.events"))
            .is_ok_and(|v| v.lines().any(|l| l == "populated 0"));
        if empty {
            stop(&name);
        }
    }
}

/// Parsed `GRANT <cpus> <mem> [key=value ...]` response from the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GrantReply {
    grant: Grant,
    cmem_host_mb: usize,
    cmem_vm_mb: usize,
    alone: Option<crate::engine::types::OversizeKind>,
    asked_client_mb: Option<usize>,
    mem_ceiling_mb: Option<usize>,
    /// This wrapper's pid as the server sees it (absent from an older server).
    host_pid: Option<i32>,
}

/// Parses `GRANT <cpus> <mem> [cmem_host=<MB> cmem_vm=<MB> alone=... asked_client=<MB> ceiling=<MB> ...]`.
/// Unknown trailing key=value fields are ignored for additive wire compatibility.
fn parse_grant_line(line: &str) -> Option<GrantReply> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let ["GRANT", c, m, rest @ ..] = parts.as_slice() else {
        return None;
    };
    let cpus = c.parse().ok()?;
    let mem = m.parse().ok()?;
    let mut cmem_host_mb = 0usize;
    let mut cmem_vm_mb = 0usize;
    let mut alone_tag: Option<&str> = None;
    let mut asked: Option<usize> = None;
    let mut budget: Option<usize> = None;
    let mut vm_asked: Option<usize> = None;
    let mut vm_budget: Option<usize> = None;
    let mut asked_client_mb: Option<usize> = None;
    let mut mem_ceiling_mb: Option<usize> = None;
    let mut host_pid: Option<i32> = None;

    for (k, v) in rest.iter().filter_map(|f| f.split_once('=')) {
        match k {
            "cmem_host" => {
                if let Ok(n) = v.parse::<usize>() {
                    cmem_host_mb = n;
                }
            }
            "cmem_vm" => {
                if let Ok(n) = v.parse::<usize>() {
                    cmem_vm_mb = n;
                }
            }
            "alone" => alone_tag = Some(v),
            "asked" => asked = v.parse().ok(),
            "budget" => budget = v.parse().ok(),
            "vm_asked" => vm_asked = v.parse().ok(),
            "vm_budget" => vm_budget = v.parse().ok(),
            "asked_client" => asked_client_mb = v.parse().ok(),
            "ceiling" => mem_ceiling_mb = v.parse::<usize>().ok().filter(|&c| c > 0),
            "host_pid" => host_pid = v.parse::<i32>().ok().filter(|&p| p > 0),
            _ => {}
        }
    }

    let alone = match alone_tag {
        Some("host") => Some(crate::engine::types::OversizeKind::HostMem {
            asked_mb: asked?,
            budget_mb: budget?,
        }),
        Some("vm") => Some(crate::engine::types::OversizeKind::ContainerVm {
            asked_mb: vm_asked?,
            budget_mb: vm_budget?,
        }),
        Some("both") => Some(crate::engine::types::OversizeKind::Both {
            asked_host_mb: asked?,
            host_budget_mb: budget?,
            asked_vm_mb: vm_asked?,
            vm_budget_mb: vm_budget?,
        }),
        _ => None,
    };

    Some(GrantReply {
        grant: Grant { cpus, mem },
        cmem_host_mb,
        cmem_vm_mb,
        alone,
        asked_client_mb,
        mem_ceiling_mb,
        host_pid,
    })
}

/// Hard host memory cap (MB), or `0` when no memory was declared for the enforced domain.
///
/// - On a Linux task slice (`sliced == true`), the slice encloses both the client and its
///   containers, so `--container-mem` counts as declared memory and the cap is
///   `cap_mb(client_mem + cmem_host_mb)` (computed from what the job asked for, not a clamped
///   grant).
/// - Without a slice (`sliced == false`: macOS watchdog, or Linux without a task slice), the cap
///   enforces only the client's own process tree while containers get `--memory` via
///   `NICELY_CONTAINER_ARGS`, so the client cap stays `cap_mb(client_mem)` when client memory was
///   declared (and `0` otherwise).
/// - When `ceiling_mb` is `Some(c)` (Linux cgroup hard ceiling), the cap is additionally bounded
///   by `c`.
fn hard_cap_mb(
    sliced: bool,
    client_mem_declared: bool,
    client_mem: usize,
    cmem_host_mb: usize,
    ceiling_mb: Option<usize>,
) -> usize {
    let raw = if sliced {
        let host_mb = client_mem.saturating_add(cmem_host_mb);
        if (client_mem_declared || cmem_host_mb > 0) && host_mb > 0 {
            cap_mb(host_mb)
        } else {
            0
        }
    } else if client_mem_declared && client_mem > 0 {
        cap_mb(client_mem)
    } else {
        0
    };
    bound_by_ceiling(raw, ceiling_mb)
}

fn bound_by_ceiling(cap: usize, ceiling_mb: Option<usize>) -> usize {
    match ceiling_mb {
        Some(c) if c > 0 && cap > 0 => cap.min(c),
        _ => cap,
    }
}

/// Hard memory cap (MB) for `NICELY_CONTAINER_ARGS --memory` when no task slice is active:
/// `cap_mb(container_mem_mb)` when `--container-mem` was declared, else the client `cap`, bounded
/// by any positive hard memory ceiling.
fn container_cap_mb(
    container_mem_mb: usize,
    client_cap: usize,
    ceiling_mb: Option<usize>,
) -> usize {
    let raw = if container_mem_mb > 0 {
        cap_mb(container_mem_mb)
    } else {
        client_cap
    };
    bound_by_ceiling(raw, ceiling_mb)
}

/// The hard cap for a grant of `mem` MB: 1.5x, but at least 256 MB over the grant, so a small task's
/// noise (an interpreter's start-up spike over a 25 MB grant) doesn't get it killed.
fn cap_mb(mem: usize) -> usize {
    (mem * 3 / 2).max(mem + 256)
}

/// A fresh 16-character lowercase hex task ID (`nicely.task=<id>`), from OS-seeded entropy.
fn new_task_id() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    format!("{:016x}", RandomState::new().build_hasher().finish())
}

/// Resolves a governed task's ID: nested tasks inherit `NICELY_TASK_ID` only when valid; an
/// invalid or absent inherited value (and any top-level task) mints a fresh ID.
fn resolve_task_id(nested: bool, inherited: Option<&str>) -> String {
    if nested
        && let Some(id) = inherited
        && crate::engine::wire::is_valid_task_id(id)
    {
        return id.to_string();
    }
    new_task_id()
}

/// Docker flags for this task's containers, space-separated `--flag=value` so an unquoted
/// `$NICELY_CONTAINER_ARGS` splits into one word per flag.
/// - With a task slice: `--cgroup-parent=<slice>`; the slice's limits and accounting then cover them.
/// - Otherwise: `--memory`/`--memory-swap` at the declared cap, if any. No `--cpus`: dockerd rejects
///   one above its VM's CPU count, which the wrapper can't see.
/// - Always carries `--label=nicely.task=<task_id>`.
fn container_args(slice: Option<&str>, cap: usize, task_id: &str) -> String {
    let limits = match slice {
        Some(s) => format!("--cgroup-parent={s} "),
        None if cap > 0 => format!("--memory={cap}m --memory-swap={cap}m "),
        None => String::new(),
    };
    format!("{limits}--label=nicely.task={task_id}")
}

/// After the task: did the kernel OOM-kill in its scope? (systemd keeps a failed scope with
/// Result=oom-kill until reset; reset it.)
fn oom_killed(unit: &str) -> bool {
    let scope = format!("{unit}.scope");
    let out = systemctl().args(["show", "-p", "Result", &scope]).output();
    let _ = systemctl()
        .args(["reset-failed", &scope])
        .stderr(std::process::Stdio::null())
        .status();
    out.is_ok_and(|o| {
        String::from_utf8_lossy(&o.stdout)
            .lines()
            .any(|l| l == "Result=oom-kill")
    })
}

/// Start the server in a systemd user scope: Linux with a user manager (its bus is there), unless
/// NICELY_CGROUP=0 turns systemd off.
fn server_scope() -> bool {
    cfg!(target_os = "linux") && !cgroup_off() && no_user_manager().is_none()
}

/// NICELY_CGROUP=0: systemd scopes turned off on purpose.
fn cgroup_off() -> bool {
    std::env::var("NICELY_CGROUP").as_deref() == Ok("0")
}

/// Why systemd can't give this user a scope, `None` when it can: `systemd-run` on PATH and the
/// user bus at its standard place.
fn no_user_manager() -> Option<String> {
    if !on_path("systemd-run") {
        return Some("systemd-run is not on PATH".into());
    }
    let bus = user_bus();
    let path = bus.trim_start_matches("unix:path=");
    (!Path::new(path).exists()).then(|| format!("no systemd user bus at {path}"))
}

/// systemd-run / systemctl need the user bus at its standard place, whatever the caller's
/// environment says (a caller may hide the bus from its tools, or point XDG_RUNTIME_DIR elsewhere).
fn user_bus() -> String {
    format!("unix:path=/run/user/{}/bus", unsafe { libc::getuid() })
}

fn systemctl() -> Command {
    let mut c = Command::new("systemctl");
    c.arg("--user").env("DBUS_SESSION_BUS_ADDRESS", user_bus());
    c
}

/// Times a queued wrapper asks again after its server went away before granting.
const REQUEUES: usize = 3;

/// A connection to the server that replaces one that went away while this task waited, or the
/// exit code to fail with. Supervised: the supervisor brings it back. Otherwise one may start.
fn reconnect(
    sock: &Path,
    supervised: bool,
    handed: Option<&str>,
    required_ver: Option<handoff::MinServerVersion>,
) -> Result<UnixStream, i32> {
    let mut wait_first = true;
    loop {
        let conn = if wait_first || supervised {
            wait_first = false;
            wait_for_server(sock)
        } else {
            UnixStream::connect(sock)
        };
        let err = match conn {
            Ok(s) => {
                // The replacement server may be another binary.
                if other_server(sock).is_some() {
                    drop(s);
                    if let Some(rc) = hand_off(sock, required_ver, supervised) {
                        return Err(rc);
                    }
                    continue;
                }
                return Ok(s);
            }
            Err(_) if !supervised => match autostart(sock, handed, required_ver) {
                AutostartOutcome::Connected(s) => return Ok(s),
                AutostartOutcome::HandOff(rc) => return Err(rc),
                AutostartOutcome::Retry => {
                    if let Some(rc) = hand_off(sock, required_ver, supervised) {
                        return Err(rc);
                    }
                    continue;
                }
                AutostartOutcome::Failed(e) => e,
            },
            Err(e) => e,
        };
        eprintln!("nicely: the server went away while this task waited, and none came back: {err}");
        return Err(70);
    }
}

/// Exit code when the host cannot satisfy the request even alone (for example, it exceeds a Linux
/// cgroup memory ceiling). Matches BSD `EX_UNAVAILABLE` (69).
pub(crate) const EXIT_UNAVAILABLE: i32 = 69;

fn unavailable(line: &str) -> i32 {
    let msg = line
        .trim()
        .strip_prefix("ERR unavailable ")
        .unwrap_or_else(|| line.trim());
    eprintln!("nicely: refused: {msg}");
    EXIT_UNAVAILABLE
}

fn refused(line: &str) -> i32 {
    eprintln!("nicely: refused: {}", line.trim());
    70
}

struct Nested {
    free_cpu: usize,
    free_mem: usize,
    free_cmem: usize,
    queue: VecDeque<u64>,
    next: u64,
    /// Nested connections not yet done (their records not yet sent up).
    open: usize,
}

/// Where nested tasks' records go: the connection this wrapper's own grant came from (the server's,
/// or its parent wrapper's), and this wrapper's task label, their parent.
#[derive(Clone)]
struct Up {
    stream: Arc<Mutex<Option<UnixStream>>>,
    parent: String,
}

/// Removes every private jobserver FIFO (`<sock>-r*.fifo`) created under this task's nested
/// socket without consulting any PID (safe against PID reuse; keeps the socket and other tasks'
/// FIFOs untouched).
pub(crate) fn sweep_private_fifos(sock: &Path) {
    let Some(parent) = sock.parent() else {
        return;
    };
    let Some(base) = sock.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let prefix = format!("{base}-r");
    for entry in std::fs::read_dir(parent).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let s = name.to_string_lossy();
        if s.starts_with(&prefix) && s.ends_with(".fifo") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

impl Up {
    fn send(&self, line: &str) {
        let mut guard = self.stream.lock().unwrap();
        let Some(s) = guard.as_mut() else {
            return;
        };
        let _ = s.set_write_timeout(Some(Duration::from_secs(2)));
        if s.write_all(format!("{}\n", line.trim_end()).as_bytes())
            .is_err()
        {
            // Drop stalled/broken upward connection so a paused peer can never hold up reaping.
            *guard = None;
        }
    }

    /// Passes the server the kill handle of this task's slice (named after `unit_pid`) and waits
    /// for its answer. True only once the server holds it.
    fn register_kill_handle(&self, slice: &str, unit_pid: i32) -> slice::Registration {
        use std::os::unix::fs::OpenOptionsExt;
        let Ok(kill) = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(Path::new(&cgroup(true, unit_pid)).join("cgroup.kill"))
        else {
            return slice::Registration::Refused;
        };
        let guard = self.stream.lock().unwrap();
        let Some(s) = guard.as_ref() else {
            return slice::Registration::Lost;
        };
        let got = slice::register(s, slice, std::os::fd::AsFd::as_fd(&kill));
        if got == slice::Registration::Refused {
            eprintln!(
                "nicely: warning: the server refused {slice}'s kill handle, so it can't stop work \
                 this task leaves behind if this wrapper dies"
            );
        }
        got
    }

    /// Half-closes the upward socket after `EXIT` so the server can flush any final `DAEMON`
    /// telemetry line before closing the connection. Returns `(dmb, dsh, danon)` when received.
    fn finish_and_read_daemon_stats(&self) -> (Option<u64>, Option<usize>, Option<u64>) {
        let stream = self.stream.lock().unwrap().take();
        let Some(s) = stream else {
            return (None, None, None);
        };
        let _ = s.shutdown(std::net::Shutdown::Write);
        let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
        let mut r = BufReader::new(s);
        let mut line = String::new();
        while r.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
            if let Some(stats) = parse_daemon_stats_line(&line) {
                return stats;
            }
            line.clear();
        }
        (None, None, None)
    }
}

fn parse_daemon_stats_line(line: &str) -> Option<(Option<u64>, Option<usize>, Option<u64>)> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let ["DAEMON", rest @ ..] = parts.as_slice() else {
        return None;
    };
    let mut dmb = None;
    let mut dsh = None;
    let mut danon = None;
    for (k, v) in rest.iter().filter_map(|f| f.split_once('=')) {
        match k {
            "dmb" => dmb = v.parse().ok(),
            "dsh" => dsh = v.parse().ok(),
            "danon" => danon = v.parse().ok(),
            _ => {}
        }
    }
    (dmb.is_some() || danon.is_some()).then_some((dmb, dsh, danon))
}

/// Grants nested wrappers parts of `total` (client CPUs and client memory) and `total_cmem`
/// (container memory, tracked separately so a parent's container reservation never alters or
/// expands child client-memory metering), in arrival order, by the same rules as the server.
fn serve_nested(
    listener: UnixListener,
    total: Grant,
    total_cmem: usize,
    st: Arc<(Mutex<Nested>, Condvar)>,
    up: Up,
) {
    for conn in listener.incoming().flatten() {
        st.0.lock().unwrap().open += 1;
        let (st, up) = (st.clone(), up.clone());
        thread::spawn(move || {
            nested(conn, &st, total, total_cmem, &up);
            st.0.lock().unwrap().open -= 1;
            st.1.notify_all();
        });
    }
}

fn nested(
    mut conn: UnixStream,
    st: &(Mutex<Nested>, Condvar),
    total: Grant,
    total_cmem: usize,
    up: &Up,
) {
    let asked = Instant::now();
    let mut r = BufReader::new(conn.try_clone().unwrap());
    let mut line = String::new();
    let _ = r.read_line(&mut line);
    let parts: Vec<&str> = line.split_whitespace().collect();
    let f: Vec<usize> = parts
        .iter()
        .skip(1)
        .take(4)
        .filter_map(|x| x.parse().ok())
        .collect();
    if !line.starts_with("WANT ") || f.len() != 4 {
        let _ = writeln!(conn, "ERR bad request");
        return;
    }
    let kv_usize = |k: &str| {
        parts
            .iter()
            .skip(8)
            .find_map(|x| x.strip_prefix(k)?.strip_prefix('='))
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0)
    };
    let cmem_fixed = kv_usize("cmem");
    let cmem_pw = kv_usize("cmem_pw");
    let mem_cap = {
        let c = kv_usize("mem_cap_mb");
        (c > 0).then_some(c)
    };
    let mut w = Want {
        cpu_min: f[0],
        cpu_max: f[1],
        mem_per_worker: f[2],
        mem_fixed: f[3],
        mem_cap,
    };
    // Never more than the parent holds: a request that can't ever fit is cut down, not left waiting.
    w.cpu_max = w.cpu_max.min(total.cpus);
    w.cpu_min = w.cpu_min.min(w.cpu_max);
    // Client memory metering depends solely on the parent's client grant (`total.mem`), never on
    // the parent's container reservation.
    let mut client_metered = total.mem > 0;
    if client_metered && pool::fit(&w, total.cpus, total.mem, 0).is_none() {
        eprintln!(
            "nicely: nested request needs more memory than its parent's {} MB; not metered",
            total.mem
        );
        client_metered = false;
    }
    let cmem_want = Want {
        cpu_min: w.cpu_min,
        cpu_max: w.cpu_max,
        mem_per_worker: cmem_pw,
        mem_fixed: cmem_fixed,
        mem_cap: None,
    };
    let mut cmem_metered = total_cmem > 0 && (cmem_fixed > 0 || cmem_pw > 0);
    if cmem_metered && pool::fit(&cmem_want, total.cpus, total_cmem, 0).is_none() {
        eprintln!(
            "nicely: nested request needs more container memory than its parent's {} MB; not metered",
            total_cmem
        );
        cmem_metered = false;
    }
    let (lock, cv) = st;
    let mut g = lock.lock().unwrap();
    let id = g.next;
    g.next += 1;
    g.queue.push_back(id);
    let (grant, cmem_host_mb, free_at_grant, mem_room_mb, behind) = loop {
        if g.queue.front() == Some(&id) {
            let behind = g.queue.len().saturating_sub(1);
            let client_fit = if client_metered {
                pool::fit(&w, g.free_cpu, g.free_mem, behind)
            } else {
                pool::fit(
                    &Want {
                        mem_per_worker: 0,
                        mem_fixed: 0,
                        mem_cap: None,
                        ..w
                    },
                    g.free_cpu,
                    0,
                    behind,
                )
            };
            let cmem_fit = if cmem_metered {
                pool::fit(&cmem_want, g.free_cpu, g.free_cmem, behind)
            } else {
                client_fit
            };
            if let (Some(cf), Some(cmf)) = (client_fit, cmem_fit) {
                let cpus = cf.cpus.min(cmf.cpus);
                let client_mem = pool::mem_for(&w, cpus);
                let child_cmem_host = container_mem_at(cmem_fixed, cmem_pw, cpus);
                let free_before = g.free_cpu;
                let mem_before = client_metered.then_some(g.free_mem);
                g.free_cpu -= cpus;
                if client_metered {
                    g.free_mem = g.free_mem.saturating_sub(client_mem);
                }
                if cmem_metered {
                    g.free_cmem = g.free_cmem.saturating_sub(child_cmem_host);
                }
                g.queue.pop_front();
                cv.notify_all();
                break (
                    Grant {
                        cpus,
                        mem: client_mem,
                    },
                    child_cmem_host,
                    free_before,
                    mem_before,
                    behind,
                );
            }
        }
        g = cv.wait(g).unwrap();
    };
    drop(g);
    let started = Instant::now();
    let start_ms = now_ms() as u64;
    let wait_ms = started.duration_since(asked).as_millis() as u64;
    let arrival_ms = start_ms.saturating_sub(wait_ms);
    if cmem_host_mb > 0 {
        let _ = writeln!(
            conn,
            "GRANT {} {} cmem_host={cmem_host_mb}",
            grant.cpus, grant.mem
        );
    } else {
        let _ = writeln!(conn, "GRANT {} {}", grant.cpus, grant.mem);
    }
    let want_line = std::mem::take(&mut line);
    let (
        mut exit,
        mut oom,
        mut peak,
        mut clean,
        mut cpu,
        mut peak_mc,
        mut container_peak_mb,
        mut stopped_sig,
    ) = (None, false, None, false, None, None, None, None);
    while r.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
        // PGID / DONE: the nested task is in our process tree anyway.
        if line.starts_with("NESTED ") {
            up.send(&line);
        }
        match line.split_whitespace().collect::<Vec<_>>().as_slice() {
            ["EXIT", rc, p] => (exit, peak) = (rc.parse::<i32>().ok(), p.parse::<u64>().ok()),
            ["OOM", _, _, p] => (oom, peak) = (true, p.parse::<u64>().ok()),
            ["DONE"] => clean = true,
            ["STOPPED", sig] if matches!(*sig, "SIGTTIN" | "SIGTTOU" | "SIGSTOP" | "SIGTSTP") => {
                stopped_sig = Some((*sig).to_string());
            }
            ["CPU", ms] => cpu = ms.parse::<u64>().ok(),
            ["PEAK_MC", mc] => peak_mc = mc.parse::<u64>().ok(),
            ["CONTAINER_PEAK_MB", mb] => container_peak_mb = mb.parse::<u64>().ok(),
            _ => {}
        }
        line.clear();
    }
    let share = (free_at_grant / (behind + 1)).max(w.cpu_min);
    let cap = w.cpu_max;
    let cap_reason = if cap < total.cpus { "declared" } else { "none" };
    let rec = Done {
        grant,
        mem_cap_bound: pool::mem_cap_bound(&w, grant.cpus),
        cmem_host_mb,
        arrival_ms,
        wait_ms,
        start_ms,
        duration_ms: started.elapsed().as_millis() as u64,
        exit,
        oom,
        peak,
        container_peak_mb,
        clean,
        stopped_sig,
        cpu,
        peak_mc,
        pool_at_grant: total.cpus,
        free_at_grant,
        behind,
        mem_room_mb,
        share,
        cap,
        cap_reason,
    };
    up.send(&format!(
        "NESTED {}",
        nested_record(&want_line, &up.parent, &rec)
    ));
    let mut g = lock.lock().unwrap();
    g.free_cpu += grant.cpus;
    if client_metered {
        g.free_mem += grant.mem;
    }
    if cmem_metered {
        g.free_cmem += cmem_host_mb;
    }
    cv.notify_all();
}

/// How a nested task went, as the wrapper that scheduled it saw.
struct Done {
    grant: Grant,
    mem_cap_bound: bool,
    cmem_host_mb: usize,
    arrival_ms: u64,
    wait_ms: u64,
    start_ms: u64,
    duration_ms: u64,
    exit: Option<i32>,
    oom: bool,
    peak: Option<u64>,
    container_peak_mb: Option<u64>,
    clean: bool,
    stopped_sig: Option<String>,
    cpu: Option<u64>,
    peak_mc: Option<u64>,
    pool_at_grant: usize,
    free_at_grant: usize,
    behind: usize,
    mem_room_mb: Option<usize>,
    share: usize,
    cap: usize,
    cap_reason: &'static str,
}

/// A nested task's line in the event record, the same fields as the server writes for its own
/// tasks, plus its parent's task label; its wait is all for the parent's grant.
fn nested_record(want: &str, parent: &str, d: &Done) -> serde_json::Value {
    let f: Vec<&str> = want.split_whitespace().collect();
    let num = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok());
    let kv = |k: &str| {
        f.iter()
            .skip(8)
            .find_map(|x| x.strip_prefix(k)?.strip_prefix('='))
            .map(dec)
    };
    let cmem = kv("cmem").and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let cmem_pw = kv("cmem_pw")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let mut obj = serde_json::json!({
        "run": kv("run").unwrap_or_default(), "task": kv("task").unwrap_or_default(),
        "thread": kv("thread"), "group": f.get(7), "class": f.get(5), "parent": parent,
        "cpus_min": num(1), "cpus_max": num(2),
        "mem_per_worker_mb": num(3), "mem_fixed_mb": num(4),
        "container_mem_mb": cmem, "container_mem_per_worker_mb": cmem_pw,
        "container_mem_host_mb": d.cmem_host_mb,
        "est_ms": num(6), "est_mem_mb": kv("hist").and_then(|v| v.parse::<u64>().ok()),
        "enforce": kv("enforce"),
        "ran": true, "width": d.grant.cpus, "mem_mb": d.grant.mem, "backfill": false,
        "arrival_ms": d.arrival_ms,
        "wait_ms": d.wait_ms, "wait_by": {"parent": d.wait_ms},
        "start_ms": d.start_ms, "duration_ms": d.duration_ms,
        "peak_mb": d.peak.filter(|&mb| mb > 0), "cpu_ms": d.cpu, "peak_mc": d.peak_mc,
        "exit": d.exit, "oom": d.oom, "clean": d.clean, "reclaimed": false,
        "pool_at_grant": d.pool_at_grant, "free_at_grant": d.free_at_grant,
        "behind": d.behind, "room_cpus": d.free_at_grant, "mem_room_mb": d.mem_room_mb,
        "share": d.share, "cap": d.cap, "cap_reason": d.cap_reason,
    });
    let raw_kv = |k: &str| {
        f.iter()
            .skip(8)
            .find_map(|x| x.strip_prefix(k)?.strip_prefix('='))
    };
    if let Some(cap) = kv("mem_cap_mb")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&c| c > 0)
    {
        obj["mem_cap_mb"] = cap.into();
    }
    if d.mem_cap_bound {
        obj["mem_cap_bound"] = true.into();
    }
    if let Some(tid) = raw_kv("task_id").filter(|s| crate::engine::wire::is_valid_task_id(s)) {
        obj["task_id"] = tid.into();
    }
    if let Some(tags) = kv("tags")
        .and_then(|t| crate::engine::wire::parse_tags(&t).ok())
        .filter(|t| !t.is_empty())
    {
        obj["tags"] = serde_json::json!(tags);
    }
    if let Some(cmb) = d.container_peak_mb {
        obj["container_peak_mb"] = cmb.into();
    }
    if let Some(ref sig) = d.stopped_sig {
        obj["stopped_sig"] = sig.clone().into();
    }
    obj
}

/// Measured memory per task: a flat file per task key, one "workers peak_mb" line per run, the last
/// 10 kept, and the last 2x-span fit (a `fit` line), under $XDG_STATE_HOME/nicely/mem (default
/// ~/.local/state).
pub(crate) mod history {
    use crate::pool::Want;
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    const KEEP: usize = 10;

    fn path(key: &str) -> PathBuf {
        let name: String = key
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .take(80)
            .collect();
        let hash = key.bytes().fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ b as u64).wrapping_mul(0x100000001b3)
        });
        crate::state_dir()
            .join("mem")
            .join(format!("{name}-{hash:016x}"))
    }

    /// One recorded run: its workers, its peak MB (0: not measured), how long it ran, its tree's
    /// CPU time (None: recorded before it was), the most cores it kept busy at once, in thousandths
    /// (over `PEAK_WINDOW`; None: recorded before it was), and whether it was killed at its cap (then
    /// the peak is a guess: twice what was seen).
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct Run {
        pub workers: usize,
        pub mb: u64,
        pub killed: bool,
        /// It ended some other way than finishing (a nonzero exit, a signal): what it measured is
        /// a floor for memory, but says nothing about how long it takes, or that it fits.
        pub failed: bool,
        /// Its task ran with `--unmeasured`: what was measured isn't its work.
        pub unmeasured: bool,
        /// True when `mb` measures only the wrapped command without its containers. Set for
        /// `--container-mem` runs that recorded the command's own cgroup scope peak (on a Linux
        /// task slice) or process-tree peak (without a slice).
        pub client_only: bool,
        pub dur_ms: u64,
        pub cpu_ms: Option<u64>,
        pub peak_mc: Option<u64>,
        /// Observed container peak memory (MB) when measurable (`cmb=<MB>`). Telemetry only.
        pub container_peak_mb: Option<u64>,
        /// Max positive delta (MB) of the Linux Docker daemon cgroup over an `--unmeasured`
        /// task's window (`dmb=<MB>`). Telemetry only.
        pub daemon_peak_mb: Option<u64>,
        /// Max positive delta (MB) of Linux daemon cgroup `memory.stat` `anon` over an
        /// `--unmeasured` task's window (`danon=<MB>`). Telemetry only.
        pub daemon_anon_peak_mb: Option<u64>,
        /// Concurrent `--unmeasured` tasks sharing the Docker daemon (`dsh=<N>`; `1` is usable,
        /// `>1` is an upper bound). Telemetry only.
        pub daemon_shared: Option<usize>,
        /// True when containers were measured through rootful Docker's root-level slice
        /// (`cg=rootful-twin` token on disk).
        pub rootful_twin: bool,
    }

    /// A line: "[failed] workers peak_mb [dur_ms [cpu_ms [peak_mc]]] [killed] [unmeasured] [client_only] [cmb=<MB>] [dmb=<MB>] [dsh=<N>] [danon=<MB>] [cg=rootful-twin]"
    /// (optional fields may be omitted). A reader that does not know a trailing token ignores it,
    /// and skips a `failed` line (its first field is not a number) rather than reading it as
    /// finished.
    pub fn parse(l: &str) -> Option<Run> {
        let mut f: Vec<&str> = l.split_whitespace().collect();
        let failed = f.first() == Some(&"failed");
        if failed {
            f.remove(0);
        }
        Some(Run {
            workers: f.first()?.parse().ok()?,
            mb: f.get(1)?.parse().ok()?,
            killed: f.contains(&"killed"),
            failed,
            unmeasured: f.contains(&"unmeasured"),
            client_only: f.contains(&"client_only"),
            dur_ms: f.get(2).and_then(|v| v.parse().ok()).unwrap_or(0),
            cpu_ms: f.get(3).and_then(|v| v.parse().ok()),
            peak_mc: f.get(4).and_then(|v| v.parse().ok()),
            container_peak_mb: f
                .iter()
                .find_map(|tok| tok.strip_prefix("cmb=")?.parse().ok()),
            daemon_peak_mb: f
                .iter()
                .find_map(|tok| tok.strip_prefix("dmb=")?.parse().ok()),
            daemon_anon_peak_mb: f
                .iter()
                .find_map(|tok| tok.strip_prefix("danon=")?.parse().ok()),
            daemon_shared: f
                .iter()
                .find_map(|tok| tok.strip_prefix("dsh=")?.parse().ok()),
            rootful_twin: f.contains(&"cg=rootful-twin"),
        })
    }

    /// Recorded runs from `path`, oldest first.
    pub fn load_from(path: &std::path::Path) -> Vec<Run> {
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter_map(parse)
            .collect()
    }

    /// Recorded runs, oldest first.
    pub fn load(key: &str) -> Vec<Run> {
        load_from(&path(key))
    }

    /// The raw upper-envelope fit `fixed + per_worker * w` (before headroom) of the last ring whose
    /// clean evidence spanned at least 2x in width, `widest` its widest clean width. Kept so an
    /// undeclared ranged task keeps its slope after the narrow run ages out of the ring, until a
    /// run in the ring peaks above it at its own width.
    #[derive(Clone, Copy, Debug, PartialEq)]
    pub struct Fit {
        pub fixed: f64,
        pub per_worker: f64,
        pub widest: usize,
        pub client_only: bool,
    }

    impl Fit {
        /// No measured run of its `client_only` kind peaked above it at its own width.
        fn holds(&self, h: &[Run]) -> bool {
            evidence(h, self.client_only)
                .iter()
                .all(|r| r.mb as f64 <= self.fixed + self.per_worker * r.workers.max(1) as f64)
        }
    }

    /// A line: "fit fixed per_worker widest [client_only]". Its first field is not a number, so
    /// [`parse`] (and an older reader) skips it.
    fn parse_fit(l: &str) -> Option<Fit> {
        let f: Vec<&str> = l.split_whitespace().collect();
        if f.first() != Some(&"fit") {
            return None;
        }
        Some(Fit {
            fixed: f.get(1)?.parse().ok()?,
            per_worker: f.get(2)?.parse().ok()?,
            widest: f.get(3)?.parse().ok()?,
            client_only: f.contains(&"client_only"),
        })
    }

    /// The fit kept in `path`, if any.
    pub fn kept_fit_from(path: &std::path::Path) -> Option<Fit> {
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .find_map(parse_fit)
    }

    /// The fit kept for `key`, if any.
    pub fn kept_fit(key: &str) -> Option<Fit> {
        kept_fit_from(&path(key))
    }

    /// Expected run time (ms) for a scheduler's reservations when it can't model one: the longest
    /// recent run that finished (a killed run says little about how long it would have taken); 0 =
    /// unknown.
    pub fn duration(h: &[Run]) -> u64 {
        finished(h).map(|r| r.dur_ms).max().unwrap_or(0)
    }

    /// The share of a measured value added before acting on it (memory, cores, the cap): a quarter,
    /// so a run a little heavier than the heaviest seen still fits.
    pub const HEADROOM: f64 = 1.25;

    /// Runs shorter than this carry no memory-shape evidence: the wrapper samples memory every
    /// 200 ms, so a shorter run can finish before its peak is seen (reported as ~1 MB).
    pub const MIN_MEM_EVIDENCE_MS: u64 = 400;

    /// Fits the smallest non-decreasing affine upper envelope `mem(w) = fixed + per_worker * w`
    /// (`fixed >= 0`, `per_worker >= 0`) lying on or above every `(width, peak_mb)` observation's
    /// per-width maximum, before headroom is applied.
    ///
    /// Minimizes `fixed + per_worker * w_mid` at the midpoint `w_mid = (w_min + w_max) / 2` of the
    /// observed width span (equivalently the area under the line over `[w_min, w_max]`), breaking
    /// ties toward gentler slopes. Every extreme point of the feasible polyhedron
    /// `{ (F, p) : F >= 0, p >= 0, F + p*w_i >= y_i }` is either `p = 0`, `F = 0`, or an edge of
    /// the upper convex hull of `(w_i, y_i)`, so checking those vertices is globally optimal.
    ///
    /// Returns `None` when fewer than two distinct widths are present.
    pub fn fit_upper_envelope(points: &[(usize, u64)]) -> Option<(f64, f64)> {
        let mut by_width: BTreeMap<usize, u64> = BTreeMap::new();
        for &(w, peak) in points {
            let w = w.max(1);
            by_width
                .entry(w)
                .and_modify(|m| *m = (*m).max(peak))
                .or_insert(peak);
        }
        let env: Vec<(usize, u64)> = by_width.into_iter().collect();
        if env.len() < 2 {
            return None;
        }

        // Upper convex hull of the width-sorted envelope points via Andrew's monotone chain.
        // Point B lies on or below segment AC iff slope(AB) <= slope(BC) in exact i128 arithmetic.
        let mut hull: Vec<(usize, u64)> = Vec::with_capacity(env.len());
        for pt in &env {
            while hull.len() >= 2 {
                let (wa, ya) = hull[hull.len() - 2];
                let (wb, yb) = hull[hull.len() - 1];
                let (wc, yc) = *pt;
                let lhs = (yb as i128 - ya as i128) * (wc as i128 - wb as i128);
                let rhs = (yc as i128 - yb as i128) * (wb as i128 - wa as i128);
                if lhs <= rhs {
                    hull.pop();
                } else {
                    break;
                }
            }
            hull.push(*pt);
        }

        let w_mid = (env.first()?.0 + env.last()?.0) as f64 / 2.0;
        let max_peak = env.iter().map(|&(_, y)| y).max().unwrap_or(0) as f64;
        let p_zero_fixed = env
            .iter()
            .map(|&(w, y)| y as f64 / w as f64)
            .fold(0.0_f64, f64::max);

        let mut best = (max_peak, 0.0_f64);
        let mut consider = |f: f64, p: f64| {
            let cur = f + p * w_mid;
            let best_val = best.0 + best.1 * w_mid;
            if cur < best_val - 1e-9 || ((cur - best_val).abs() <= 1e-9 && p < best.1) {
                best = (f, p);
            }
        };

        // Boundary vertex F = 0 (pure per-worker scaling through the origin).
        consider(0.0, p_zero_fixed);

        // Interior vertices: edges of the upper convex hull with positive slope and F >= 0.
        for edge in hull.windows(2) {
            let (wa, ya) = edge[0];
            let (wb, yb) = edge[1];
            if yb <= ya {
                continue;
            }
            // Intercept `ya - ((yb - ya) / (wb - wa)) * wa >= 0` iff `ya * wb >= yb * wa`.
            if (ya as u128) * (wb as u128) < (yb as u128) * (wa as u128) {
                continue;
            }
            let p = (yb - ya) as f64 / (wb - wa) as f64;
            // Recompute intercept across all points to absorb any 1-ULP slope rounding.
            let f = env
                .iter()
                .map(|&(w, y)| y as f64 - p * w as f64)
                .fold(0.0_f64, f64::max);
            consider(f, p);
        }

        Some(best)
    }

    /// Measured runs with the same `client_only` flag, dropping entries before any rootful-twin
    /// sighting.
    fn evidence(h: &[Run], client_only: bool) -> Vec<&Run> {
        drop_pre_twin_runs(
            h.iter()
                .filter(|r| !r.unmeasured && r.mb > 0 && r.client_only == client_only)
                .collect(),
        )
    }

    /// `(width, peak)` of the clean runs long enough to show their peak.
    fn fit_points(eligible: &[&Run]) -> Vec<(usize, u64)> {
        eligible
            .iter()
            .filter(|r| !r.killed && !r.failed && r.dur_ms >= MIN_MEM_EVIDENCE_MS)
            .map(|r| (r.workers.max(1), r.mb))
            .collect()
    }

    /// The upper-envelope fit of `points` when they span at least 2x in width (`widest >= 2 *
    /// narrowest`, which also implies at least two distinct widths).
    fn span_fit(points: &[(usize, u64)], client_only: bool) -> Option<Fit> {
        let w_min = points.iter().map(|&(w, _)| w).min()?;
        let widest = points.iter().map(|&(w, _)| w).max()?;
        if widest < w_min.saturating_mul(2) {
            return None;
        }
        let (fixed, per_worker) = fit_upper_envelope(points)?;
        Some(Fit {
            fixed,
            per_worker,
            widest,
            client_only,
        })
    }

    /// The ring's own 2x-span fit, unless a kept fit that still holds over the ring was built from
    /// wider runs: then the kept one, so a slope seen at w29 isn't lost to one from w1..w3.
    fn wider_fit(ring: Option<Fit>, kept: Option<Fit>, h: &[Run]) -> Option<Fit> {
        match (ring, kept.filter(|k| k.holds(h))) {
            (Some(r), Some(k)) if k.widest > r.widest => Some(k),
            (r, k) => r.or(k),
        }
    }

    /// Drops runs without `rootful_twin` that precede the first `rootful_twin` run.
    fn drop_pre_twin_runs(runs: Vec<&Run>) -> Vec<&Run> {
        match runs.iter().position(|r| r.rootful_twin) {
            Some(first_twin) => runs[first_twin..].to_vec(),
            None => runs,
        }
    }

    /// Sizes `want`'s fixed and per-worker memory from history `h`, never lowering the declared
    /// booking across `1..=want.cpu_max`.
    ///
    /// - When `want.mem_per_worker > 0` and the ring holds clean evidence runs (`!unmeasured`,
    ///   `!killed`, `!failed`, `mb > 0`, matching `client_only`, `dur_ms >= MIN_MEM_EVIDENCE_MS`) at
    ///   two or more distinct widths, fits `mem(w) = F + p * w` (`F >= 0, p >= 0`) from the per-width
    ///   upper envelope and applies [`HEADROOM`] (1.25).
    /// - When a ranged task (`hi > lo`) declares no memory
    ///   (`want.mem_fixed == 0 && want.mem_per_worker == 0`), runs the same upper-envelope fit
    ///   once clean evidence runs span at least 2x in width (`widest >= 2 * narrowest`, which also
    ///   requires at least two distinct widths), capping extrapolation past the widest observed
    ///   clean width `W` at `max(flat, fit(W)) + p * (w - W)` up to `2 * W` and holding the
    ///   booking flat at the `2 * W` value beyond `2 * W` via `want.mem_cap` when `p > 0` and
    ///   `2 * W < hi`, while keeping `w >= W` at or above the flat figure and honouring every
    ///   active per-run floor.
    /// - When an undeclared ranged task's ring spans less than 2x, or its `kept` fit (from
    ///   [`kept_fit`]) was built from wider runs and no run in the ring peaks above it, uses the
    ///   kept fit the same way, its widest width raised to the ring's widest clean width.
    /// - Otherwise (declared fixed-only `--mem`, fixed-width undeclared `--cpus N`, fewer than two
    ///   distinct clean widths, or undeclared evidence spanning less than 2x with no kept fit),
    ///   falls back to [`estimate`] unchanged.
    ///
    /// **Hard invariant:** at every width `w` in `1..=hi` (covering both the declared range
    /// `lo..=hi` and any grant clamped below `lo` by the server, a nested parent, or `--off-cpus`),
    /// the resulting booking `mem_for(want, w)` is never below
    /// `ceil(max_{r in active, r.workers <= w} r.mb * HEADROOM)` (and in particular never below
    /// any active run's `peak * 1.25` at its own width `<= hi`), nor below the declared booking
    /// `declared.mem_fixed + w * declared.mem_per_worker`. Beyond the widest observed width, the
    /// booking extrapolates linearly with non-negative slope `mem_per_worker` (flat when
    /// `mem_per_worker == 0`, and held flat past `2 * W` for undeclared ranged fits when
    /// `2 * W < hi`), so it never falls below `(widest observed peak) * 1.25`.
    pub fn size_memory(
        h: &[Run],
        kept: Option<Fit>,
        mut want: Want,
        client_only: bool,
    ) -> (Want, Option<usize>) {
        want.mem_cap = None;
        let lo = want.cpu_min.max(1);
        let hi = want.cpu_max.max(lo);
        let undeclared_ranged = want.mem_fixed == 0 && want.mem_per_worker == 0 && hi > lo;

        if want.mem_per_worker > 0 || undeclared_ranged {
            let eligible = evidence(h, client_only);

            // shortcut: `history::Run` does not record host `mem_pressure` (only the server
            // sampler and monthly event log observe it), so runs under non-OOM memory pressure are
            // not excluded from the fit. OOM-killed runs are marked `killed` and excluded below.
            let fit_points = fit_points(&eligible);

            let settled = |i: usize| {
                eligible[i + 1..]
                    .iter()
                    .any(|n| !n.killed && !n.failed && n.workers <= eligible[i].workers)
            };

            if want.mem_per_worker > 0 {
                if let Some((f_raw, p_raw)) = fit_upper_envelope(&fit_points) {
                    let f_fit = f_raw * HEADROOM;
                    let p_fit = p_raw * HEADROOM;

                    let d_lo = want.mem_fixed as f64 + want.mem_per_worker as f64 * lo as f64;
                    let d_hi = want.mem_fixed as f64 + want.mem_per_worker as f64 * hi as f64;
                    let l_lo = f_fit + p_fit * lo as f64;
                    let l_hi = f_fit + p_fit * hi as f64;

                    let (mut f_out, mut p_out) = if d_lo >= l_lo && d_hi >= l_hi {
                        // Declaration already covers the fitted envelope across [lo, hi].
                        (want.mem_fixed, want.mem_per_worker)
                    } else if (l_lo >= d_lo && l_hi >= d_hi) || lo == hi {
                        // Fitted envelope covers the declaration across [lo, hi].
                        (f_fit.ceil() as usize, p_fit.ceil() as usize)
                    } else {
                        // Declared and fitted lines cross inside (lo, hi). Because `max(D, L)` is
                        // convex on [lo, hi], the integer secant through `(lo, y_lo)` and `(hi, y_hi)`
                        // is the tightest non-decreasing line dominating both everywhere on [lo, hi].
                        let y_lo = d_lo.max(l_lo).ceil() as usize;
                        let y_hi = d_hi.max(l_hi).ceil() as usize;
                        let p = y_hi.saturating_sub(y_lo).div_ceil(hi - lo);
                        let f = y_lo.saturating_sub(p.saturating_mul(lo));
                        (f, p)
                    };

                    // Clamped server grants (`nominal < lo`), nested grants under a smaller parent,
                    // and `--off-cpus < lo` evaluate widths in `1..lo`. Flat/sub-linear fits
                    // (`p_out <= declared.mem_per_worker`) already stay at or above `D(w)` down to
                    // width 1 and are left untouched; steeper fits that drop below `D(1)` switch to
                    // the integer secant over `[1, hi]`, which dominates `max(D, L)` everywhere on
                    // `[1, hi]` by convexity (including `lo == hi > 1`).
                    let d_1 = want.mem_fixed.saturating_add(want.mem_per_worker);
                    if lo > 1 && f_out.saturating_add(p_out) < d_1 {
                        let l_1 = f_fit + p_fit;
                        let d_hi_int = want
                            .mem_fixed
                            .saturating_add(want.mem_per_worker.saturating_mul(hi));
                        let y_1 = d_1.max(l_1.ceil() as usize);
                        let y_hi = d_hi_int.max(l_hi.ceil() as usize);
                        p_out = y_hi.saturating_sub(y_1).div_ceil(hi - 1);
                        f_out = y_1.saturating_sub(p_out);
                    }

                    // Enforce the hard invariant by construction over all active floor runs (clean
                    // runs including short `< MIN_MEM_EVIDENCE_MS` spikes, failed runs, and unsettled
                    // OOM-killed runs). Checking each run at its own width `w_r <= hi` (and because
                    // `p_out >= 0`) guarantees coverage for every width `w` in `w_r..=hi` and beyond,
                    // including grants clamped below `lo`.
                    let max_deficit = eligible
                        .iter()
                        .enumerate()
                        .filter(|&(i, r)| !r.killed || !settled(i))
                        .filter_map(|(_, r)| {
                            let w_r = r.workers.max(1);
                            if w_r > hi {
                                return None;
                            }
                            let need = (r.mb as f64 * HEADROOM).ceil() as usize;
                            let have = f_out.saturating_add(p_out.saturating_mul(w_r));
                            Some(need.saturating_sub(have))
                        })
                        .max()
                        .unwrap_or(0);
                    f_out = f_out.saturating_add(max_deficit);

                    want.mem_fixed = f_out;
                    want.mem_per_worker = p_out;
                    let hist_mb = if p_out > 0 {
                        p_fit.ceil() as usize
                    } else {
                        f_out.max(f_fit.ceil() as usize)
                    };
                    return (want, Some(hist_mb));
                }
            } else {
                // Only fit a slope for undeclared ranged memory when clean evidence spans at least
                // 2x, in the ring or in the fit kept from an earlier ring (which `record_to` drops
                // once a run peaks above it); otherwise fall through to flat `estimate`.
                let ring_widest = fit_points.iter().map(|&(w, _)| w).max().unwrap_or(0);
                let fit = wider_fit(
                    span_fit(&fit_points, client_only),
                    kept.filter(|k| k.client_only == client_only),
                    h,
                )
                .map(|f| Fit {
                    widest: f.widest.max(ring_widest),
                    ..f
                });

                if let Some(fit) = fit {
                    let w_max = fit.widest;
                    let f_fit = fit.fixed * HEADROOM;
                    let p_fit = fit.per_worker * HEADROOM;
                    let fit_w_max = f_fit + p_fit * w_max as f64;

                    let active: Vec<(usize, usize)> = eligible
                        .iter()
                        .enumerate()
                        .filter(|&(i, r)| !r.killed || !settled(i))
                        .map(|(_, r)| (r.workers.max(1), (r.mb as f64 * HEADROOM).ceil() as usize))
                        .collect();
                    let flat_need = active.iter().map(|&(_, need)| need).max().unwrap_or(0);
                    let anchor = flat_need.max(fit_w_max.ceil() as usize);

                    // Pivot the integer line `F + p * w` through `(w_max, anchor)` with the
                    // steepest slope `p <= floor(p_fit)` that clears every active floor run at
                    // `w_r < w_max` (`w_r <= hi`); flooring `p_fit` keeps extrapolation within
                    // the cap and guarantees `F >= 0`.
                    let mut p_out = p_fit.floor() as usize;
                    for &(w_r, need_r) in &active {
                        if w_r < w_max && w_r <= hi {
                            p_out = p_out.min(anchor.saturating_sub(need_r) / (w_max - w_r));
                        }
                    }
                    let f_out = anchor.saturating_sub(p_out.saturating_mul(w_max));
                    let cap_w = w_max.saturating_mul(2);

                    want.mem_fixed = f_out;
                    want.mem_per_worker = p_out;
                    want.mem_cap = (p_out > 0 && cap_w < hi)
                        .then(|| f_out.saturating_add(p_out.saturating_mul(cap_w)));
                    let hist_mb = if p_out > 0 { p_out } else { f_out };
                    return (want, Some(hist_mb));
                }
            }
        }

        let est = estimate(
            h,
            want.mem_fixed,
            want.mem_per_worker,
            want.cpu_max,
            client_only,
        );
        if let Some(mb) = est {
            let mem = if want.mem_per_worker > 0 {
                &mut want.mem_per_worker
            } else {
                &mut want.mem_fixed
            };
            *mem = (*mem).max(mb);
        }
        (want, est)
    }

    /// MB to ask for: the highest recorded peak (per worker, or for the whole task) plus 25%, over the
    /// runs that finished and the kills no finished run has settled since (a measured peak beats a
    /// killed run's guess, but only one that ran after it, at no more workers), with failed runs'
    /// peaks as a floor; with only failed runs, only above what it declared. Per worker when it
    /// declared memory per worker (`per`), beside its fixed memory (`fixed`, which stays): one run
    /// can't tell its fixed part from its workers', so taking its real fixed part to be anywhere up
    /// to the declared one, what each worker may need at any width up to its widest (`hi`):
    /// peak/workers less fixed/max(hi, workers). None without history. The max, not a p90: over 10
    /// runs a p90 is the 9th value, so one spike in ten would be ignored and then OOM-killed the
    /// next time it happens.
    pub fn estimate(
        h: &[Run],
        fixed: usize,
        per: usize,
        hi: usize,
        client_only: bool,
    ) -> Option<usize> {
        let (per_worker, declared) = if per > 0 { (true, per) } else { (false, fixed) };
        let h = evidence(h, client_only);
        // Without a finished run or a kill, what failed runs used (they may have stopped early)
        // only ever raises its declaration.
        let floor_only = h.iter().all(|r| r.failed);
        // Settled by a run that finished after it at no more workers (any number, when memory
        // isn't per worker): a finished run at 8 says nothing about each worker's share at 2.
        let settled = |i: usize| {
            h[i + 1..]
                .iter()
                .any(|n| !n.killed && !n.failed && (!per_worker || n.workers <= h[i].workers))
        };
        h.iter()
            .enumerate()
            .filter(|&(i, r)| !r.killed || !settled(i))
            .map(|(_, r)| {
                if per_worker {
                    // Its real fixed part is somewhere up to the declared one: the most each
                    // worker may then need at any width up to `hi`.
                    let w = r.workers.max(1);
                    // (Below the width it ran at, its fixed part may be all that's declared.)
                    (r.mb as f64 / w as f64 - fixed as f64 / hi.max(w) as f64).max(0.0)
                } else {
                    r.mb as f64
                }
            })
            .max_by(f64::total_cmp)
            .map(|m| (m * HEADROOM).ceil() as usize)
            .filter(|&m| !floor_only || m > declared)
    }

    /// Raw highest 1 s peak (millicores) across recent clean runs (no extra headroom margin;
    /// ADR 0001 §4). Killed runs only without a finished one.
    pub fn peak_mc(h: &[Run]) -> Option<u64> {
        clean(h).filter_map(|r| r.peak_mc).max()
    }

    /// Cores to expect it to use: the highest average (CPU time over wall time) of its recent runs,
    /// plus a quarter, as for memory; killed runs only without a finished one. None without a
    /// measured run. One decimal.
    pub fn cores(h: &[Run]) -> Option<f64> {
        let h: Vec<&Run> = h
            .iter()
            .filter(|r| r.cpu_ms.is_some() && r.dur_ms > 0 && !r.failed)
            .collect();
        let clean = h.iter().any(|r| !r.killed);
        h.iter()
            .filter(|r| !clean || !r.killed)
            .map(|r| r.cpu_ms.unwrap() as f64 / r.dur_ms as f64)
            .max_by(f64::total_cmp)
            .map(|c| (c * HEADROOM * 10.0).round() / 10.0)
    }

    /// How long each finished run says it takes, as (serial ms, parallel CPU-ms, the cores that
    /// work was spread over), so the server can expect the longest of `serial + work / width` at the
    /// width it grants (Amdahl), never spread wider than that run was. From a run's wall time T and
    /// CPU time C at the cores it kept busy at once (w, its workers or its peak if lower): its CPU
    /// time is at most all parallel work, p = min(C, T·w) (no more than w cores do in T), and the
    /// rest of the wall time serial, s = T - p/w. A serial phase may wait rather than compute, so no other split is safe: at fewer workers
    /// than it had this is the longest it can take, and at its own width it gives back T. A run on
    /// one core, without CPU time, or busier on average than its workers past the quarter (its own
    /// threads, whatever its width), is all serial. Each run on its own: one run's serial time
    /// with another's spread would say faster than either. Empty without a finished run with a
    /// duration.
    pub fn model(h: &[Run]) -> Vec<(u64, u64, f64)> {
        finished(h)
            .filter(|r| r.dur_ms > 0) // a line from before durations were recorded
            .map(|r| {
                let (t, workers) = (r.dur_ms as f64, r.workers as f64);
                let Some(c) = r.cpu_ms.map(|c| c as f64) else {
                    return (r.dur_ms, 0, 1.0);
                };
                let w = r
                    .peak_mc
                    .map_or(workers, |m| m as f64 / 1000.0)
                    .min(workers);
                if w <= 1.0 || c > t * workers * HEADROOM {
                    return (r.dur_ms, 0, 1.0);
                }
                // Its work spread over w cores fits in its time (more CPU is its own threads, or a
                // peak read a hair low from its average), so at its own width it takes T, no more.
                let p = c.min(t * w);
                ((t - p / w).max(0.0).round() as u64, p.round() as u64, w)
            })
            .collect()
    }

    /// The most cores worth granting it: the most it kept busy at once in a run that had more
    /// workers than that (plus a quarter, as for memory; one decimal). A run that kept (nearly)
    /// every worker busy at once, within that quarter, says nothing about how many more it could
    /// use, unless a wider run kept at least as many busy and still stopped short of its own width
    /// (so a run capped at its limit, peaking there again, keeps the cap): otherwise None, no limit
    /// known, until such a run shows one. So a suite with serial phases started narrow isn't
    /// held there, and a no-op build that never got past one core doesn't cap a full one. Killed
    /// runs only without a finished one.
    pub fn cap(h: &[Run]) -> Option<f64> {
        let h: Vec<(usize, f64)> = clean(h)
            .filter_map(|r| Some((r.workers, r.peak_mc? as f64 / 1000.0)))
            .collect();
        let (busy, short): (Vec<_>, Vec<_>) =
            h.iter().partition(|(w, p)| p * HEADROOM >= *w as f64);
        // Busy, but no busier than a wider run that stopped short: still that run's limit.
        let explained = |&(w, bp): &(usize, f64)| short.iter().any(|&(sw, sp)| sw > w && sp >= bp);
        if !busy.iter().all(explained) {
            return None;
        }
        short
            .iter()
            .map(|(_, p)| p * HEADROOM)
            .max_by(f64::total_cmp)
            .map(|c| (c * 10.0).round() / 10.0)
    }

    /// Runs that finished.
    fn finished(h: &[Run]) -> impl Iterator<Item = &Run> {
        h.iter().filter(|r| !r.killed && !r.failed)
    }

    /// Runs that finished, or every run if none did.
    fn clean(h: &[Run]) -> impl Iterator<Item = &Run> {
        let any = h.iter().any(|r| !r.killed && !r.failed);
        h.iter().filter(move |r| !r.failed && (!any || !r.killed))
    }

    fn format_line(r: &Run) -> String {
        format!(
            "{}{} {} {}{}{}{}{}{}{}{}{}{}{}\n",
            if r.failed && !r.killed { "failed " } else { "" },
            r.workers,
            r.mb,
            r.dur_ms,
            r.cpu_ms.map_or_else(String::new, |c| format!(" {c}")),
            r.cpu_ms
                .and(r.peak_mc)
                .map_or_else(String::new, |p| format!(" {p}")),
            if r.killed { " killed" } else { "" },
            if r.unmeasured { " unmeasured" } else { "" },
            if r.client_only { " client_only" } else { "" },
            r.container_peak_mb
                .map_or_else(String::new, |c| format!(" cmb={c}")),
            r.daemon_peak_mb
                .map_or_else(String::new, |d| format!(" dmb={d}")),
            r.daemon_shared
                .map_or_else(String::new, |s| format!(" dsh={s}")),
            r.daemon_anon_peak_mb
                .map_or_else(String::new, |a| format!(" danon={a}")),
            if r.rootful_twin {
                " cg=rootful-twin"
            } else {
                ""
            },
        )
    }

    /// Appends `run`, keeps the last [`KEEP`] runs, and writes the fit chosen by [`wider_fit`] as a
    /// `fit` line.
    pub fn record_to(path: &std::path::Path, run: Run) {
        let mut h = load_from(path);
        h.push(run);
        let h = &h[h.len().saturating_sub(KEEP)..];
        let fit = wider_fit(
            span_fit(&fit_points(&evidence(h, run.client_only)), run.client_only),
            kept_fit_from(path).filter(|k| k.client_only == run.client_only),
            h,
        );
        let body: String = h
            .iter()
            .map(format_line)
            .chain(fit.map(|f| {
                format!(
                    "fit {} {} {}{}\n",
                    f.fixed,
                    f.per_worker,
                    f.widest,
                    if f.client_only { " client_only" } else { "" }
                )
            }))
            .collect();
        let _ = std::fs::create_dir_all(path.parent().unwrap())
            .and_then(|_| std::fs::write(path, body));
    }

    pub fn record(key: &str, run: Run) {
        record_to(&path(key), run);
    }
}

#[cfg(test)]
mod tests;
