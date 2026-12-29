mod docker;
mod handoff;
mod share;
mod slice;
mod watch;
use handoff::hand_off;
pub use handoff::{exec_server_binary, other_server, route_run, server_to_hand_to};
pub(crate) use slice::{GATE_ARG, launch as launch_gate, reap_task_slice, sweep_stale_slices};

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

pub(crate) fn size_mb(v: &str) -> Option<usize> {
    let (num, mul) = match v.chars().last()? {
        'G' | 'g' => (&v[..v.len() - 1], 1024.0),
        'M' | 'm' => (&v[..v.len() - 1], 1.0),
        'K' | 'k' => (&v[..v.len() - 1], 1.0 / 1024.0),
        _ => (v, 1.0),
    };
    num.parse::<f64>().ok().map(|n| (n * mul).round() as usize)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CpuRange {
    min: usize,
    max: Option<usize>,
}

impl CpuRange {
    fn resolve(self, machine_cpus: usize) -> (usize, usize) {
        let max = match self.max {
            Some(b) => b,
            None => machine_cpus.max(self.min),
        };
        (self.min, max)
    }
}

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

pub(crate) const CONTAINER_MEM_PER_WORKER_MIN_VERSION: &str = "0.8.21";
pub(crate) const SHARE_MIN_VERSION: &str = "0.12.0";

pub(crate) fn container_mem_at(fixed: usize, per_worker: usize, width: usize) -> usize {
    fixed.saturating_add(width.saturating_mul(per_worker))
}

fn usage() -> i32 {
    eprintln!(
        "usage: nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class interactive|gate|background] [--key K] [--docker] [--unmeasured] [--share NAME] -- CMD... ({{cpus}} {{workers}} {{mem}})"
    );
    64
}

pub mod labels;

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
    #[arg(long, value_parser = |v: &str| v.parse::<usize>().ok().filter(|&n| n >= 1).ok_or("expected a whole number >= 1"))]
    off_cpus: Option<usize>,
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    mem_per_worker: Option<usize>,
    #[arg(long = "mem", allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    mem_fixed: Option<usize>,
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    container_mem: Option<usize>,
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| size_mb(v).ok_or("expected a memory size"))]
    container_mem_per_worker: Option<usize>,
    #[arg(long = "class", allow_hyphen_values = true)]
    class: Option<String>,
    #[arg(long, allow_hyphen_values = true)]
    key: Option<String>,
    #[arg(long, conflicts_with = "unmeasured")]
    docker: bool,
    #[arg(long)]
    unmeasured: bool,
    #[arg(long, allow_hyphen_values = true)]
    share: Option<String>,
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

impl TaskOptions {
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
            docker,
            unmeasured,
            share,
            command: _,
        } = self;
        let flags = [
            (*docker, "--docker", "0.12.0"),
            (off_cpus.is_some(), "--off-cpus", "0.8.6"),
            (*unmeasured, "--unmeasured", "0.8.9"),
            (container_mem.is_some(), "--container-mem", "0.8.14"),
            (
                container_mem_per_worker.is_some(),
                "--container-mem-per-worker",
                CONTAINER_MEM_PER_WORKER_MIN_VERSION,
            ),
            (share.is_some(), "--share", SHARE_MIN_VERSION),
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

fn wait_every() -> Duration {
    std::env::var("NICELY_WAIT_EVERY")
        .ok()
        .and_then(|v| v.parse().ok())
        .map_or(Duration::from_secs(15), Duration::from_secs_f64)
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
    "--share",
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
    // Constraint: the class never changes OS priority: on a saturated Mac a background-QoS
    // task starves outright.
    let cls = options
        .class
        .unwrap_or_else(|| std::env::var("NICELY_CLASS").unwrap_or_else(|_| "background".into()));
    if class(&cls).is_none() {
        return usage();
    }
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
    let container_flags_given = container_mem_mb > 0 || container_mem_per_worker_mb > 0;
    let client_mem_declared = want.mem_fixed + want.mem_per_worker > 0;
    let off_cpus = options.off_cpus.map_or(cpu_max, |n| n.min(machine_cpus));
    let key = options.key;
    let cmd = &options.command;
    if !crate::config::current().0 {
        return run_off(&want, off_cpus, machine_cpus, cmd);
    }
    let unmeasured = options.unmeasured;
    if unmeasured {
        want.cpu_min = want.cpu_max;
    }
    // Constraint: wrappers in CMD may be older nicely versions that read only NICELY.
    // Constraint: set_var and remove_var are sound only while no other thread runs.
    unsafe { std::env::set_var("NICELY", "1") };
    let moon_target = std::env::var("MOON_TARGET").ok();
    let task_label = labels::task_label(moon_target.as_deref(), key.as_deref(), cmd);
    let cwd = std::env::current_dir().unwrap_or_default();
    let run_label = labels::run_label(std::env::var("NICELY_LABEL").ok().as_deref(), &cwd);
    let repo = labels::repo(&cwd);

    let key = key.or(moon_target).unwrap_or_else(|| cmd.join(" "));
    let hist = history::load(&key);
    let measured: Vec<history::Run> = if unmeasured {
        vec![]
    } else {
        hist.iter().filter(|r| !r.unmeasured).copied().collect()
    };
    let nested = std::env::var_os("NICELY_PARENT").is_some();
    let (docker, container_mem_mb, container_mem_per_worker_mb) = match docker::Docker::prepare(
        options.docker && !nested,
        &measured,
        &mut want,
        container_mem_mb,
        container_mem_per_worker_mb,
    ) {
        Ok(request) => request,
        Err(code) => return code,
    };
    let separate_container_booking = container_mem_mb > 0 || container_mem_per_worker_mb > 0;
    let declared = want;
    let kept_fit = (!unmeasured).then(|| history::kept_fit(&key)).flatten();
    let hist_mb;
    (want, hist_mb) = history::size_memory(&measured, kept_fit, want, separate_container_booking);
    let fallback_want = want;

    let group = std::env::var("NICELY_GROUP")
        .ok()
        .filter(|g| !g.is_empty() && !g.contains(char::is_whitespace))
        .or_else(moon_ancestor)
        .unwrap_or_else(|| std::process::id().to_string());

    // Constraint: a systemd scope of a nested task's own would be a sibling of its parent's,
    // outside the parent's memory measurement and MemoryMax.
    let top_level_linux = cfg!(target_os = "linux") && !nested;
    let no_scope = (top_level_linux && !cgroup_off())
        .then(no_user_manager)
        .flatten();
    let scoped = top_level_linux && !cgroup_off() && no_scope.is_none();
    let unscoped = top_level_linux && !scoped;

    let target = std::env::var_os("NICELY_PARENT").map_or_else(sock_path, PathBuf::from);
    let dir = runtime_dir();
    let sub = dir.join(format!("n{}.sock", std::process::id()));
    for sock_check in [&target, &sub] {
        if let Err(msg) = check_socket_path(sock_check) {
            eprintln!("nicely: {msg}");
            return 70;
        }
    }
    let mut handed = std::env::var_os("NICELY_HANDOFF").map(|v| v.to_string_lossy().into_owned());
    unsafe { std::env::remove_var("NICELY_HANDOFF") };
    let handed_arrival_ms = std::env::var("NICELY_REQUEUE")
        .ok()
        .and_then(|v| v.parse::<u64>().ok());
    unsafe { std::env::remove_var("NICELY_REQUEUE") };
    if let Some(ms) = handed_arrival_ms {
        handoff::REQUEUE_MS.store(ms, std::sync::atomic::Ordering::Relaxed);
    }
    unsafe { crate::supervise::take_handoff_no_job_control() };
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
    let tags = labels::tags();
    let share_key = share::want_key_or_warn(options.share.as_deref(), nested);
    let (stream, grant_reply) = match conn {
        Ok(mut s) => {
            let w = &want;
            let want_line = format!(
                "WANT {} {} {} {} {cls} {} {group} task={} run={} pid={} enforce={} wait=1 proto={}{}{}{}{}{}{}{}{}{}{}{} task_id={task_id}{}{}{}{share_key}",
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
                docker::want_key(docker.as_ref()),
                if unmeasured { " unmeasured=1" } else { "" },
                if unscoped { " unscoped=1" } else { "" },
                std::env::var("T3CODE_THREAD_ID")
                    .map_or_else(|_| String::new(), |t| format!(" thread={}", enc(&t))),
                if tags.is_empty() {
                    String::new()
                } else {
                    format!(" tags={}", enc(&tags))
                },
                repo.as_deref()
                    .map_or_else(String::new, |r| format!(" repo={r}"))
            );
            let every = wait_every();
            let asked = std::time::Instant::now();
            let mut said: Option<std::time::Instant> = None;
            let mut lost = 0;
            let arrived_ms = handed_arrival_ms.unwrap_or_else(|| now_ms() as u64);
            'ask: loop {
                if lost > 0 || handed_arrival_ms.is_some() {
                    let _ = writeln!(s, "{want_line} arrived_ms={arrived_ms}");
                } else {
                    let _ = writeln!(s, "{want_line}");
                }
                let mut r = BufReader::new(s.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    let n = r.read_line(&mut line).unwrap_or(0);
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
            eprintln!(
                "nicely: no server at {} ({e}): running ungoverned with {off_cpus} CPUs",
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
    if docker.as_ref().is_some_and(|d| {
        stream.is_none() || !d.fits_vm_grant(grant_reply.cmem_vm_mb, grant_reply.alone.as_ref())
    }) {
        eprintln!("nicely: no matching Docker grant, check the server and Docker context");
        return 69;
    }
    let grant = grant_reply.grant;
    let cmem_host_mb = grant_reply.cmem_host_mb;
    let cmem_vm_mb = grant_reply.cmem_vm_mb;
    grant_reply.log(&key);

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
    // Constraint: in a sandbox's pid namespace another wrapper can have this one's pid; the server
    // finds a task's units by its host pid.
    let unit_pid = grant_reply
        .host_pid
        .unwrap_or_else(|| std::process::id() as i32);
    let unit = format!("nicely-{unit_pid}");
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
    let cpu_limit = std::env::var("NICELY_CPU_LIMIT").as_deref() != Ok("none");
    // Constraint: systemd reads `-` in a slice name as nesting, hence `_`.
    let slice = format!("nicely_{unit_pid}.slice");
    let slice_lock = scoped.then(|| slice::lock_and_sweep(&slice)).flatten();
    let sliced = slice_lock.is_some() && start_slice(&slice, grant.cpus, slice_cap, cpu_limit);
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
        // Constraint: Chromium moves itself into a scope of its own over the session bus, escaping the
        // limits. systemd-run itself needs the bus, so only CMD loses it.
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
        c.env("DBUS_SESSION_BUS_ADDRESS", user_bus());
    }
    if sliced {
        c.env("NICELY_CGROUP_PARENT", &slice);
    } else if !nested {
        c.env_remove("NICELY_CGROUP_PARENT");
    }
    if !governed {
        c.env_remove("NICELY_CONTAINER_ARGS");
        c.env_remove("NICELY_TASK_ID");
    } else if !nested {
        let cmem_for_cap = if container_flags_given {
            declared_cmem_at_grant.max(cap_cmem_host_mb).max(cmem_vm_mb)
        } else {
            0
        };
        let container_cap = container_cap_mb(
            cmem_for_cap,
            if docker.is_some() { 0 } else { cap },
            grant_reply.mem_ceiling_mb,
        );
        c.env("NICELY_TASK_ID", &task_id);
        c.env(
            "NICELY_CONTAINER_ARGS",
            container_args(sliced.then_some(slice.as_str()), container_cap, &task_id),
        );
    } else {
        c.env("NICELY_TASK_ID", &task_id);
    }

    let stats = Arc::new(watch::Watch::default());
    let twin = Arc::new(Mutex::new(
        crate::runtime::sampler::RootfulTwinTracker::new(Path::new("/sys/fs/cgroup"), unit_pid),
    ));
    let docker_usage = docker.map(|d| {
        d.start(
            task_id,
            sliced.then(|| PathBuf::from(cgroup(true, unit_pid))),
            stats.done.clone(),
        )
    });
    let watch = watch::CommandWatch {
        scoped,
        sliced,
        unit_pid,
        mem_cap_mb: cap,
        twin: twin.clone(),
        docker: docker_usage.clone(),
    };
    let counters = stats.clone();
    if let Some(why) = &no_scope {
        eprintln!(
            "nicely: {why}: running without a systemd scope, so the kernel won't hold this task to \
             its grant (NICELY_CGROUP=0 runs so without this warning)"
        );
    }
    let reaped_before = reaped_peak_mb();
    let reaped_cpu_before = reaped_cpu_ms();
    let started = std::time::Instant::now();
    let Some(outcome) = supervise(
        c,
        move |pid, own_pgrp| {
            if let Some(gate) = gate {
                gate.open();
            }
            watch.start(counters, pid, own_pgrp)
        },
        |line| up.send(line),
    ) else {
        std::process::exit(127)
    };
    let mut rc = outcome.rc;
    let stopped = outcome.cancelled;
    let stopped_sig = outcome.stopped_sig;
    let dur_ms = started.elapsed().as_millis() as u64;
    // Constraint: RUSAGE_CHILDREN counts every reaped child, so read it before reaping systemctl.
    let reaped_cpu = reaped_cpu_ms().saturating_sub(reaped_cpu_before);
    let _ = nest
        .1
        .wait_timeout_while(nest.0.lock().unwrap(), Duration::from_secs(5), |n| {
            n.open > 0
        });
    let _ = std::fs::remove_file(&sub);
    sweep_private_fifos(&sub);
    // Constraint: ru_maxrss is the largest single reaped process and survives exec. In a scope,
    // memory.peak is already the kernel's high-water mark, and resident size would add file pages
    // charged elsewhere. On macOS resident size counts clean file pages that phys_footprint omits.
    let reaped = if cfg!(target_os = "macos") || scoped {
        0
    } else {
        Some(reaped_peak_mb())
            .filter(|&r| r > reaped_before)
            .unwrap_or(0)
    };
    stats.done.store(true, Relaxed);
    let docker_summary = docker::finish(docker_usage);

    let (slice_oom, twin_detected, container_left_running) = if sliced {
        let cg = cgroup(true, unit_pid);
        let (ms, mb, thr, detected, leftovers) = {
            let mut t = twin.lock().unwrap_or_else(|e| e.into_inner());
            let (ms, mb, thr) = sample_sliced(Path::new(&cg), &mut t);
            let detected = t.detected();
            let leftovers = t.leftover_containers();
            (ms, mb, thr, detected, leftovers)
        };
        stats.cpu_ms.fetch_max(ms, Relaxed);
        stats.peak.fetch_max(mb, Relaxed);
        if let Some(us) = thr {
            stats.throttled_usec.fetch_max(us, Relaxed);
            stats.throttled_seen.store(true, Relaxed);
        }
        if leftovers.0 {
            eprintln!("{}", format_leftover_warning(&slice, &leftovers.1));
        }
        let oom = std::fs::read_to_string(format!("{cg}/memory.events")).is_ok_and(|v| {
            v.lines()
                .any(|l| l.strip_prefix("oom_kill ").is_some_and(|n| n != "0"))
        });
        // Constraint: `systemctl stop` alone waits out each unit's 90 s stop timeout for a container
        // whose PID 1 ignores SIGTERM. cgroup.kill needs Linux 5.14+.
        let _ = std::fs::write(format!("{cg}/cgroup.kill"), "1");
        stop_slice(&slice);
        (oom, detected, leftovers.0)
    } else {
        (false, false, false)
    };
    drop(slice_lock);
    let peak = stats
        .peak
        .load(Relaxed)
        .max(reaped)
        .max(outcome.leader_peak_kb >> 10);
    let kernel_oom = (scoped && oom_killed(&unit)) || slice_oom;
    let killed = stats.over.load(Relaxed) || (cap > 0 && kernel_oom);
    if kernel_oom && cap == 0 {
        eprintln!("nicely: the kernel OOM-killed in the task (no memory declared, so no cap)");
    }
    if killed {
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
    let peaks = docker_summary.memory_peaks(
        peak,
        stats.combined_peak.load(Relaxed),
        cmem_vm_mb > 0,
        separate_container_booking,
    );
    let reported_peak = if killed {
        peaks.reported.max(cap as u64)
    } else {
        peaks.reported
    };
    let scope_peak_mb = stats.scope_peak.load(Relaxed);
    let container_peak_mb =
        observed_container_peak_mb(sliced, container_flags_given, peak, scope_peak_mb);
    let (cpu_ms, peak_mc) = stats.report_cpu(&up, reaped_cpu, docker_summary.extra_cpu_ms, dur_ms);
    let sent_peak_mb = docker_summary.sent_peak_mb(container_peak_mb);
    up.report_containers(sent_peak_mb, twin_detected, container_left_running);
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
        peaks.history,
        scope_peak_mb,
        killed,
        cap,
    );
    let workers = grant.cpus;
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
                docker_mb: docker_summary.peak_mb,
                daemon_peak_mb,
                daemon_anon_peak_mb,
                daemon_shared,
                rootful_twin: twin_detected,
            },
        );
    }
    rc
}

#[cfg(test)]
pub(crate) fn sized(want: Want, h: &[history::Run], client_only: bool) -> (Want, Option<usize>) {
    history::size_memory(h, None, want, client_only)
}

pub(crate) fn mem_cap_key(w: &Want) -> String {
    w.mem_cap
        .filter(|&c| c > 0)
        .map_or_else(String::new, |cap| format!(" mem_cap_mb={cap}"))
}

pub(crate) fn model_key(m: &[(u64, u64, f64)]) -> String {
    let runs: Vec<String> = m.iter().map(|(s, p, w)| format!("{s}:{p}:{w}")).collect();
    if runs.is_empty() {
        String::new()
    } else {
        format!(" model={}", runs.join(","))
    }
}

struct PeakWindow(VecDeque<(std::time::Instant, u64)>);

impl PeakWindow {
    fn new(start: std::time::Instant) -> Self {
        PeakWindow(VecDeque::from([(start, 0)]))
    }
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

const PEAK_WINDOW: Duration = Duration::from_secs(1);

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
    Retired,
    Busy,
    TimedOut,
    Disconnected,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ProbeOutcome {
    Ok(String),
    TimedOut,
    Failed,
}

// Constraint: a probe's helpers can keep its stdout open after it exits, so this never waits
// for EOF.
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
        let mut c = crate::config::server_command("systemd-run");
        c.args(["--user", "--scope", "-q", "--collect", "--unit"])
            .arg(format!("nicely-serve-{}", std::process::id()))
            .arg("--")
            .arg(exe)
            .env("DBUS_SESSION_BUS_ADDRESS", user_bus());
        c
    } else {
        crate::config::server_command(exe)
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
                    // Constraint: the binary started may be another nicely version. It exits 75 when
                    // another server holds the lock and 0 when it daemonizes; either way a server
                    // comes up on the socket.
                    if code == Some(75) || code == Some(0) {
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

pub(crate) fn wait_for_server(sock: &Path) -> io::Result<UnixStream> {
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

fn ensure_with(sock: &Path, start: impl FnOnce() -> io::Result<UnixStream>) -> io::Result<bool> {
    if UnixStream::connect(sock).is_ok() {
        return Ok(false);
    }
    start().map(|_| true)
}

pub(crate) fn start_server(sock: &Path, try_default: bool) -> io::Result<UnixStream> {
    use std::os::unix::fs::MetadataExt;

    let _ = std::fs::create_dir_all(runtime_dir());
    let lock = File::create(sock.with_extension("start"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(io::Error::last_os_error());
    }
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

fn substitute(cmd: &[String], cpus: &str, mem: &str) -> Vec<String> {
    cmd.iter()
        .map(|a| {
            a.replace("{cpus}", cpus)
                .replace("{workers}", cpus)
                .replace("{mem}", mem)
        })
        .collect()
}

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

fn reaped_peak_mb() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) };
    let maxrss = ru.ru_maxrss.max(0) as u64;
    // Constraint: ru_maxrss is in bytes on macOS and in KB on Linux.
    if cfg!(target_os = "macos") {
        maxrss >> 20
    } else {
        maxrss >> 10
    }
}

fn cpu_stat_ms(stat: &str) -> Option<u64> {
    crate::runtime::sampler::parse_cpu_stat_usec(stat).map(|us| us / 1000)
}

fn cpu_stat_throttled_usec(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|l| l.strip_prefix("throttled_usec ")?.parse::<u64>().ok())
}

fn reaped_cpu_ms() -> u64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut ru) };
    let ms = |t: libc::timeval| t.tv_sec as u64 * 1000 + t.tv_usec as u64 / 1000;
    ms(ru.ru_utime) + ms(ru.ru_stime)
}

fn task_scope_dir(cgroup_root: &Path, uid: u32, pid: i32, sliced: bool) -> PathBuf {
    let slice = crate::runtime::sampler::task_slice_dir(cgroup_root, uid, pid);
    let parent = if sliced {
        slice
    } else {
        slice.with_file_name("app.slice")
    };
    parent.join(format!("nicely-{pid}.scope"))
}

fn cgroup(sliced: bool, pid: i32) -> String {
    let uid = unsafe { libc::getuid() };
    let dir = if sliced {
        crate::runtime::sampler::task_slice_dir(Path::new("/sys/fs/cgroup"), uid, pid)
    } else {
        task_scope_dir(Path::new("/sys/fs/cgroup"), uid, pid, false)
    };
    dir.display().to_string()
}

fn scope_cgroup(pid: i32) -> String {
    let uid = unsafe { libc::getuid() };
    task_scope_dir(Path::new("/sys/fs/cgroup"), uid, pid, true)
        .display()
        .to_string()
}

fn cgroup_mem_peak_mb(cg: &str) -> u64 {
    let read_mb = |file: &str| {
        std::fs::read_to_string(format!("{cg}/{file}"))
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|b| b >> 20)
    };
    // Constraint: memory.peak needs Linux 5.19+.
    read_mb("memory.peak")
        .or_else(|| read_mb("memory.current"))
        .unwrap_or(0)
}

fn cgroup_usage(cg: &str) -> (u64, u64, Option<u64>) {
    let stat = std::fs::read_to_string(format!("{cg}/cpu.stat")).ok();
    let ms = stat.as_deref().and_then(cpu_stat_ms);
    let throttled = stat.as_deref().and_then(cpu_stat_throttled_usec);
    let mb = cgroup_mem_peak_mb(cg);
    (ms.unwrap_or(0), mb, throttled)
}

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

fn history_client_only(sliced: bool, container_mem_declared: bool, cmem_host_mb: usize) -> bool {
    container_mem_declared && (!sliced || cmem_host_mb > 0)
}

fn observed_container_peak_mb(
    sliced: bool,
    container_mem_declared: bool,
    slice_peak_mb: u64,
    scope_peak_mb: u64,
) -> Option<u64> {
    (sliced && container_mem_declared && scope_peak_mb > 0)
        .then(|| slice_peak_mb.saturating_sub(scope_peak_mb))
}

// Constraint: systemd-run can't make a slice, and `systemctl set-property` on one leaves its
// drop-ins in /run.
fn start_slice(name: &str, cpus: usize, cap: usize, cpu_limit: bool) -> bool {
    let mut props: Vec<String> = vec![];
    let mut prop = |k: &str, v: usize| props.extend([k.into(), "t".into(), v.to_string()]);
    if cpu_limit {
        prop("CPUQuotaPerSecUSec", cpus * 1_000_000);
    }
    // Constraint: no MemoryHigh: past it the kernel throttles the task in D state
    // indefinitely when there is nothing to reclaim.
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
    // Constraint: until the start job ends, the slice may have no cgroup.
    let wait_for_start_job = || {
        systemctl()
            .args(["start", name])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };
    // Constraint: systemd refuses StartTransientUnit for a name already loaded, so a failed start
    // may mean a dead wrapper's slice, which the server reaps: never stop it here.
    on_path("busctl") && start() && wait_for_start_job()
}

pub(super) fn stop_slice(name: &str) -> bool {
    systemctl()
        .args(["stop", name])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GrantReply {
    grant: Grant,
    cmem_host_mb: usize,
    cmem_vm_mb: usize,
    alone: Option<crate::engine::types::OversizeKind>,
    asked_client_mb: Option<usize>,
    mem_ceiling_mb: Option<usize>,
    host_pid: Option<i32>,
}

impl GrantReply {
    fn log(&self, key: &str) {
        if std::env::var_os("NICELY_VERBOSE").is_none() {
            return;
        }
        let extra = if self.cmem_host_mb > 0 {
            format!(" (+ {} MB container)", self.cmem_host_mb)
        } else if self.cmem_vm_mb > 0 {
            format!(" (+ {} MB container VM)", self.cmem_vm_mb)
        } else {
            String::new()
        };
        eprintln!(
            "nicely: granted {} CPUs, {} MB{extra} for {key:?}",
            self.grant.cpus, self.grant.mem
        );
    }
}

// Constraint: other nicely server versions send key=value fields this one doesn't know.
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

fn cap_mb(mem: usize) -> usize {
    (mem * 3 / 2).max(mem + 256)
}

fn new_task_id() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    format!("{:016x}", RandomState::new().build_hasher().finish())
}

fn resolve_task_id(nested: bool, inherited: Option<&str>) -> String {
    if nested
        && let Some(id) = inherited
        && crate::engine::wire::is_valid_task_id(id)
    {
        return id.to_string();
    }
    new_task_id()
}

// Constraint: callers expand $NICELY_CONTAINER_ARGS unquoted, so each flag is one word. dockerd
// rejects a --cpus above its VM's CPU count, which the wrapper can't see.
fn container_args(slice: Option<&str>, cap: usize, task_id: &str) -> String {
    let limits = match slice {
        Some(s) => format!("--cgroup-parent={s} "),
        None if cap > 0 => format!("--memory={cap}m --memory-swap={cap}m "),
        None => String::new(),
    };
    format!("{limits}--label=nicely.task={task_id}")
}

// Constraint: systemd keeps a failed scope with Result=oom-kill until reset-failed.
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

fn server_scope() -> bool {
    cfg!(target_os = "linux") && !cgroup_off() && no_user_manager().is_none()
}

fn cgroup_off() -> bool {
    std::env::var("NICELY_CGROUP").as_deref() == Ok("0")
}

fn no_user_manager() -> Option<String> {
    if !on_path("systemd-run") {
        return Some("systemd-run is not on PATH".into());
    }
    let bus = user_bus();
    let path = bus.trim_start_matches("unix:path=");
    (!Path::new(path).exists()).then(|| format!("no systemd user bus at {path}"))
}

// Constraint: systemd-run and systemctl need the user bus at its standard place; a caller may
// hide it from its tools or point XDG_RUNTIME_DIR elsewhere.
fn user_bus() -> String {
    format!("unix:path=/run/user/{}/bus", unsafe { libc::getuid() })
}

fn systemctl() -> Command {
    let mut c = Command::new("systemctl");
    c.arg("--user").env("DBUS_SESSION_BUS_ADDRESS", user_bus());
    c
}

const REQUEUES: usize = 3;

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

pub(crate) const EXIT_UNAVAILABLE: i32 = 69;

pub(crate) fn unavailable(line: &str) -> i32 {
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
    open: usize,
}

#[derive(Clone)]
struct Up {
    stream: Arc<Mutex<Option<UnixStream>>>,
    parent: String,
}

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
            *guard = None;
        }
    }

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
    w.cpu_max = w.cpu_max.min(total.cpus);
    w.cpu_min = w.cpu_min.min(w.cpu_max);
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
    if let Some(repo) = raw_kv("repo").filter(|r| crate::engine::wire::is_valid_repo(r)) {
        obj["repo"] = repo.into();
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

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct Run {
        pub workers: usize,
        pub mb: u64,
        pub killed: bool,
        pub failed: bool,
        pub unmeasured: bool,
        pub client_only: bool,
        pub dur_ms: u64,
        pub cpu_ms: Option<u64>,
        pub peak_mc: Option<u64>,
        pub container_peak_mb: Option<u64>,
        pub docker_mb: Option<u64>,
        pub daemon_peak_mb: Option<u64>,
        pub daemon_anon_peak_mb: Option<u64>,
        pub daemon_shared: Option<usize>,
        pub rootful_twin: bool,
    }

    // Constraint: older nicely versions read these files: they ignore unknown trailing tokens and
    // skip a line whose first field is not a number.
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
            docker_mb: f
                .iter()
                .find_map(|tok| tok.strip_prefix("docker_mb=")?.parse().ok()),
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

    pub fn load_from(path: &std::path::Path) -> Vec<Run> {
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter_map(parse)
            .collect()
    }

    pub fn load(key: &str) -> Vec<Run> {
        load_from(&path(key))
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub struct Fit {
        pub fixed: f64,
        pub per_worker: f64,
        pub widest: usize,
        pub client_only: bool,
    }

    impl Fit {
        fn holds(&self, h: &[Run]) -> bool {
            evidence(h, self.client_only)
                .iter()
                .all(|r| r.mb as f64 <= self.fixed + self.per_worker * r.workers.max(1) as f64)
        }
    }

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

    pub fn kept_fit_from(path: &std::path::Path) -> Option<Fit> {
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .find_map(parse_fit)
    }

    pub fn kept_fit(key: &str) -> Option<Fit> {
        kept_fit_from(&path(key))
    }

    pub fn duration(h: &[Run]) -> u64 {
        finished(h).map(|r| r.dur_ms).max().unwrap_or(0)
    }

    pub const HEADROOM: f64 = 1.25;

    pub const MIN_MEM_EVIDENCE_MS: u64 = 400;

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

        consider(0.0, p_zero_fixed);

        for edge in hull.windows(2) {
            let (wa, ya) = edge[0];
            let (wb, yb) = edge[1];
            if yb <= ya {
                continue;
            }
            if (ya as u128) * (wb as u128) < (yb as u128) * (wa as u128) {
                continue;
            }
            let p = (yb - ya) as f64 / (wb - wa) as f64;
            let f = env
                .iter()
                .map(|&(w, y)| y as f64 - p * w as f64)
                .fold(0.0_f64, f64::max);
            consider(f, p);
        }

        Some(best)
    }

    fn evidence(h: &[Run], client_only: bool) -> Vec<&Run> {
        drop_pre_twin_runs(
            h.iter()
                .filter(|r| !r.unmeasured && r.mb > 0 && r.client_only == client_only)
                .collect(),
        )
    }

    fn fit_points(eligible: &[&Run]) -> Vec<(usize, u64)> {
        eligible
            .iter()
            .filter(|r| !r.killed && !r.failed && r.dur_ms >= MIN_MEM_EVIDENCE_MS)
            .map(|r| (r.workers.max(1), r.mb))
            .collect()
    }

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

    fn wider_fit(ring: Option<Fit>, kept: Option<Fit>, h: &[Run]) -> Option<Fit> {
        match (ring, kept.filter(|k| k.holds(h))) {
            (Some(r), Some(k)) if k.widest > r.widest => Some(k),
            (r, k) => r.or(k),
        }
    }

    fn drop_pre_twin_runs(runs: Vec<&Run>) -> Vec<&Run> {
        match runs.iter().position(|r| r.rootful_twin) {
            Some(first_twin) => runs[first_twin..].to_vec(),
            None => runs,
        }
    }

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
                        (want.mem_fixed, want.mem_per_worker)
                    } else if (l_lo >= d_lo && l_hi >= d_hi) || lo == hi {
                        (f_fit.ceil() as usize, p_fit.ceil() as usize)
                    } else {
                        let y_lo = d_lo.max(l_lo).ceil() as usize;
                        let y_hi = d_hi.max(l_hi).ceil() as usize;
                        let p = y_hi.saturating_sub(y_lo).div_ceil(hi - lo);
                        let f = y_lo.saturating_sub(p.saturating_mul(lo));
                        (f, p)
                    };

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

    pub fn estimate(
        h: &[Run],
        fixed: usize,
        per: usize,
        hi: usize,
        client_only: bool,
    ) -> Option<usize> {
        let (per_worker, declared) = if per > 0 { (true, per) } else { (false, fixed) };
        let h = evidence(h, client_only);
        let floor_only = h.iter().all(|r| r.failed);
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
                    let w = r.workers.max(1);
                    (r.mb as f64 / w as f64 - fixed as f64 / hi.max(w) as f64).max(0.0)
                } else {
                    r.mb as f64
                }
            })
            .max_by(f64::total_cmp)
            .map(|m| (m * HEADROOM).ceil() as usize)
            .filter(|&m| !floor_only || m > declared)
    }

    pub fn peak_mc(h: &[Run]) -> Option<u64> {
        clean(h).filter_map(|r| r.peak_mc).max()
    }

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

    pub fn model(h: &[Run]) -> Vec<(u64, u64, f64)> {
        finished(h)
            .filter(|r| r.dur_ms > 0)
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
                let p = c.min(t * w);
                ((t - p / w).max(0.0).round() as u64, p.round() as u64, w)
            })
            .collect()
    }

    pub fn cap(h: &[Run]) -> Option<f64> {
        let h: Vec<(usize, f64)> = clean(h)
            .filter_map(|r| Some((r.workers, r.peak_mc? as f64 / 1000.0)))
            .collect();
        let (busy, short): (Vec<_>, Vec<_>) =
            h.iter().partition(|(w, p)| p * HEADROOM >= *w as f64);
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

    fn finished(h: &[Run]) -> impl Iterator<Item = &Run> {
        h.iter().filter(|r| !r.killed && !r.failed)
    }

    fn clean(h: &[Run]) -> impl Iterator<Item = &Run> {
        let any = h.iter().any(|r| !r.killed && !r.failed);
        h.iter().filter(move |r| !r.failed && (!any || !r.killed))
    }

    fn format_line(r: &Run) -> String {
        format!(
            "{}{} {} {}{}{}{}{}{}{}{}{}{}{}{}\n",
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
            r.docker_mb
                .map_or_else(String::new, |m| format!(" docker_mb={m}")),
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
