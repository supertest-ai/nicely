//! What the server tells watchers (`WATCH`, `nicely status --json`, `nicely top`): a state snapshot each
//! second plus events as they happen, one JSON object per line: `{"snapshot":{..}}` or `{"event":{..}}`.
//! Everything a viewer shows is computed here, by the server, so viewers compute nothing.
//! The JSON names are a stable schema for agents (`nicely status --json`): units are in the names,
//! and `schema` changes only when a name or meaning does.
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Snapshot {
    pub schema: u32,
    /// Unix ms when taken.
    #[serde(rename = "t_ms")]
    pub t: u64,
    /// fifo | easy | group
    pub sched: String,
    /// CPUs: the nominal pool, the pool now (the governed share: smaller while the feedback loop
    /// sees outside load), and how many are granted.
    #[serde(rename = "cpus_nominal")]
    pub nominal: usize,
    #[serde(rename = "cpus_pool")]
    pub pool: usize,
    /// Busy cores outside governed work (smoothed). Under outside load the pool is the governed
    /// share: nominal - outside, never below half the machine.
    #[serde(rename = "cpus_outside", default)]
    pub outside: f64,
    /// The part of `cpus_outside` that competes for CPU (smoothed): on macOS, less the outside
    /// work at background or maintenance QoS. The feedback loop sizes the pool by it. Read it
    /// with `competing()`: absent from an older server, whose pool was sized by all outside load.
    #[serde(
        rename = "cpus_competing",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub competing: Option<f64>,
    #[serde(rename = "cpus_used")]
    pub used: usize,
    /// Memory in MB: budget, reserved by grants, what the OS reports available.
    #[serde(rename = "mem_budget_mb")]
    pub mem_budget: usize,
    #[serde(rename = "mem_reserved_mb")]
    pub mem_reserved: usize,
    #[serde(rename = "mem_avail_mb")]
    pub mem_avail: usize,
    /// Linux cgroup v2 ancestor whose `memory.max` caps available memory (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    /// Current `memory.max` (MB) of `mem_ceiling_cgroup` (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    /// Container VM memory budget (MB, 3/4 of VM RAM), reserved (MB), and VM RAM (MB) on macOS
    /// when Docker is reachable; omitted when off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    pub load1: f64,
    /// Highest host busy-cores rate observed by the sampler since the server started.
    /// Absent until the first machine sample arrives (or from an older server).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_busy_peak: Option<f64>,
    /// Linux PSI cpu some avg10 (%), when available.
    #[serde(rename = "psi_cpu_pct")]
    pub psi_cpu: Option<f64>,
    /// macOS: normal | warn | critical; Linux: PSI memory some avg10 as "psi N%" (higher of host
    /// `/proc/pressure/memory` and active `nicely` task scopes).
    #[serde(rename = "mem_pressure")]
    pub pressure: String,
    /// The memory-pressure backstop is on: new grants get no memory.
    pub mem_backstop: bool,
    /// A supervisor owns the server (`nicely serve --supervised`). Absent from an older server.
    #[serde(default)]
    pub supervised: bool,
    /// The task at the head of the queue and, if known, how long until its reservation.
    pub head: Option<Head>,
    /// Oldest first.
    pub runs: Vec<RunView>,
    pub running: Vec<TaskView>,
    /// In admission order.
    pub queue: Vec<TaskView>,
}

impl Snapshot {
    /// The outside load the pool is sized by (smoothed): `cpus_competing`, else `cpus_outside`.
    pub fn competing(&self) -> f64 {
        self.competing.unwrap_or(self.outside)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Head {
    pub id: u64,
    /// Seconds from `t` until enough comes back for it, if every running task has a duration.
    pub reservation_in_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct RunView {
    pub group: String,
    pub label: String,
    pub class: String,
    pub thread: Option<String>,
    pub done: usize,
    pub running: usize,
    pub queued: usize,
    /// Seconds from `t` until its last known task is expected to end, at the earliest (what it
    /// has asked for so far: moon asks for a task only once its dependencies are done).
    #[serde(rename = "finish_in_s")]
    pub eta_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct TaskView {
    pub id: u64,
    /// Its run's key in `runs`.
    pub group: String,
    pub run: String,
    pub task: String,
    pub class: String,
    /// What it asked for: "lo..hi" CPUs and MB (fixed + per worker).
    pub want_cpus: String,
    #[serde(rename = "want_mem_mb")]
    pub want_mem: usize,
    #[serde(rename = "want_mem_per_worker_mb")]
    pub mem_per_worker: usize,
    /// What it waits for (the rigid width in easy/group mode, the minimum in fifo), or its grant.
    pub need_cpus: usize,
    #[serde(rename = "need_mem_mb")]
    pub need_mem: usize,
    /// Its grant (running tasks).
    pub cpus: usize,
    #[serde(rename = "mem_mb")]
    pub mem: usize,
    /// Declared container memory (MB), omitted when 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_mem_mb: Option<usize>,
    /// Declared container memory per worker (MB), omitted when 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_mem_per_worker_mb: Option<usize>,
    /// Highest memory seen for its process tree, MB.
    pub peak_mb: u64,
    /// Running: most recent sampled memory (RSS / physical footprint) of its process tree, MB.
    /// None until sampled (or from an older server).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_mb: Option<u64>,
    /// Running: its process tree's user + system CPU time so far (ms), and that over its elapsed
    /// time: the cores it has used on average. None until measured.
    #[serde(default)]
    pub cpu_ms: Option<u64>,
    #[serde(default)]
    pub cores: Option<f64>,
    /// Running: cores used between the server's last two samples of this task's CPU time.
    /// None until sampled (or from an older server).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_now: Option<f64>,
    /// Running: highest sample-to-sample core rate seen so far in this run.
    /// Derived at the server's sampling interval, so it may read below the wrapper's 1 s
    /// `peak_mc` recorded in events. None until sampled (or from an older server).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_peak: Option<f64>,
    /// True for `--unmeasured` stand-in tasks whose real work runs outside the wrapper (for
    /// example in the Docker daemon), so wrapper CPU/memory figures are not the task's real use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmeasured: Option<bool>,
    /// Running `--unmeasured` task (Linux, when the Docker daemon cgroup is observed): current
    /// positive delta (MB) of the daemon cgroup above the baseline taken when this task started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_current_mb: Option<u64>,
    /// Running `--unmeasured` task (Linux, when the Docker daemon cgroup is observed): maximum
    /// positive delta (MB) of the daemon cgroup over this task's window so far.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    /// Running `--unmeasured` task: maximum concurrent `--unmeasured` tasks sharing the daemon
    /// window so far (present whenever `daemon_peak_mb` is).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_shared: Option<usize>,
    /// Running: seconds since it started. Waiting: seconds it has waited.
    pub elapsed_s: f64,
    /// Expected run time from its history, at the width it runs at (or would start at).
    #[serde(rename = "expected_s")]
    pub est_s: Option<f64>,
    /// Waiting: cpu | cpu_feedback | mem | container_mem | reservation | backstop | priority, and why in words.
    pub blocked: Option<String>,
    pub why: Option<String>,
    /// Waiting: seconds until it can start at the earliest. The head's is its reservation; for the
    /// others (`start_at_least`) it's that reservation as a lower bound. None: no estimate.
    pub start_in_s: Option<f64>,
    pub start_at_least: bool,
    /// Wrapper pid, the task's process group, how its memory is enforced (cgroup | watchdog),
    /// its history's memory estimate, and the T3 thread it came from.
    pub pid: Option<i32>,
    pub pgid: Option<i32>,
    pub enforce: Option<String>,
    #[serde(rename = "history_mb")]
    pub hist_mb: Option<usize>,
    /// Its history's average cores (the most it used on a recent run, plus a quarter).
    #[serde(rename = "history_cores", default)]
    pub hist_cores: Option<f64>,
    pub thread: Option<String>,
    /// Unique per-task identifier matching `NICELY_TASK_ID` and `--label=nicely.task=<id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
}

/// One line of a WATCH stream.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Line {
    Snapshot(Box<Snapshot>),
    Event(serde_json::Value),
}

/// Compact read-only JSON payload served by `GET /v1/status` when `nicely serve --status-http` is
/// enabled. Built directly from in-memory daemon state with no disk scan or subprocess work.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct HttpStatus {
    pub schema_version: u32,
    pub version: String,
    pub host: String,
    pub pid: u32,
    pub sched: String,
    pub ts_ms: u64,
    pub cpus_nominal: usize,
    pub cpus_pool: usize,
    pub cpus_used: usize,
    pub cpus_outside: f64,
    pub cpus_competing: f64,
    pub cores_busy: f64,
    pub mem_budget_mb: usize,
    pub mem_reserved_mb: usize,
    pub mem_avail_mb: usize,
    /// Linux cgroup v2 ancestor whose `memory.max` caps available memory (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    /// Current `memory.max` (MB) of `mem_ceiling_cgroup` (absent when uncapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    /// Container VM memory budget (MB, 3/4 of VM RAM), reserved (MB), and VM RAM (MB) on macOS
    /// when Docker is reachable; omitted when off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    pub mem_pressure: String,
    pub mem_backstop: bool,
    pub running: usize,
    pub queued: usize,
    pub queue_oldest_age_s: f64,
    pub load1: f64,
    pub psi_cpu_pct: Option<f64>,
    pub active_threads: Vec<String>,
    /// A supervisor owns the server (`nicely serve --supervised`).
    #[serde(default)]
    pub supervised: bool,
}

/// Allowlisted read-only JSON projection served by `GET /v1/top` when `nicely serve --status-http`
/// and `--status-page` are both enabled.
///
/// Built strictly by allowlist from in-memory daemon state: omits PIDs/PGIDs, thread IDs,
/// `task_id`, cgroup paths, command lines/argv, environment variables, working directory paths,
/// and usernames.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct PublicTop {
    pub schema: u32,
    pub version: String,
    pub host: String,
    /// Unix ms when taken.
    #[serde(rename = "t_ms")]
    pub t: u64,
    /// fifo | easy | group
    pub sched: String,
    #[serde(rename = "cpus_nominal")]
    pub nominal: usize,
    #[serde(rename = "cpus_pool")]
    pub pool: usize,
    #[serde(rename = "cpus_outside", default)]
    pub outside: f64,
    #[serde(
        rename = "cpus_competing",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub competing: Option<f64>,
    #[serde(rename = "cpus_used")]
    pub used: usize,
    #[serde(rename = "mem_budget_mb")]
    pub mem_budget: usize,
    #[serde(rename = "mem_reserved_mb")]
    pub mem_reserved: usize,
    #[serde(rename = "mem_avail_mb")]
    pub mem_avail: usize,
    /// Numeric ceiling (MB) when capped; cgroup path is intentionally omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    pub load1: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_busy_peak: Option<f64>,
    #[serde(
        rename = "psi_cpu_pct",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub psi_cpu: Option<f64>,
    #[serde(rename = "mem_pressure")]
    pub pressure: String,
    pub mem_backstop: bool,
    pub head: Option<PublicHead>,
    pub runs: Vec<PublicRun>,
    pub running: Vec<PublicRunningTask>,
    pub queue: Vec<PublicQueuedTask>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct PublicHead {
    /// 0-based index into `queue` for the head task.
    pub index: usize,
    pub reservation_in_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct PublicRun {
    /// Opaque sequential run group number (`"1"`, `"2"`, …); never a PID or raw `NICELY_GROUP`.
    pub group: String,
    /// Run label (`NICELY_LABEL`, else git branch name, else directory basename).
    pub label: String,
    pub class: String,
    pub done: usize,
    pub running: usize,
    pub queued: usize,
    #[serde(rename = "finish_in_s")]
    pub eta_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct PublicRunningTask {
    /// Opaque sequential run group matching `runs[].group`.
    pub group: String,
    /// Run label (`NICELY_LABEL`, else git branch name, else directory basename).
    pub run: String,
    /// Task label (`MOON_TARGET`, else `--key`, else executable basename only; never argv).
    pub task: String,
    pub class: String,
    pub cpus: usize,
    #[serde(rename = "mem_mb")]
    pub mem: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_mb: Option<u64>,
    pub peak_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_now: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_peak: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmeasured: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_current_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_shared: Option<usize>,
    pub elapsed_s: f64,
    #[serde(rename = "expected_s")]
    pub est_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct PublicQueuedTask {
    /// Opaque sequential run group matching `runs[].group`.
    pub group: String,
    /// Run label (`NICELY_LABEL`, else git branch name, else directory basename).
    pub run: String,
    /// Task label (`MOON_TARGET`, else `--key`, else executable basename only; never argv).
    pub task: String,
    pub class: String,
    pub want_cpus: String,
    #[serde(rename = "want_mem_mb")]
    pub want_mem: usize,
    pub need_cpus: usize,
    #[serde(rename = "need_mem_mb")]
    pub need_mem: usize,
    pub elapsed_s: f64,
    #[serde(rename = "expected_s")]
    pub est_s: Option<f64>,
    pub blocked: Option<String>,
    pub why: Option<String>,
    pub start_in_s: Option<f64>,
    pub start_at_least: bool,
}

impl PublicTop {
    /// Projects a full daemon `Snapshot` into the allowlisted public `/v1/top` payload.
    pub fn from_snapshot(s: &Snapshot, host: &str, version: &str) -> Self {
        let mut group_map: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        let mut next_group = 1usize;
        let mut anon_group = |raw: &str| -> String {
            if let Some(existing) = group_map.get(raw) {
                return existing.clone();
            }
            let assigned = next_group.to_string();
            next_group += 1;
            group_map.insert(raw.to_string(), assigned.clone());
            assigned
        };

        let runs: Vec<PublicRun> = s
            .runs
            .iter()
            .map(|r| PublicRun {
                group: anon_group(&r.group),
                label: r.label.clone(),
                class: r.class.clone(),
                done: r.done,
                running: r.running,
                queued: r.queued,
                eta_s: r.eta_s,
            })
            .collect();

        let running: Vec<PublicRunningTask> = s
            .running
            .iter()
            .map(|t| PublicRunningTask {
                group: anon_group(&t.group),
                run: t.run.clone(),
                task: t.task.clone(),
                class: t.class.clone(),
                cpus: t.cpus,
                mem: t.mem,
                current_mb: t.current_mb,
                peak_mb: t.peak_mb,
                cores: t.cores,
                cores_now: t.cores_now,
                cores_peak: t.cores_peak,
                unmeasured: t.unmeasured,
                daemon_current_mb: t.daemon_current_mb,
                daemon_peak_mb: t.daemon_peak_mb,
                daemon_shared: t.daemon_shared,
                elapsed_s: t.elapsed_s,
                est_s: t.est_s,
            })
            .collect();

        let head = s.head.as_ref().and_then(|h| {
            s.queue
                .iter()
                .position(|t| t.id == h.id)
                .map(|index| PublicHead {
                    index,
                    reservation_in_s: h.reservation_in_s,
                })
        });

        let queue: Vec<PublicQueuedTask> = s
            .queue
            .iter()
            .map(|t| PublicQueuedTask {
                group: anon_group(&t.group),
                run: t.run.clone(),
                task: t.task.clone(),
                class: t.class.clone(),
                want_cpus: t.want_cpus.clone(),
                want_mem: t.want_mem,
                need_cpus: t.need_cpus,
                need_mem: t.need_mem,
                elapsed_s: t.elapsed_s,
                est_s: t.est_s,
                blocked: t.blocked.clone(),
                why: t.why.clone(),
                start_in_s: t.start_in_s,
                start_at_least: t.start_at_least,
            })
            .collect();

        let finite = |v: f64| if v.is_finite() { v } else { 0.0 };
        Self {
            schema: s.schema,
            version: version.to_string(),
            host: host.to_string(),
            t: s.t,
            sched: s.sched.clone(),
            nominal: s.nominal,
            pool: s.pool,
            outside: finite(s.outside),
            competing: s.competing.filter(|v| v.is_finite()),
            used: s.used,
            mem_budget: s.mem_budget,
            mem_reserved: s.mem_reserved,
            mem_avail: s.mem_avail,
            mem_ceiling_mb: s.mem_ceiling_mb,
            container_budget_mb: s.container_budget_mb,
            container_reserved_mb: s.container_reserved_mb,
            load1: finite(s.load1),
            cores_busy_peak: s.cores_busy_peak.filter(|v| v.is_finite()),
            psi_cpu: s.psi_cpu.filter(|v| v.is_finite()),
            pressure: s.pressure.clone(),
            mem_backstop: s.mem_backstop,
            head,
            runs,
            running,
            queue,
        }
    }
}

/// 42s, 3m05s, 1h02m.
pub fn dur(secs: f64) -> String {
    let s = secs.max(0.0).round() as u64;
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m{:02}s", s / 60, s % 60),
        _ => format!("{}h{:02}m", s / 3600, s / 60 % 60),
    }
}

/// " / 300M", " / 2.7G", or nothing for no memory.
pub fn mem(mb: usize) -> String {
    match mb {
        0 => String::new(),
        1..1000 => format!(" / {mb}M"),
        _ => format!(" / {:.1}G", mb as f64 / 1000.0),
    }
}

/// When a waiting task can start: "~42s" (its reservation), "≥42s" (no sooner than the head's),
/// "unknown" (a running task has no history, or has overrun it). A reservation that has come and
/// gone since it was made means running tasks are past their usual time: "now (running work
/// overran)", or "after the head".
pub fn start(t: &TaskView) -> String {
    start_text(t.start_in_s, t.start_at_least)
}

pub fn start_text(start_in_s: Option<f64>, at_least: bool) -> String {
    match start_in_s {
        Some(s) if s < 0.5 && at_least => "after the head".into(),
        Some(s) if s < 0.5 => "now (running work overran)".into(),
        Some(s) if at_least => format!("≥{}", dur(s)),
        Some(s) => format!("~{}", dur(s)),
        None => "unknown".into(),
    }
}

/// " · competing load 11 cores, governed share 13" while the feedback loop has shrunk the pool.
pub fn share(s: &Snapshot) -> String {
    if s.pool < s.nominal {
        format!(
            " · competing load {:.0} cores, governed share {}",
            s.competing(),
            s.pool
        )
    } else {
        String::new()
    }
}

/// `nicely status --brief`: a header, then one line per run and per task under it, compact enough to
/// paste into an agent's context.
pub fn brief(s: &Snapshot) -> String {
    let pool = share(s);
    let container = s
        .container_budget_mb
        .map(|b| {
            format!(
                " · container {:.1}/{:.1} GB",
                s.container_reserved_mb.unwrap_or(0) as f64 / 1000.0,
                b as f64 / 1000.0
            )
        })
        .unwrap_or_default();
    let mut out = format!(
        "nicely: {} · CPU {}/{}{pool} · mem {:.1}/{:.1} GB{container} · load {:.1} · pressure {}{}\n",
        s.sched,
        s.used,
        s.nominal,
        s.mem_reserved as f64 / 1000.0,
        s.mem_budget as f64 / 1000.0,
        s.load1,
        s.pressure,
        if s.mem_backstop {
            " (memory backstop on)"
        } else {
            ""
        }
    );
    let task_lines = |group: &str, out: &mut String| {
        let mine = |t: &&TaskView| t.group == group;
        for t in s.running.iter().filter(mine) {
            out.push_str(&format!(
                "  running {} {} cpu{}{} {}/{}\n",
                t.task,
                t.cpus,
                t.cores.map_or(String::new(), |c| format!(" using {c:.1}")),
                mem(t.mem),
                dur(t.elapsed_s),
                t.est_s.map_or("?".into(), dur)
            ));
        }
        for (i, t) in s.queue.iter().enumerate().filter(|(_, t)| mine(t)) {
            out.push_str(&format!(
                "  queued #{} {} {} cpu{} waited {}, blocked by {}: {}; starts {}\n",
                i + 1,
                t.task,
                t.need_cpus,
                mem(t.need_mem),
                dur(t.elapsed_s),
                t.blocked.as_deref().unwrap_or("?"),
                t.why.as_deref().unwrap_or(""),
                start(t)
            ));
        }
    };
    for r in &s.runs {
        out.push_str(&format!(
            "run {} ({}): {} done, {} running, {} queued, finishes {}\n",
            r.label,
            r.class,
            r.done,
            r.running,
            r.queued,
            r.eta_s.map_or("unknown".into(), |e| format!("≥{}", dur(e)))
        ));
        task_lines(&r.group, &mut out);
    }
    out
}
