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
    /// work at background or maintenance QoS, gated by host saturation or CPU PSI (see
    /// docs/how-it-works.md). The feedback loop sizes the pool by it. Read it with `competing()`: absent from an older server, whose pool was sized by all
    /// outside load.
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
    /// As [`crate::engine::effect::SampleRecord::mem_ours_nonreclaimable_mb`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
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
    /// Current non-reclaimable anonymous memory (MB, from `memory.stat` `anon`) summed across the
    /// configured or default Linux daemon cgroups (`None` on macOS or when absent). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
    /// Current OS swap space used in bytes (`None` when unavailable). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_used_bytes: Option<u64>,
    /// OS swap-in rate over the last sample interval in bytes/s (`None` on startup, reset,
    /// non-positive elapsed time, or unavailable counters). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_in_bytes_per_sec: Option<f64>,
    /// OS swap-out rate over the last sample interval in bytes/s (`None` on startup, reset,
    /// non-positive elapsed time, or unavailable counters). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_out_bytes_per_sec: Option<f64>,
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
    /// When `nicely retire --when-idle` asked this server to leave at its first idle moment
    /// (Unix ms). Absent when no retire is pending, and from an older server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_requested_ms: Option<u64>,
    /// Where `nicely serve` got its arguments (`config`, `env_fallback`, `built_in`, `explicit_argv`).
    /// Absent from an older server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<String>,
    /// The task at the head of the queue and, if known, how long until its reservation.
    pub head: Option<Head>,
    /// Oldest first.
    pub runs: Vec<RunView>,
    pub running: Vec<TaskView>,
    /// In admission order.
    pub queue: Vec<TaskView>,
    /// `nicely run` leases holding tokens, oldest first. Absent from an older server.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leases: Vec<LeaseView>,
}

/// A top-level `nicely run` lease and what the lease holds now. The lease's tokens grow and shrink
/// as the server grants and reclaims tokens. The `sample` event record carries this view too.
/// Successive samples record how the lease scaled.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct LeaseView {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    /// The lease's label. The label is `MOON_TARGET` when set, else the command's name.
    pub task: String,
    pub class: String,
    /// Jobserver tokens the lease holds. The lease's implicit slot counts as one token. `want` is
    /// the most tokens the lease asked for (`-n`).
    pub tokens: usize,
    pub want: usize,
    /// Memory (MB) the lease books at `tokens`. `mem_per_worker_mb` is the memory each token books
    /// (`--mem-per-worker`).
    pub mem_mb: usize,
    pub mem_per_worker_mb: usize,
    /// Seconds since the lease asked.
    pub elapsed_s: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<i32>,
}

impl Snapshot {
    /// The leases as running rows, for `top`. A lease row's CPUs are the tokens the lease holds now.
    /// A lease row's id is the lease id with the top bit set. Lease ids and task ids are numbered
    /// separately, so lease 3 and task 3 would otherwise share a row id.
    pub fn with_lease_rows(mut self) -> Self {
        let rows = self.leases.drain(..).map(|l| TaskView {
            id: l.id | 1 << 63,
            uid: l.uid,
            task: format!(
                "{} [run]",
                if l.task.is_empty() {
                    "nicely run"
                } else {
                    &l.task
                }
            ),
            class: l.class,
            want_cpus: format!("1..{}", l.want),
            want_mem: l.mem_mb,
            mem_per_worker: l.mem_per_worker_mb,
            need_cpus: l.tokens,
            need_mem: l.mem_mb,
            cpus: l.tokens,
            mem: l.mem_mb,
            elapsed_s: l.elapsed_s,
            pid: l.pid,
            ..Default::default()
        });
        self.running.extend(rows.collect::<Vec<_>>());
        self
    }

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
    /// The run's user: runs are scoped by it, so `(group, uid)` is the run's key. Absent from an
    /// older server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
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
    /// The uid of the user who asked, from the kernel. Absent from an older server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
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
    /// Running (Linux cgroup slice): most recent 1 s sampled non-reclaimable memory (MB) of the
    /// task's slice; see `parse_cgroup_nonreclaimable_bytes` for what counts. Absent on macOS,
    /// unsliced runs, or when `memory.stat` is unavailable. Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_current_mb: Option<u64>,
    /// Running (Linux cgroup slice): highest 1 s sampled non-reclaimable memory (MB) observed over
    /// this task's run so far. Absent on macOS, unsliced runs, or when `memory.stat` is unavailable.
    /// Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_peak_mb: Option<u64>,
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
    /// True for a top-level Linux task running without a systemd scope (no `systemd-run`, no user
    /// bus, or `NICELY_CGROUP=0`): no cgroup holds it to its grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unscoped: Option<bool>,
    /// Running `--unmeasured` task (Linux, when the Docker daemon cgroup is observed): current
    /// positive delta (MB) of the daemon cgroup above the baseline taken when this task started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_current_mb: Option<u64>,
    /// Running `--unmeasured` task (Linux, when the Docker daemon cgroup is observed): maximum
    /// positive delta (MB) of the daemon cgroup over this task's window so far.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    /// Running `--unmeasured` task (Linux, when daemon cgroups are observed): current positive
    /// delta (MB) of daemon `memory.stat` `anon` above the baseline taken when this task started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_current_mb: Option<u64>,
    /// Running `--unmeasured` task (Linux, when daemon cgroups are observed): maximum positive
    /// delta (MB) of daemon `memory.stat` `anon` over this task's window so far.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_peak_mb: Option<u64>,
    /// Running `--unmeasured` task: maximum concurrent `--unmeasured` tasks sharing the daemon
    /// window so far (present whenever `daemon_peak_mb` or `daemon_anon_peak_mb` is).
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
    /// Wrapper pid and the task's process group, both as the host sees them (from the kernel, not
    /// the wrapper's own pid namespace), how its memory is enforced (cgroup | watchdog),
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
    /// As [`crate::engine::effect::SampleRecord::mem_ours_nonreclaimable_mb`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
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
    /// Current non-reclaimable anonymous memory (MB, from `memory.stat` `anon`) summed across the
    /// configured or default Linux daemon cgroups (`None` on macOS or when absent). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
    /// Current OS swap space used in bytes (`None` when unavailable). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_used_bytes: Option<u64>,
    /// OS swap-in rate over the last sample interval in bytes/s (`None` on startup, reset,
    /// non-positive elapsed time, or unavailable counters). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_in_bytes_per_sec: Option<f64>,
    /// OS swap-out rate over the last sample interval in bytes/s (`None` on startup, reset,
    /// non-positive elapsed time, or unavailable counters). Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_out_bytes_per_sec: Option<f64>,
    pub mem_pressure: String,
    pub mem_backstop: bool,
    pub running: usize,
    pub queued: usize,
    pub queue_oldest_age_s: f64,
    pub load1: f64,
    pub psi_cpu_pct: Option<f64>,
    pub active_threads: Vec<String>,
    /// Running tasks marked `unscoped` (omitted when none).
    #[serde(default, skip_serializing_if = "crate::pool::is_zero_usize")]
    pub running_unscoped: usize,
    /// A supervisor owns the server (`nicely serve --supervised`).
    #[serde(default)]
    pub supervised: bool,
    /// When `nicely retire --when-idle` asked this server to leave at its first idle moment
    /// (Unix ms). Absent when no retire is pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_requested_ms: Option<u64>,
    /// Where `nicely serve` got its arguments (`config`, `env_fallback`, `built_in`, `explicit_argv`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<String>,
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
    let task_lines = |r: &RunView, out: &mut String| {
        let mine = |t: &&TaskView| t.group == r.group && t.uid == r.uid;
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
        task_lines(r, &mut out);
    }
    out
}
