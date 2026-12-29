use serde::{Deserialize, Serialize};

// Constraint: agents read these JSON names (`nicely status --json`) as a stable schema: bump
// `schema` when a name or meaning changes.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Snapshot {
    pub schema: u32,
    #[serde(rename = "t_ms")]
    pub t: u64,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_used_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_in_bytes_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_out_bytes_per_sec: Option<f64>,
    pub load1: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_busy_peak: Option<f64>,
    #[serde(rename = "psi_cpu_pct")]
    pub psi_cpu: Option<f64>,
    #[serde(rename = "mem_pressure")]
    pub pressure: String,
    pub mem_backstop: bool,
    #[serde(default)]
    pub supervised: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_requested_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<String>,
    pub head: Option<Head>,
    pub runs: Vec<RunView>,
    pub running: Vec<TaskView>,
    pub queue: Vec<TaskView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leases: Vec<LeaseView>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct LeaseView {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    pub task: String,
    pub class: String,
    pub tokens: usize,
    pub want: usize,
    pub mem_mb: usize,
    pub mem_per_worker_mb: usize,
    pub elapsed_s: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<i32>,
}

const LEASE_ROW_ID_BIT: u64 = 1 << 63;

impl Snapshot {
    pub fn with_lease_rows(mut self) -> Self {
        let rows = self.leases.drain(..).map(|l| TaskView {
            id: l.id | LEASE_ROW_ID_BIT,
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

    pub fn competing_or_outside(&self) -> f64 {
        self.competing.unwrap_or(self.outside)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Head {
    pub id: u64,
    pub reservation_in_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct RunView {
    pub group: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    pub label: String,
    pub class: String,
    pub thread: Option<String>,
    pub done: usize,
    pub running: usize,
    pub queued: usize,
    #[serde(rename = "finish_in_s")]
    pub eta_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct TaskView {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    pub group: String,
    pub run: String,
    pub task: String,
    pub class: String,
    pub want_cpus: String,
    #[serde(rename = "want_mem_mb")]
    pub want_mem: usize,
    #[serde(rename = "want_mem_per_worker_mb")]
    pub mem_per_worker: usize,
    pub need_cpus: usize,
    #[serde(rename = "need_mem_mb")]
    pub need_mem: usize,
    pub cpus: usize,
    #[serde(rename = "mem_mb")]
    pub mem: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_mem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_mem_per_worker_mb: Option<usize>,
    pub peak_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_current_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_nonreclaimable_peak_mb: Option<u64>,
    #[serde(default)]
    pub cpu_ms: Option<u64>,
    #[serde(default)]
    pub cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_now: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores_peak: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmeasured: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unscoped: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_current_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_current_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_peak_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_shared: Option<usize>,
    pub elapsed_s: f64,
    #[serde(rename = "expected_s")]
    pub est_s: Option<f64>,
    pub blocked: Option<String>,
    pub why: Option<String>,
    pub start_in_s: Option<f64>,
    pub start_at_least: bool,
    pub pid: Option<i32>,
    pub pgid: Option<i32>,
    pub enforce: Option<String>,
    #[serde(rename = "history_mb")]
    pub hist_mb: Option<usize>,
    #[serde(rename = "history_cores", default)]
    pub hist_cores: Option<f64>,
    pub thread: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_name: Option<String>,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Line {
    Snapshot(Box<Snapshot>),
    Event(serde_json::Value),
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_cgroup: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_budget_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_reserved_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_anon_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_used_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_in_bytes_per_sec: Option<f64>,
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
    #[serde(default, skip_serializing_if = "crate::pool::is_zero_usize")]
    pub running_unscoped: usize,
    #[serde(default)]
    pub supervised: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_requested_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_source: Option<String>,
}

pub fn dur(secs: f64) -> String {
    let s = secs.max(0.0).round() as u64;
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m{:02}s", s / 60, s % 60),
        _ => format!("{}h{:02}m", s / 3600, s / 60 % 60),
    }
}

pub fn mem(mb: usize) -> String {
    match mb {
        0 => String::new(),
        1..1000 => format!(" / {mb}M"),
        _ => format!(" / {:.1}G", mb as f64 / 1000.0),
    }
}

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

pub fn competing_load_note(s: &Snapshot) -> String {
    if s.pool < s.nominal {
        format!(
            " · competing load {:.0} cores, governed share {}",
            s.competing_or_outside(),
            s.pool
        )
    } else {
        String::new()
    }
}

pub fn brief(s: &Snapshot) -> String {
    let load_note = competing_load_note(s);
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
        "nicely: {} · CPU {}/{}{load_note} · mem {:.1}/{:.1} GB{container} · load {:.1} · pressure {}{}\n",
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
