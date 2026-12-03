//! What leased tells watchers (`WATCH`, `lease status --json`, `lease top`): a state snapshot each
//! second plus events as they happen, one JSON object per line: `{"snapshot":{..}}` or `{"event":{..}}`.
//! Everything a viewer shows is computed here, by the server, so viewers compute nothing.
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Snapshot {
    /// Unix ms when taken.
    pub t: u64,
    /// fifo | easy | group
    pub sched: String,
    /// CPUs: the nominal pool, the pool now (smaller while the feedback loop sees other load),
    /// and how many are granted.
    pub nominal: usize,
    pub pool: usize,
    pub used: usize,
    /// Memory in MB: budget, reserved by grants, what the OS reports available.
    pub mem_budget: usize,
    pub mem_reserved: usize,
    pub mem_avail: usize,
    pub load1: f64,
    /// Linux PSI cpu some avg10 (%), when available.
    pub psi_cpu: Option<f64>,
    /// macOS: normal | warn | critical; Linux: PSI memory some avg10 as "psi N%".
    pub pressure: String,
    /// The memory-pressure backstop is on: new grants get no memory.
    pub mem_backstop: bool,
    /// The task at the head of the queue and, if known, how long until its reservation.
    pub head: Option<Head>,
    /// Oldest first.
    pub runs: Vec<RunView>,
    pub running: Vec<TaskView>,
    /// In admission order.
    pub queue: Vec<TaskView>,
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
    pub eta_s: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct TaskView {
    pub id: u64,
    pub run: String,
    pub task: String,
    pub class: String,
    /// What it asked for: "lo..hi" CPUs and MB (fixed + per worker).
    pub want_cpus: String,
    pub want_mem: usize,
    pub mem_per_worker: usize,
    /// Its grant (running tasks).
    pub cpus: usize,
    pub mem: usize,
    /// Highest memory seen for its process tree, MB.
    pub peak_mb: u64,
    /// Running: seconds since it started. Waiting: seconds it has waited.
    pub elapsed_s: f64,
    /// Expected run time from its history.
    pub est_s: Option<f64>,
    /// Waiting: cpu | mem | reservation | backstop | priority, and why in words.
    pub blocked: Option<String>,
    pub why: Option<String>,
    /// Wrapper pid, the task's process group, how its memory is enforced (cgroup | watchdog),
    /// its history's memory estimate, and the T3 thread it came from.
    pub pid: Option<i32>,
    pub pgid: Option<i32>,
    pub enforce: Option<String>,
    pub hist_mb: Option<usize>,
    pub thread: Option<String>,
}

/// One line of a WATCH stream.
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Line {
    Snapshot(Box<Snapshot>),
    Event(serde_json::Value),
}
