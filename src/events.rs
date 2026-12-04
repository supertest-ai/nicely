//! The operational event record: append-only JSON lines in `$XDG_STATE_HOME/nicely`, one file per
//! month (`events-YYYY-MM.jsonl`, UTC), written only by the server. Kinds: `task` (one per task, at
//! its end), `run_start`, `run_finish`, `sample` (the machine, every 10 s) and `server_start` (once
//! per start). See docs/analysis.md.
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// The month file for a time (epoch ms, UTC).
pub fn month_path(dir: &Path, t_ms: u64) -> PathBuf {
    // Days to a civil date (Hinnant's algorithm), to avoid a date crate for one file name.
    let z = (t_ms / 86_400_000) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + (m <= 2) as i64;
    dir.join(format!("events-{y:04}-{m:02}.jsonl"))
}

/// Appends `{"t": t_ms, "kind": kind, ...fields}` to the month's file. Errors are dropped: the
/// record must never stop scheduling.
pub fn append(dir: &Path, t_ms: u64, kind: &str, fields: serde_json::Value) {
    let mut m = serde_json::Map::new();
    m.insert("t".into(), t_ms.into());
    m.insert("kind".into(), kind.into());
    if let serde_json::Value::Object(o) = fields {
        for (key, value) in o {
            m.entry(key).or_insert(value);
        }
    }
    // One write per line, so a reader never sees half a record.
    let line = format!("{}\n", serde_json::Value::Object(m));
    let _ = std::fs::create_dir_all(dir).and_then(|_| {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(month_path(dir, t_ms))?
            .write_all(line.as_bytes())
    });
}

/// A task's time in the queue, split by what held it (cpu, mem, reservation, backstop, priority;
/// `unknown` before the first scheduling pass).
#[derive(Default, Debug, Clone)]
pub struct WaitSplit {
    pub by: BTreeMap<&'static str, u64>,
    since: Option<Instant>,
}

impl WaitSplit {
    /// Charges the time since the last charge to `reason`, the reason that held the task meanwhile.
    pub fn charge(&mut self, reason: Option<&'static str>, now: Instant) {
        let Some(since) = self.since else {
            self.since = Some(now);
            return;
        };
        let ms = now.saturating_duration_since(since).as_millis() as u64;
        *self.by.entry(reason.unwrap_or("unknown")).or_default() += ms;
        // Whole ms only: the remainder carries to the next charge, or passes every few ms lose time.
        self.since = Some(since + std::time::Duration::from_millis(ms));
    }

    pub fn total(&self) -> u64 {
        self.by.values().sum()
    }
}

/// What the server learns about a task for its record, beyond what scheduling needs.
#[derive(Default, Debug, Clone)]
pub struct TaskRecord {
    pub wait: WaitSplit,
    /// Epoch ms the task was granted.
    pub started_ms: u64,
    /// Started ahead of the head's reservation.
    pub backfill: bool,
    /// Backfilled into what this head's minimum leaves when it starts: expected to run on past
    /// that, so while that head waits, never counted as coming back before it starts.
    pub past_head: Option<u64>,
    /// From the wrapper: the command's exit code and its measured peak (MB).
    pub exit: Option<i32>,
    pub peak_mb: Option<u64>,
    pub oom: bool,
    /// From the wrapper: the task tree's user + system CPU time (ms).
    pub cpu_ms: Option<u64>,
    /// From the wrapper: the most milli-cores its tree kept busy at once.
    pub peak_mc: Option<u64>,
    /// How its grant was decided (None: never granted).
    pub decision: Option<Decision>,
}

/// What a grant was decided from, for the record: enough to replay the width choice
/// (`pool::decide` of `ctx`) and to judge it against what happened.
#[derive(Debug, Clone)]
pub struct Decision {
    pub ctx: crate::pool::Context,
    /// CPUs free in the pool (negative: owed after a shrink), and the pool.
    pub free: isize,
    pub pool: usize,
    /// The machine's CPUs (None: a nested task's).
    pub nominal: Option<usize>,
    /// FIFO's even share of the free CPUs among those waiting.
    pub share: Option<usize>,
    pub cap_reason: &'static str,
    pub pred_ms_at_width: Option<u64>,
    pub pred_ms_at_min: Option<u64>,
    pub knee: Option<usize>,
    /// Epoch ms the head it went ahead of was reserved to start (a backfill).
    pub head_reserved_ms: Option<u64>,
    pub backfill_kind: &'static str,
}

/// Adds a task record's decision fields, every one of them null without a decision.
pub fn add_decision(record: &mut serde_json::Value, d: Option<&Decision>) {
    let f = |get: fn(&Decision) -> serde_json::Value| d.map_or(serde_json::Value::Null, get);
    let serde_json::Value::Object(fields) = serde_json::json!({
        "free_at_grant": f(|d| d.free.into()), "pool_at_grant": f(|d| d.pool.into()),
        "share": f(|d| d.share.into()),
        "cap": f(|d| d.ctx.cap.into()), "cap_reason": f(|d| d.cap_reason.into()),
        "room_cpus": f(|d| d.ctx.room_cpus.into()), "room_mem_mb": f(|d| d.ctx.room_mem.into()),
        "mem_budget_mb": f(|d| d.ctx.budget.into()), "cpus_nominal": f(|d| d.nominal.into()),
        "mem_floor_cpus": f(|d| d.ctx.nominal.into()),
        "pred_ms_at_width": f(|d| d.pred_ms_at_width.into()),
        "pred_ms_at_min": f(|d| d.pred_ms_at_min.into()), "knee": f(|d| d.knee.into()),
        "head_reserved_ms": f(|d| d.head_reserved_ms.into()),
        "backfill_kind": f(|d| d.backfill_kind.into()),
    }) else {
        unreachable!()
    };
    if let Some(r) = record.as_object_mut() {
        r.extend(fields);
    }
}

/// Fills a task record's fields that an older nested wrapper doesn't send with null, keeping
/// what it did send: every task record has every field.
pub fn fill_task_fields(record: &mut serde_json::Value) {
    let mut nulls =
        serde_json::json!({"arrival_ms": null, "peak_mc": null, "model": null, "hist_cap": null});
    add_decision(&mut nulls, None);
    if let (Some(r), serde_json::Value::Object(nulls)) = (record.as_object_mut(), nulls) {
        for (k, v) in nulls {
            r.entry(k).or_insert(v);
        }
    }
}

/// A history model as the record carries it: `[serial_ms, work_cpu_ms, spread]` per run; null
/// without one.
pub fn model_field(m: &[(u64, u64, f64)]) -> serde_json::Value {
    if m.is_empty() {
        serde_json::Value::Null
    } else {
        m.iter()
            .map(|&(s, w, sp)| serde_json::json!([s, w, sp]))
            .collect()
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_wait_charged_in_many_short_passes_loses_no_time() {
        // The server charges waits on every pass, at least every 20 ms; truncating each pass to
        // whole ms lost up to 1 ms a pass.
        let t0 = Instant::now();
        let mut w = WaitSplit::default();
        w.charge(Some("cpu"), t0);
        for i in 1..=300 {
            w.charge(Some("cpu"), t0 + std::time::Duration::from_micros(999 * i));
        }
        assert_eq!(w.by["cpu"], 299, "{:?}", w.by);
    }
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_nested_record_from_an_older_wrapper_gets_every_field_null() {
        let mut r = serde_json::json!({"task": "t", "width": 2, "share": 1});
        fill_task_fields(&mut r);
        for k in [
            "arrival_ms",
            "peak_mc",
            "model",
            "hist_cap",
            "free_at_grant",
            "pool_at_grant",
            "cap",
            "cap_reason",
            "room_cpus",
            "room_mem_mb",
            "mem_budget_mb",
            "cpus_nominal",
            "mem_floor_cpus",
            "pred_ms_at_width",
            "pred_ms_at_min",
            "knee",
            "head_reserved_ms",
            "backfill_kind",
        ] {
            assert_eq!(r[k], serde_json::Value::Null, "{k}: {r}");
            assert!(r.get(k).is_some(), "{k}: {r}");
        }
        // What it did send is kept.
        assert_eq!(
            (r["task"].as_str(), r["width"].as_u64()),
            (Some("t"), Some(2))
        );
        assert_eq!(r["share"], 1);
    }

    #[test]
    fn one_file_per_utc_month() {
        let d = Path::new("/s");
        assert_eq!(month_path(d, 0), d.join("events-1970-01.jsonl"));
        // 2025-12-31T23:59:59.999Z, then the next millisecond.
        assert_eq!(
            month_path(d, 1_767_225_599_999),
            d.join("events-2025-12.jsonl")
        );
        assert_eq!(
            month_path(d, 1_767_225_600_000),
            d.join("events-2026-01.jsonl")
        );
        // 2024-02-29T12:00Z (a leap day), 2024-03-01T00:00Z.
        assert_eq!(
            month_path(d, 1_709_208_000_000),
            d.join("events-2024-02.jsonl")
        );
        assert_eq!(
            month_path(d, 1_709_251_200_000),
            d.join("events-2024-03.jsonl")
        );
    }

    #[test]
    fn records_are_appended_one_json_object_per_line() {
        let d = std::env::temp_dir().join(format!("nicely-ev-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        append(&d, 0, "sample", serde_json::json!({"cpus_pool": 4}));
        append(&d, 1, "task", serde_json::json!({"task": "a:b"}));
        let body = std::fs::read_to_string(d.join("events-1970-01.jsonl")).unwrap();
        let lines: Vec<serde_json::Value> = body
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            lines,
            [
                serde_json::json!({"t": 0, "kind": "sample", "cpus_pool": 4}),
                serde_json::json!({"t": 1, "kind": "task", "task": "a:b"}),
            ]
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn waiting_time_is_charged_to_the_reason_that_held_the_task() {
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_millis(s);
        let mut w = WaitSplit::default();
        w.charge(None, at(0)); // arrives: nothing to charge yet
        w.charge(None, at(20)); // before the first pass: unknown
        w.charge(Some("cpu"), at(2_020));
        w.charge(Some("reservation"), at(5_020));
        w.charge(Some("cpu"), at(6_020));
        assert_eq!(
            w.by,
            BTreeMap::from([("cpu", 3_000), ("reservation", 3_000), ("unknown", 20)])
        );
        assert_eq!(w.total(), 6_020);
    }
}
