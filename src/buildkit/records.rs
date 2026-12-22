//! Only the solve's own execution vertices can establish a cache hit. A missing
//! sample by itself can also mean a shared execution or an unsupported frontend.
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize)]
pub(super) struct Peak {
    pub mb: u64,
    pub mc: u64,
}

#[derive(Deserialize)]
struct Progress {
    #[serde(default)]
    vertexes: Vec<Vertex>,
}

#[derive(Deserialize)]
struct Vertex {
    digest: String,
    started: Option<String>,
    completed: Option<String>,
    #[serde(default)]
    cached: bool,
}

fn nanos(s: &str) -> Option<i128> {
    Some(
        OffsetDateTime::parse(s, &Rfc3339)
            .ok()?
            .unix_timestamp_nanos(),
    )
}

#[derive(Debug, Deserialize, serde::Serialize)]
pub(super) struct Observation {
    pub peak: Peak,
    pub samples: Vec<u64>,
}

struct Interval {
    last_sample: u64,
    start: i128,
    end: i128,
    peak: Peak,
}

fn interval(vertex: &Vertex, samples: &[Value]) -> Option<Interval> {
    let start = nanos(vertex.started.as_deref()?)?;
    let end = nanos(vertex.completed.as_deref()?)?;
    let mut prev = start;
    let mut cpu = 0;
    let mut peak = Peak::default();
    for sample in samples {
        let at = nanos(sample["timestamp"].as_str()?)?;
        let usage = sample["cpuStat"]["usageNanos"].as_u64()?;
        let bytes = sample["memoryStat"]["peak"].as_u64()?;
        let dt = u64::try_from(at - prev).ok()?;
        if dt == 0 || at > end {
            return None;
        }
        let mc = usage.checked_sub(cpu)?.checked_mul(1000)?.div_ceil(dt);
        peak.mc = peak.mc.max(mc);
        peak.mb = peak.mb.max(bytes.div_ceil(1 << 20));
        cpu = usage;
        prev = at;
    }
    (peak.mb > 0).then_some(Interval {
        start,
        end,
        peak,
        last_sample: u64::try_from(prev).ok()?,
    })
}

// Per-step kernel peaks do not say when in the interval they happened.
// Sum only overlapping steps, conservatively assuming their peaks coincided.
fn concurrent_peak(intervals: &[Interval]) -> Option<Peak> {
    let mut peak = Peak::default();
    for step in intervals {
        let mut total = Peak::default();
        for other in intervals {
            if other.start <= step.start && step.start < other.end {
                total.mc = total.mc.checked_add(other.peak.mc)?;
                total.mb = total.mb.checked_add(other.peak.mb)?;
            }
        }
        peak.mc = peak.mc.max(total.mc);
        peak.mb = peak.mb.max(total.mb);
    }
    Some(peak)
}

pub(super) fn measure(provenance: &str, logs: &str) -> Option<Observation> {
    let record: Value = serde_json::from_str(provenance).ok()?;
    let started = nanos(record["runDetails"]["metadata"]["startedOn"].as_str()?)?;
    let config = &record["buildDefinition"]["internalParameters"]["buildConfig"];
    let mut vertices = HashMap::new();
    for line in logs.lines() {
        for vertex in serde_json::from_str::<Progress>(line).ok()?.vertexes {
            if vertex.completed.is_some() {
                vertices.insert(vertex.digest.clone(), vertex);
            }
        }
    }
    let mut by_step = HashMap::new();
    for (digest, id) in config["digestMapping"].as_object()? {
        if let Some(vertex) = vertices.get(digest) {
            by_step.insert(id.as_str()?, vertex);
        }
    }
    let mut intervals = Vec::new();
    let steps = config["llbDefinition"].as_array()?;
    if steps.is_empty() || by_step.is_empty() {
        return None;
    }
    for step in steps {
        if !step["op"]["Op"].as_object()?.contains_key("exec") {
            continue;
        }
        let vertex = by_step.get(step["id"].as_str()?)?;
        if !vertex.cached {
            intervals.push(interval(
                vertex,
                step["resourceUsage"]["samples"].as_array()?,
            )?);
        }
    }
    // BuildKit can replay a vertex from a solve still exporting its image.
    // A build cannot own work started before it was submitted.
    if intervals.iter().any(|step| step.start < started) {
        return None;
    }
    Some(Observation {
        peak: concurrent_peak(&intervals)?,
        samples: intervals.iter().map(|i| i.last_sample).collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_overlapping_executions_add_and_unknown_steps_do_not_count_as_hits() {
        let mut steps = Vec::new();
        let mut mapping = serde_json::Map::new();
        let mut vertices = Vec::new();
        for (id, start, end, mb, cached) in [
            ("first", 0_u64, 3_u64, 300, false),
            ("parallel", 2, 4, 200, false),
            ("next", 4, 5, 450, false),
            ("hit", 0, 1, 900, true),
        ] {
            let timestamp = |seconds| format!("2026-12-22T12:00:{seconds:02}Z");
            let digest = format!("vertex-{id}");
            mapping.insert(digest.clone(), json!(id));
            vertices.push(json!({"digest":digest,"started":timestamp(start),"completed":timestamp(end),"cached":cached}));
            steps.push(
                json!({"id":id,"op":{"Op":{"exec":{}}},"resourceUsage":{"samples":[{
                    "timestamp":timestamp(end),"memoryStat":{"peak":mb * 1048576},
                    "cpuStat":{"usageNanos":(end-start)*1000000000}
                }]}}),
            );
        }
        let logs = json!({"vertexes":vertices}).to_string();
        let mut config = json!({"digestMapping":mapping,"llbDefinition":steps});
        let read = |c: &Value, start: &str| {
            measure(
                &json!({"runDetails":{"metadata":{"startedOn":start}},"buildDefinition":{"internalParameters":{"buildConfig":c}}}).to_string(),
                &logs,
            )
        };
        let start = "2026-12-22T12:00:00Z";
        let peak = read(&config, start).unwrap().peak;
        assert_eq!((peak.mb, peak.mc), (500, 2000));
        // A still-exporting build may lend its completed vertices to another solve.
        assert!(read(&config, "2026-12-22T12:00:06Z").is_none());
        config["llbDefinition"][1]["op"] = Value::Null;
        assert!(read(&config, start).is_none());
    }
}
