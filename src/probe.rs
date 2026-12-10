//! One-run advisory sizing probe (`--provisional` and undeclared, history-less named keys).
//!
//! Produces a paste-ready sizing line and a single-line JSON schema (`schema: 1`,
//! `kind: "sizing_proposal"`).

use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::bench::{OVERTHREADED_THROTTLE_RATIO, format_size_mb, sample_has_mem_pressure};
use crate::wrapper::history::{HEADROOM, MIN_MEM_EVIDENCE_MS};

pub(crate) const SCHEMA_VERSION: u32 = 1;
pub(crate) const PROVISIONAL_CPU_FLOOR: usize = 2;
pub(crate) const PROVISIONAL_CPU_CAP: usize = 8;
pub(crate) const CACHE_HIT_WALL_MS: u64 = 2_000;
pub(crate) const DOCKER_REFUSAL_USED_CORES: f64 = 0.1;

/// Tail bytes read from `events-YYYY-MM.jsonl` to inspect recent server `sample` events without
/// blocking or scanning whole monthly logs.
const RECENT_SAMPLE_TAIL_BYTES: u64 = 32 * 1024;
/// How far before `run_start_ms` a 10-second `sample` event still covers the run's start.
const SAMPLE_LOOKBACK_MS: u64 = 10_000;
/// Small wall-clock slack after `run_end_ms`.
const SAMPLE_LOOKAHEAD_MS: u64 = 1_000;

const REFUSAL_ADVICE_CONTAINERS_OUTSIDE_SLICE: &str =
    "pass $NICELY_CONTAINER_ARGS so containers run inside the task slice";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProbePlatform {
    /// Linux with a transient systemd task slice (`nicely_<pid>.slice`): slice peak minus scope
    /// peak observes container memory directly.
    LinuxSliced,
    /// Linux without a task slice (scope-only or `NICELY_CGROUP=0`).
    LinuxUnsliced,
    /// macOS: containers run inside a VM outside the client process tree.
    MacOs,
}

#[derive(Clone, Debug)]
pub(crate) struct ProbeInput {
    pub key: String,
    pub cmd: Vec<String>,
    pub platform: ProbePlatform,
    pub machine_cpus: usize,
    pub requested_cpus_max: usize,
    pub granted_cpus: usize,
    pub dur_ms: u64,
    pub cpu_ms: u64,
    /// Peak 1-second CPU usage in millicores (1000 = 1 full core).
    pub peak_mc: u64,
    /// Peak memory (MB) across the whole task slice (client processes plus any in-slice containers).
    pub slice_peak_mb: u64,
    /// Peak memory (MB) of the client process tree alone (Linux scope peak, or process-tree peak).
    pub scope_peak_mb: u64,
    pub throttled_usec: Option<u64>,
    pub outside_cores: Option<f64>,
    pub mem_pressure: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProposalSource {
    Probe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Confidence {
    Low,
    Medium,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LowConfidenceReason {
    ShortRun,
    Throttled,
    OverGrantPeak,
    NoisyHost,
    SuspectedCacheHit,
    ContainersOutsideSlice,
}

impl LowConfidenceReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ShortRun => "short_run",
            Self::Throttled => "throttled",
            Self::OverGrantPeak => "over_grant_peak",
            Self::NoisyHost => "noisy_host",
            Self::SuspectedCacheHit => "suspected_cache_hit",
            Self::ContainersOutsideSlice => "containers_outside_slice",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ProposedFlags {
    pub cpus: String,
    pub mem: Option<String>,
    pub mem_per_worker: Option<String>,
    pub container_mem: Option<String>,
    pub container_mem_per_worker: Option<String>,
    pub flags: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ProposalBounds {
    pub cpu_floor: usize,
    pub cpu_cap: usize,
    pub cpu_capped: bool,
    pub headroom: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ObservedRun {
    pub granted_cpus: usize,
    pub dur_ms: u64,
    pub cpu_ms: u64,
    pub used_cores: f64,
    pub peak_mc: u64,
    pub client_peak_mb: u64,
    pub slice_peak_mb: u64,
    pub container_peak_mb: Option<u64>,
    pub throttled_usec: Option<u64>,
    pub throttled_ratio: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct SizingProposal {
    pub schema: u32,
    pub kind: String,
    pub source: ProposalSource,
    pub key: String,
    pub runs: usize,
    pub confidence: Confidence,
    pub reasons: Vec<LowConfidenceReason>,
    pub refused: bool,
    pub refusal_reason: Option<LowConfidenceReason>,
    pub advice: Option<String>,
    pub proposed: Option<ProposedFlags>,
    pub container_mem_observable: bool,
    pub container_mem_note: Option<String>,
    pub bounds: ProposalBounds,
    pub observed: Option<ObservedRun>,
}

impl SizingProposal {
    /// Formats a stable stderr line with paste-ready flags after `): `.
    pub(crate) fn format_text(&self) -> String {
        let label = match self.source {
            ProposalSource::Probe => "provisional",
        };
        if self.refused {
            let reason = self
                .refusal_reason
                .map_or("refused", LowConfidenceReason::as_str);
            let advice = self.advice.as_deref().unwrap_or("cannot propose sizing");
            return format!("nicely: {label} sizing refused ({reason}): {advice}");
        }
        let mut meta = match self.confidence {
            Confidence::Low if !self.reasons.is_empty() => {
                let list: Vec<&str> = self.reasons.iter().map(|r| r.as_str()).collect();
                format!("confidence low: {}", list.join(", "))
            }
            Confidence::Low => "confidence low".into(),
            Confidence::Medium => "confidence medium".into(),
        };
        if self.bounds.cpu_capped {
            meta.push_str(&format!("; cpu capped at {}", self.bounds.cpu_cap));
        }
        if let Some(ref note) = self.container_mem_note {
            meta.push_str(&format!("; container-mem {note}"));
        }
        let flags = self.proposed.as_ref().map_or("", |p| p.flags.as_str());
        format!("nicely: {label} sizing ({meta}): {flags}")
    }

    /// Formats a compact single-line JSON object (`schema: 1`, `kind: "sizing_proposal"`).
    pub(crate) fn format_json(&self) -> String {
        serde_json::to_string(self).expect("SizingProposal serialization must not fail")
    }
}

pub(crate) struct ProbeGate {
    pub governed: bool,
    pub probe_disabled: bool,
    pub provisional: bool,
    pub unmeasured: bool,
    pub any_sizing_declared: bool,
    pub has_named_key: bool,
    pub had_measured_history: bool,
}

/// Returns whether the wrapper should emit the one-run sizing proposal on stderr at exit.
///
/// Requires a governed run (`governed`), not `--unmeasured`, and not silenced by `NICELY_PROBE=0`.
/// Fires for `--provisional` runs and for undeclared, history-less named keys (`--key` or
/// `MOON_TARGET`).
pub(crate) fn should_probe(gate: ProbeGate) -> bool {
    gate.governed
        && !gate.probe_disabled
        && !gate.unmeasured
        && (gate.provisional
            || (!gate.any_sizing_declared && gate.has_named_key && !gate.had_measured_history))
}

fn token_basename(tok: &str) -> &str {
    tok.rsplit('/').next().unwrap_or(tok)
}

fn is_container_cli(word: &str) -> bool {
    matches!(
        token_basename(word),
        "docker" | "docker-compose" | "podman" | "podman-compose" | "nerdctl"
    )
}

fn is_shell_container_cmd(word: &str) -> bool {
    is_container_cli(word) || token_basename(word) == "compose"
}

fn is_shell_env_assignment(tok: &str) -> bool {
    let Some((name, _)) = tok.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Checks whether a shell `-c` script invokes a container CLI (`docker`, `docker-compose`,
/// `podman`, `podman-compose`, `nerdctl`, or `compose`) at a command position (script start, or
/// after `;`, `&`, `&&`, `||`, `|`, newline, or `(`, and past reserved words and prefix commands
/// such as `then`, `do`, `{`, `time` or `sudo`), ignoring quoted text and non-command arguments.
fn shell_script_runs_container_cmd(script: &str) -> bool {
    let mut chars = script.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut at_cmd = true;
    let mut tok = String::new();

    let flush = |tok: &mut String, at_cmd: &mut bool| -> bool {
        if tok.is_empty() {
            return false;
        }
        if *at_cmd {
            if is_shell_env_assignment(tok)
                || matches!(
                    token_basename(tok),
                    "exec"
                        | "command"
                        | "env"
                        | "if"
                        | "then"
                        | "elif"
                        | "else"
                        | "while"
                        | "until"
                        | "do"
                        | "{"
                        | "!"
                        | "time"
                        | "sudo"
                        | "nohup"
                        | "xargs"
                )
            {
                // Prefix still precedes the actual command word.
            } else if is_shell_container_cmd(tok) {
                return true;
            } else {
                *at_cmd = false;
            }
        }
        tok.clear();
        false
    };

    while let Some(c) = chars.next() {
        if escaped {
            tok.push(c);
            escaped = false;
            continue;
        }
        if in_single {
            if c == '\'' {
                in_single = false;
            } else {
                tok.push(c);
            }
            continue;
        }
        if in_double {
            match c {
                '\\' => escaped = true,
                '"' => in_double = false,
                _ => tok.push(c),
            }
            continue;
        }
        match c {
            '\\' => escaped = true,
            '\'' => in_single = true,
            '"' => in_double = true,
            ';' | '\n' | '(' => {
                if flush(&mut tok, &mut at_cmd) {
                    return true;
                }
                at_cmd = true;
            }
            '|' => {
                if chars.peek() == Some(&'|') {
                    chars.next();
                }
                if flush(&mut tok, &mut at_cmd) {
                    return true;
                }
                at_cmd = true;
            }
            // A lone `&` backgrounds and starts a new command; `>&`/`&>` are redirections.
            '&' if !tok.ends_with(['>', '<']) && chars.peek() != Some(&'>') => {
                if chars.peek() == Some(&'&') {
                    chars.next();
                }
                if flush(&mut tok, &mut at_cmd) {
                    return true;
                }
                at_cmd = true;
            }
            c if c.is_whitespace() => {
                if flush(&mut tok, &mut at_cmd) {
                    return true;
                }
            }
            _ => tok.push(c),
        }
    }
    flush(&mut tok, &mut at_cmd)
}

fn argv_runs_docker_or_compose(cmd: &[String]) -> bool {
    let mut i = 0;
    if cmd.first().is_some_and(|a| token_basename(a) == "env") {
        i = 1;
        while i < cmd.len() {
            let tok = cmd[i].as_str();
            if tok == "--" {
                i += 1;
                break;
            }
            if tok.starts_with('-') || tok.contains('=') {
                i += 1;
            } else {
                break;
            }
        }
    }
    let Some(prog) = cmd.get(i) else {
        return false;
    };
    let prog_base = token_basename(prog);
    if is_container_cli(prog_base) {
        return true;
    }
    if matches!(prog_base, "sh" | "bash" | "zsh" | "dash" | "ksh") {
        let rest = &cmd[i + 1..];
        for (idx, arg) in rest.iter().enumerate() {
            let is_c_flag = arg == "-c"
                || (arg.starts_with('-')
                    && !arg.starts_with("--")
                    && arg.chars().skip(1).all(|c| c.is_ascii_alphabetic())
                    && arg.contains('c'));
            if is_c_flag
                && let Some(script) = rest.get(idx + 1)
                && shell_script_runs_container_cmd(script)
            {
                return true;
            }
        }
    }
    false
}

/// Evaluates a single completed run into an advisory [`SizingProposal`].
pub(crate) fn evaluate(input: &ProbeInput) -> SizingProposal {
    let used_cores = if input.dur_ms > 0 {
        input.cpu_ms as f64 / input.dur_ms as f64
    } else {
        0.0
    };
    let used_cores_rounded = (used_cores * 1000.0).round() / 1000.0;

    let throttled_ratio = input
        .throttled_usec
        .and_then(|us| (input.dur_ms > 0).then(|| us as f64 / (input.dur_ms as f64 * 1000.0)));
    let throttled_ratio_rounded = throttled_ratio.map(|r| (r * 10_000.0).round() / 10_000.0);

    // Container memory (`slice_peak_mb - scope_peak_mb`) is observable only on sliced Linux, and
    // only when the client scope peak was not missing (`scope_peak_mb == 0` while `slice_peak_mb
    // > 0` on a run >= `MIN_MEM_EVIDENCE_MS` indicates the scope peak could not be read).
    let container_mem_observable = input.platform == ProbePlatform::LinuxSliced
        && !(input.dur_ms >= MIN_MEM_EVIDENCE_MS
            && input.slice_peak_mb > 0
            && input.scope_peak_mb == 0);
    let container_mem_note = (!container_mem_observable).then(|| "not observable here".to_string());

    let client_peak_mb = if container_mem_observable || input.scope_peak_mb > 0 {
        input.scope_peak_mb
    } else {
        input.slice_peak_mb
    };
    let container_peak_mb =
        container_mem_observable.then(|| input.slice_peak_mb.saturating_sub(input.scope_peak_mb));

    let observed = ObservedRun {
        granted_cpus: input.granted_cpus,
        dur_ms: input.dur_ms,
        cpu_ms: input.cpu_ms,
        used_cores: used_cores_rounded,
        peak_mc: input.peak_mc,
        client_peak_mb,
        slice_peak_mb: input.slice_peak_mb,
        container_peak_mb,
        throttled_usec: input.throttled_usec,
        throttled_ratio: throttled_ratio_rounded,
    };

    // Refusal check (sliced Linux only): container CLI ran outside the task slice
    // (`slice_peak == scope_peak` and `used_cores < 0.1`), so client measurements miss the real
    // workload. Platforms without a task slice (macOS, unsliced Linux) never refuse and report
    // container memory as `not observable here`.
    let containers_outside = input.platform == ProbePlatform::LinuxSliced
        && argv_runs_docker_or_compose(&input.cmd)
        && input.slice_peak_mb == input.scope_peak_mb
        && used_cores < DOCKER_REFUSAL_USED_CORES;

    if containers_outside {
        return SizingProposal {
            schema: SCHEMA_VERSION,
            kind: "sizing_proposal".into(),
            source: ProposalSource::Probe,
            key: input.key.clone(),
            runs: 1,
            confidence: Confidence::Low,
            reasons: vec![LowConfidenceReason::ContainersOutsideSlice],
            refused: true,
            refusal_reason: Some(LowConfidenceReason::ContainersOutsideSlice),
            advice: Some(REFUSAL_ADVICE_CONTAINERS_OUTSIDE_SLICE.into()),
            proposed: None,
            container_mem_observable,
            container_mem_note,
            bounds: ProposalBounds {
                cpu_floor: PROVISIONAL_CPU_FLOOR,
                cpu_cap: PROVISIONAL_CPU_CAP,
                cpu_capped: false,
                headroom: HEADROOM,
            },
            observed: Some(observed),
        };
    }

    let mut reasons = Vec::new();
    let short_run = input.dur_ms < MIN_MEM_EVIDENCE_MS;
    if short_run {
        reasons.push(LowConfidenceReason::ShortRun);
    }

    if let Some(ratio) = throttled_ratio {
        if ratio > OVERTHREADED_THROTTLE_RATIO {
            reasons.push(LowConfidenceReason::Throttled);
        }
    } else if input.granted_cpus > 0 && input.peak_mc > (input.granted_cpus as u64) * 1_250 {
        reasons.push(LowConfidenceReason::OverGrantPeak);
    }

    let effective_req = input.requested_cpus_max.min(input.machine_cpus.max(1));
    let short_grant = input.granted_cpus > 0 && input.granted_cpus < effective_req;
    let outside_limit = (input.machine_cpus / 8).max(1) as f64;
    let high_outside = input
        .outside_cores
        .is_some_and(|outside| outside > outside_limit);
    if short_grant || high_outside || input.mem_pressure {
        reasons.push(LowConfidenceReason::NoisyHost);
    }

    if input.dur_ms < CACHE_HIT_WALL_MS {
        reasons.push(LowConfidenceReason::SuspectedCacheHit);
    }

    let ceil_used = if input.dur_ms > 0 {
        input.cpu_ms.div_ceil(input.dur_ms) as usize
    } else {
        0
    };
    let ceil_peak = input.peak_mc.div_ceil(1_000) as usize;
    let raw_hi = ceil_used.max(ceil_peak);
    let hi = raw_hi.clamp(PROVISIONAL_CPU_FLOOR, PROVISIONAL_CPU_CAP);
    let cpu_capped = raw_hi > PROVISIONAL_CPU_CAP;
    let cpus = format!("1..{hi}");

    let mem = if !short_run && client_peak_mb > 0 {
        let mb = (client_peak_mb as f64 * HEADROOM).ceil() as u64;
        Some(format_size_mb(mb))
    } else {
        None
    };

    let container_mem = if !short_run
        && let Some(raw_cmem) = container_peak_mb
        && raw_cmem > 0
    {
        let mb = (raw_cmem as f64 * HEADROOM).ceil() as u64;
        Some(format_size_mb(mb))
    } else {
        None
    };

    let mut flag_parts = vec![format!("--cpus {cpus}")];
    if let Some(ref m) = mem {
        flag_parts.push(format!("--mem {m}"));
    }
    if let Some(ref cm) = container_mem {
        flag_parts.push(format!("--container-mem {cm}"));
    }
    let flags = flag_parts.join(" ");

    let confidence = if reasons.is_empty() {
        Confidence::Medium
    } else {
        Confidence::Low
    };

    SizingProposal {
        schema: SCHEMA_VERSION,
        kind: "sizing_proposal".into(),
        source: ProposalSource::Probe,
        key: input.key.clone(),
        runs: 1,
        confidence,
        reasons,
        refused: false,
        refusal_reason: None,
        advice: None,
        proposed: Some(ProposedFlags {
            cpus,
            mem,
            mem_per_worker: None,
            container_mem,
            container_mem_per_worker: None,
            flags,
        }),
        container_mem_observable,
        container_mem_note,
        bounds: ProposalBounds {
            cpu_floor: PROVISIONAL_CPU_FLOOR,
            cpu_cap: PROVISIONAL_CPU_CAP,
            cpu_capped,
            headroom: HEADROOM,
        },
        observed: Some(observed),
    }
}

/// Reads recent `sample` events from the tail of `events-YYYY-MM.jsonl` covering
/// `[run_start_ms, run_end_ms]` without waiting or blocking, returning
/// `(max_outside_cores, any_mem_pressure)`.
pub(crate) fn recent_sample_load(
    state_dir: &Path,
    run_start_ms: u64,
    run_end_ms: u64,
) -> (Option<f64>, bool) {
    let p1 = crate::events::month_path(state_dir, run_start_ms);
    let p2 = crate::events::month_path(state_dir, run_end_ms);
    let paths = if p1 == p2 { vec![p1] } else { vec![p1, p2] };

    let win_start = run_start_ms.saturating_sub(SAMPLE_LOOKBACK_MS);
    let win_end = run_end_ms.saturating_add(SAMPLE_LOOKAHEAD_MS);

    let mut max_outside: Option<f64> = None;
    let mut mem_pressure = false;

    for path in paths {
        let Ok(mut file) = File::open(&path) else {
            continue;
        };
        let len = file.metadata().map_or(0, |m| m.len());
        let start = len.saturating_sub(RECENT_SAMPLE_TAIL_BYTES);
        if start > 0 && file.seek(SeekFrom::Start(start)).is_err() {
            continue;
        }
        let mut reader = BufReader::new(file);
        if start > 0 {
            let mut discard = String::new();
            let _ = reader.read_line(&mut discard);
        }
        for line in reader.lines().map_while(Result::ok) {
            if !line.contains("\"sample\"") {
                continue;
            }
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            if v["kind"].as_str() != Some("sample") {
                continue;
            }
            let Some(t) = v["t"].as_u64() else {
                continue;
            };
            if t < win_start || t > win_end {
                continue;
            }
            if let Some(outside) = v["cores_outside"].as_f64() {
                let outside = outside.max(0.0);
                max_outside = Some(max_outside.map_or(outside, |cur| cur.max(outside)));
            }
            let backstop = v["mem_backstop"].as_bool().unwrap_or(false);
            let pressure = v["pressure"].as_str().unwrap_or("unknown");
            if sample_has_mem_pressure(backstop, pressure) {
                mem_pressure = true;
            }
        }
    }
    (max_outside, mem_pressure)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn clean_linux_sliced() -> ProbeInput {
        ProbeInput {
            key: "api:test".into(),
            cmd: vec!["pytest".into(), "-n".into(), "4".into()],
            platform: ProbePlatform::LinuxSliced,
            machine_cpus: 16,
            requested_cpus_max: 4,
            granted_cpus: 4,
            dur_ms: 5_000,
            cpu_ms: 12_000, // 2.4 cores average
            peak_mc: 3_600, // 3.6 cores peak -> ceil 4
            slice_peak_mb: 1_200,
            scope_peak_mb: 400, // 400 * 1.25 = 500M; container = 800 * 1.25 = 1000M
            throttled_usec: Some(0),
            outside_cores: Some(0.2),
            mem_pressure: false,
        }
    }

    #[test]
    fn clean_sliced_linux_run_proposes_cpu_range_client_mem_and_container_mem() {
        let proposal = evaluate(&clean_linux_sliced());
        assert!(!proposal.refused);
        assert_eq!(proposal.confidence, Confidence::Medium);
        assert!(proposal.reasons.is_empty());
        assert!(proposal.container_mem_observable);
        assert_eq!(proposal.container_mem_note, None);

        let flags = proposal.proposed.as_ref().expect("proposed flags");
        assert_eq!(flags.cpus, "1..4");
        assert_eq!(flags.mem.as_deref(), Some("500M"));
        assert_eq!(flags.container_mem.as_deref(), Some("1000M"));
        assert_eq!(flags.mem_per_worker, None);
        assert_eq!(flags.container_mem_per_worker, None);
        assert_eq!(flags.flags, "--cpus 1..4 --mem 500M --container-mem 1000M");

        let line = proposal.format_text();
        assert_eq!(
            line,
            "nicely: provisional sizing (confidence medium): --cpus 1..4 --mem 500M --container-mem 1000M"
        );
    }

    #[test]
    fn cpu_range_enforces_floor_of_2_uses_peak_mc_and_caps_at_provisional_bound() {
        // Low utilisation never drops below 1..2 from one run.
        let mut low = clean_linux_sliced();
        low.cpu_ms = 1_500; // 0.3 cores
        low.peak_mc = 400;
        let p_low = evaluate(&low);
        assert_eq!(p_low.proposed.as_ref().unwrap().cpus, "1..2");
        assert!(!p_low.bounds.cpu_capped);

        // Phased/I/O-bound task: peak_mc drives hi above average used cores.
        let mut phased = clean_linux_sliced();
        phased.requested_cpus_max = 8;
        phased.granted_cpus = 8;
        phased.cpu_ms = 8_750; // 1.75 cores average
        phased.peak_mc = 7_500; // 7.5 cores burst -> ceil 8
        let p_phased = evaluate(&phased);
        assert_eq!(p_phased.proposed.as_ref().unwrap().cpus, "1..8");
        assert!(!p_phased.bounds.cpu_capped);

        // Runaway burst is capped at the provisional bound (8) and flagged in both JSON and text.
        let mut burst = clean_linux_sliced();
        burst.requested_cpus_max = 16;
        burst.granted_cpus = 16;
        burst.cpu_ms = 60_000; // 12 cores average
        burst.peak_mc = 14_500;
        let p_burst = evaluate(&burst);
        assert_eq!(p_burst.proposed.as_ref().unwrap().cpus, "1..8");
        assert!(p_burst.bounds.cpu_capped);
        assert_eq!(
            p_burst.format_text(),
            "nicely: provisional sizing (confidence medium; cpu capped at 8): --cpus 1..8 --mem 500M --container-mem 1000M"
        );
        assert!(
            !p_phased.format_text().contains("cpu capped"),
            "exact cap boundary (8) without clamping must not say capped: {}",
            p_phased.format_text()
        );
    }

    #[test]
    fn container_mem_is_not_observable_on_macos_or_unsliced_linux_and_never_proposes_zero() {
        for platform in [ProbePlatform::MacOs, ProbePlatform::LinuxUnsliced] {
            let mut input = clean_linux_sliced();
            input.platform = platform;
            input.slice_peak_mb = 512;
            input.scope_peak_mb = 512;
            input.throttled_usec = None;

            let p = evaluate(&input);
            assert!(!p.refused);
            assert!(!p.container_mem_observable, "{platform:?}");
            assert_eq!(
                p.container_mem_note.as_deref(),
                Some("not observable here"),
                "{platform:?}"
            );
            let flags = p.proposed.as_ref().unwrap();
            assert_eq!(flags.mem.as_deref(), Some("640M"));
            assert_eq!(flags.container_mem, None);
            assert!(
                !flags.flags.contains("--container-mem"),
                "must never propose --container-mem 0: {}",
                flags.flags
            );
            assert_eq!(p.observed.as_ref().unwrap().container_peak_mb, None);

            let line = p.format_text();
            assert!(
                line.contains("not observable here") && !line.contains("--container-mem"),
                "{platform:?}: {line}"
            );
        }

        // Sliced Linux with no containers (slice == scope) omits --container-mem without
        // claiming it is unobservable.
        let mut no_containers = clean_linux_sliced();
        no_containers.slice_peak_mb = 400;
        no_containers.scope_peak_mb = 400;
        let p = evaluate(&no_containers);
        assert!(p.container_mem_observable);
        assert_eq!(p.container_mem_note, None);
        assert_eq!(p.proposed.as_ref().unwrap().container_mem, None);
        assert_eq!(p.observed.as_ref().unwrap().container_peak_mb, Some(0));
    }

    #[test]
    fn short_run_under_400ms_proposes_no_mem_and_marks_low_confidence() {
        let mut short = clean_linux_sliced();
        short.dur_ms = 399;
        short.cpu_ms = 350;
        short.peak_mc = 900;
        let p = evaluate(&short);
        assert!(!p.refused);
        assert_eq!(p.confidence, Confidence::Low);
        assert!(p.reasons.contains(&LowConfidenceReason::ShortRun));
        assert!(p.reasons.contains(&LowConfidenceReason::SuspectedCacheHit));
        let flags = p.proposed.as_ref().unwrap();
        assert_eq!(flags.cpus, "1..2");
        assert_eq!(flags.mem, None);
        assert_eq!(flags.container_mem, None);
        assert_eq!(flags.flags, "--cpus 1..2");

        // At 400 ms exact, memory IS proposed (still suspected cache hit under 2 s).
        let mut at_400 = short;
        at_400.dur_ms = 400;
        let p400 = evaluate(&at_400);
        assert!(!p400.reasons.contains(&LowConfidenceReason::ShortRun));
        assert!(
            p400.reasons
                .contains(&LowConfidenceReason::SuspectedCacheHit)
        );
        assert_eq!(p400.proposed.as_ref().unwrap().mem.as_deref(), Some("500M"));
    }

    #[test]
    fn throttled_linux_and_over_grant_macos_mark_low_confidence() {
        // Linux throttled ratio > 0.2 marks throttled.
        let mut thr = clean_linux_sliced();
        thr.dur_ms = 5_000;
        thr.throttled_usec = Some(1_000_001); // 0.2000002 > 0.2
        let p_thr = evaluate(&thr);
        assert_eq!(p_thr.confidence, Confidence::Low);
        assert!(p_thr.reasons.contains(&LowConfidenceReason::Throttled));

        // Exactly 0.2 is not throttled.
        thr.throttled_usec = Some(1_000_000);
        let p_ok = evaluate(&thr);
        assert!(!p_ok.reasons.contains(&LowConfidenceReason::Throttled));

        // macOS peak_mc > grant * 1.25 marks over_grant_peak.
        let mut mac = clean_linux_sliced();
        mac.platform = ProbePlatform::MacOs;
        mac.throttled_usec = None;
        mac.granted_cpus = 2;
        mac.requested_cpus_max = 2;
        mac.peak_mc = 2_501; // > 2 * 1250
        let p_mac = evaluate(&mac);
        assert_eq!(p_mac.confidence, Confidence::Low);
        assert!(p_mac.reasons.contains(&LowConfidenceReason::OverGrantPeak));

        // Exactly grant * 1.25 is not flagged.
        mac.peak_mc = 2_500;
        let p_mac_ok = evaluate(&mac);
        assert!(
            !p_mac_ok
                .reasons
                .contains(&LowConfidenceReason::OverGrantPeak)
        );
    }

    #[test]
    fn noisy_host_triggers_on_short_grant_outside_load_or_mem_pressure() {
        // Short grant (server gave fewer CPUs than requested ceiling).
        let mut short_grant = clean_linux_sliced();
        short_grant.requested_cpus_max = 4;
        short_grant.granted_cpus = 2;
        let p1 = evaluate(&short_grant);
        assert_eq!(p1.confidence, Confidence::Low);
        assert!(p1.reasons.contains(&LowConfidenceReason::NoisyHost));

        // High outside load from covering server sample (> max(1, 16/8) = 2.0).
        let mut outside = clean_linux_sliced();
        outside.outside_cores = Some(2.5);
        let p2 = evaluate(&outside);
        assert_eq!(p2.confidence, Confidence::Low);
        assert!(p2.reasons.contains(&LowConfidenceReason::NoisyHost));

        // Memory pressure from covering server sample.
        let mut pressure = clean_linux_sliced();
        pressure.mem_pressure = true;
        let p3 = evaluate(&pressure);
        assert_eq!(p3.confidence, Confidence::Low);
        assert!(p3.reasons.contains(&LowConfidenceReason::NoisyHost));

        // Requesting wider than machine_cpus when granted all machine_cpus is NOT noisy.
        let mut small_box = clean_linux_sliced();
        small_box.machine_cpus = 4;
        small_box.requested_cpus_max = 8;
        small_box.granted_cpus = 4;
        let p4 = evaluate(&small_box);
        assert!(!p4.reasons.contains(&LowConfidenceReason::NoisyHost));
    }

    #[test]
    fn suspected_cache_hit_triggers_below_two_seconds() {
        let mut fast = clean_linux_sliced();
        fast.dur_ms = 1_999;
        let p = evaluate(&fast);
        assert_eq!(p.confidence, Confidence::Low);
        assert!(p.reasons.contains(&LowConfidenceReason::SuspectedCacheHit));

        fast.dur_ms = 2_000;
        let p2 = evaluate(&fast);
        assert!(!p2.reasons.contains(&LowConfidenceReason::SuspectedCacheHit));
    }

    #[test]
    fn docker_or_compose_outside_slice_refuses_only_on_sliced_linux_at_command_position() {
        for cmd in [
            vec!["docker".into(), "run".into(), "alpine".into()],
            vec!["/usr/bin/docker".into(), "compose".into(), "up".into()],
            vec!["docker-compose".into(), "up".into()],
            vec!["podman".into(), "run".into(), "alpine".into()],
            vec![
                "/usr/local/bin/nerdctl".into(),
                "run".into(),
                "alpine".into(),
            ],
            vec![
                "env".into(),
                "COMPOSE_PROJECT_NAME=x".into(),
                "docker".into(),
                "compose".into(),
                "up".into(),
            ],
            vec![
                "sh".into(),
                "-c".into(),
                "docker compose up --exit-code-from app".into(),
            ],
            vec![
                "bash".into(),
                "-c".into(),
                "sleep 0.5; docker run alpine".into(),
            ],
            vec![
                "sh".into(),
                "-c".into(),
                "true && /usr/bin/docker-compose up".into(),
            ],
            vec![
                "bash".into(),
                "-c".into(),
                "false || podman run alpine".into(),
            ],
            vec![
                "sh".into(),
                "-c".into(),
                "cat img.tar | nerdctl load".into(),
            ],
            vec!["sh".into(), "-c".into(), "FOO=1 compose up".into()],
            vec![
                "sh".into(),
                "-c".into(),
                "if true; then docker compose up; fi".into(),
            ],
            vec![
                "sh".into(),
                "-c".into(),
                "for f in a b; do docker run x; done".into(),
            ],
            vec!["sh".into(), "-c".into(), "{ docker run x; }".into()],
            vec!["sh".into(), "-c".into(), "time docker run x".into()],
            vec!["sh".into(), "-c".into(), "sudo docker run x".into()],
            vec!["sh".into(), "-c".into(), "sleep 1 & docker run x".into()],
        ] {
            let mut input = clean_linux_sliced();
            input.cmd = cmd.clone();
            input.slice_peak_mb = 45;
            input.scope_peak_mb = 45;
            input.dur_ms = 5_000;
            input.cpu_ms = 200; // used = 0.04 < 0.1
            input.peak_mc = 80;

            let p = evaluate(&input);
            assert!(p.refused, "expected refusal for {cmd:?}");
            assert_eq!(
                p.refusal_reason,
                Some(LowConfidenceReason::ContainersOutsideSlice)
            );
            assert_eq!(p.confidence, Confidence::Low);
            assert!(
                p.reasons
                    .contains(&LowConfidenceReason::ContainersOutsideSlice)
            );
            assert_eq!(p.proposed, None);
            assert!(
                p.advice
                    .as_deref()
                    .is_some_and(|a| a.contains("$NICELY_CONTAINER_ARGS")),
                "{p:?}"
            );
            let line = p.format_text();
            assert!(
                line.contains("refused") && line.contains("$NICELY_CONTAINER_ARGS"),
                "{line}"
            );

            // On macOS and unsliced Linux there is no task slice: never refuse, and report
            // container memory as not observable here.
            for platform in [ProbePlatform::MacOs, ProbePlatform::LinuxUnsliced] {
                let mut off_slice = input.clone();
                off_slice.platform = platform;
                off_slice.throttled_usec = None;
                let p_off = evaluate(&off_slice);
                assert!(
                    !p_off.refused,
                    "{platform:?} must never refuse for {cmd:?}: {p_off:?}"
                );
                assert!(!p_off.container_mem_observable, "{platform:?}");
                assert_eq!(
                    p_off.container_mem_note.as_deref(),
                    Some("not observable here"),
                    "{platform:?}"
                );
                assert!(p_off.proposed.is_some(), "{platform:?}");
                assert!(
                    p_off
                        .format_text()
                        .contains("container-mem not observable here"),
                    "{platform:?}: {}",
                    p_off.format_text()
                );
            }
        }

        // When slice_peak > scope_peak (containers ran inside the slice), do NOT refuse.
        let mut inside = clean_linux_sliced();
        inside.cmd = vec!["docker".into(), "compose".into(), "up".into()];
        inside.slice_peak_mb = 1_045;
        inside.scope_peak_mb = 45;
        inside.dur_ms = 5_000;
        inside.cpu_ms = 200;
        let p_inside = evaluate(&inside);
        assert!(!p_inside.refused);
        assert_eq!(
            p_inside.proposed.as_ref().unwrap().container_mem.as_deref(),
            Some("1250M")
        );

        // Non-command mentions of docker/compose/podman/nerdctl must NOT trigger refusal.
        for cmd in [
            vec!["cargo".into(), "test".into(), "docker_client_test".into()],
            vec!["echo".into(), "docker".into()],
            vec!["sh".into(), "-c".into(), "echo docker".into()],
            vec!["bash".into(), "-c".into(), "sleep 0.5; echo docker".into()],
            vec!["sh".into(), "-c".into(), "echo 'a; docker run x'".into()],
            vec![
                "sh".into(),
                "-c".into(),
                "echo \"a && podman run x\"".into(),
            ],
            vec!["sh".into(), "-c".into(), "echo ok 2>&1 nerdctl".into()],
            vec!["sh".into(), "-c".into(), "echo ok &> docker".into()],
            vec![
                "sh".into(),
                "-c".into(),
                "for docker in a b; do echo x; done".into(),
            ],
        ] {
            let mut non_docker = clean_linux_sliced();
            non_docker.cmd = cmd.clone();
            non_docker.slice_peak_mb = 45;
            non_docker.scope_peak_mb = 45;
            non_docker.cpu_ms = 200;
            let p_non = evaluate(&non_docker);
            assert!(
                !p_non.refused,
                "non-command mention must not refuse for {cmd:?}: {p_non:?}"
            );
        }
    }

    #[test]
    fn json_format_is_single_line_and_round_trips_for_proposal_and_refusal() {
        let proposal = evaluate(&clean_linux_sliced());
        let json = proposal.format_json();
        assert!(
            !json.contains('\n'),
            "JSON output must be a single line: {json}"
        );
        let parsed: SizingProposal = serde_json::from_str(&json).expect("valid JSON");
        assert_eq!(parsed, proposal);
        let raw: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(raw["schema"], 1);
        assert_eq!(raw["kind"], "sizing_proposal");
        assert_eq!(raw["source"], "probe");
        assert_eq!(raw["runs"], 1);
        assert_eq!(raw["proposed"]["cpus"], "1..4");
        assert_eq!(raw["proposed"]["mem"], "500M");
        assert_eq!(raw["proposed"]["container_mem"], "1000M");

        let mut refused = clean_linux_sliced();
        refused.cmd = vec!["docker".into(), "run".into(), "img".into()];
        refused.slice_peak_mb = 30;
        refused.scope_peak_mb = 30;
        refused.cpu_ms = 100;
        let ref_prop = evaluate(&refused);
        let ref_json = ref_prop.format_json();
        assert!(!ref_json.contains('\n'));
        let ref_parsed: SizingProposal =
            serde_json::from_str(&ref_json).expect("valid refusal JSON");
        assert_eq!(ref_parsed, ref_prop);
        assert!(ref_parsed.refused);
        assert_eq!(ref_parsed.proposed, None);
    }

    #[test]
    fn recent_sample_load_reads_covering_samples_from_event_log_tail() {
        let dir = tempfile::tempdir().unwrap();
        let run_start_ms: u64 = 1_796_860_000_000;
        let run_end_ms: u64 = run_start_ms + 5_000;
        let path = crate::events::month_path(dir.path(), run_start_ms);
        let log = format!(
            concat!(
                "{{\"t\":{old},\"kind\":\"sample\",\"cores_outside\":9.0,\"pressure\":\"critical\",\"mem_backstop\":true}}\n",
                "{{\"t\":{in_win},\"kind\":\"sample\",\"cores_outside\":3.5,\"pressure\":\"normal\",\"mem_backstop\":false}}\n",
                "{{\"t\":{after},\"kind\":\"sample\",\"cores_outside\":8.0,\"pressure\":\"warn\",\"mem_backstop\":false}}\n",
            ),
            old = run_start_ms - 60_000,
            in_win = run_start_ms + 2_000,
            after = run_end_ms + 20_000,
        );
        std::fs::write(&path, log).unwrap();

        let (outside, pressure) = recent_sample_load(dir.path(), run_start_ms, run_end_ms);
        assert_eq!(outside, Some(3.5));
        assert!(!pressure);

        // Append a covering sample with memory pressure and verify both max outside and pressure update.
        let extra = format!(
            "{{\"t\":{},\"kind\":\"sample\",\"cores_outside\":1.2,\"pressure\":\"psi 25%\",\"mem_backstop\":false}}\n",
            run_end_ms
        );
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(extra.as_bytes())
            .unwrap();
        let (outside2, pressure2) = recent_sample_load(dir.path(), run_start_ms, run_end_ms);
        assert_eq!(outside2, Some(3.5));
        assert!(pressure2);
    }
}
