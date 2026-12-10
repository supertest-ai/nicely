//! One-run advisory sizing probe (`--provisional` and undeclared, history-less keys).
//!
//! Produces a paste-ready sizing line and stable JSON schema (`schema: 1`,
//! `kind: "sizing_proposal"`) designed to be reused unchanged by a future history-based
//! `nicely suggest <key>`.
#![allow(dead_code)]

use serde::{Deserialize, Serialize};

pub(crate) const SCHEMA_VERSION: u32 = 1;
pub(crate) const PROVISIONAL_CPU_FLOOR: usize = 2;
pub(crate) const PROVISIONAL_CPU_CAP: usize = 8;
pub(crate) const CACHE_HIT_WALL_MS: u64 = 2_000;
pub(crate) const DOCKER_REFUSAL_USED_CORES: f64 = 0.1;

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
    pub peak_mc: u64,
    pub slice_peak_mb: u64,
    pub scope_peak_mb: u64,
    pub throttled_usec: Option<u64>,
    pub outside_cores: Option<f64>,
    pub mem_pressure: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProposalSource {
    Probe,
    History,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Confidence {
    Low,
    Medium,
    High,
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
    pub(crate) fn format_text(&self) -> String {
        todo!("implement SizingProposal::format_text")
    }

    pub(crate) fn format_json(&self) -> String {
        todo!("implement SizingProposal::format_json")
    }
}

pub(crate) fn should_probe(
    _provisional: bool,
    _unmeasured: bool,
    _any_sizing_declared: bool,
    _had_measured_history: bool,
) -> bool {
    todo!("implement should_probe")
}

pub(crate) fn evaluate(_input: &ProbeInput) -> SizingProposal {
    todo!("implement probe::evaluate")
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn trigger_fires_for_provisional_or_undeclared_historyless_and_never_for_unmeasured() {
        // Provisional fires with or without declaration or history.
        assert!(should_probe(true, false, false, false));
        assert!(should_probe(true, false, true, false));
        assert!(should_probe(true, false, true, true));

        // Undeclared without history fires; once history exists or flags are declared it stays quiet.
        assert!(should_probe(false, false, false, false));
        assert!(!should_probe(false, false, false, true));
        assert!(!should_probe(false, false, true, false));
        assert!(!should_probe(false, false, true, true));

        // --unmeasured never probes, even with --provisional or no history.
        assert!(!should_probe(false, true, false, false));
        assert!(!should_probe(true, true, false, false));
        assert!(!should_probe(true, true, true, true));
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
        assert_eq!(
            flags.flags,
            "--cpus 1..4 --mem 500M --container-mem 1000M"
        );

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

        // Runaway burst is capped at the provisional bound (8).
        let mut burst = clean_linux_sliced();
        burst.requested_cpus_max = 16;
        burst.granted_cpus = 16;
        burst.cpu_ms = 60_000; // 12 cores average
        burst.peak_mc = 14_500;
        let p_burst = evaluate(&burst);
        assert_eq!(p_burst.proposed.as_ref().unwrap().cpus, "1..8");
        assert!(p_burst.bounds.cpu_capped);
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
        assert!(p400.reasons.contains(&LowConfidenceReason::SuspectedCacheHit));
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
        assert!(!p_mac_ok.reasons.contains(&LowConfidenceReason::OverGrantPeak));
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
    fn docker_or_compose_outside_slice_refuses_and_advises_nicely_container_args() {
        for cmd in [
            vec!["docker".into(), "run".into(), "alpine".into()],
            vec!["/usr/bin/docker".into(), "compose".into(), "up".into()],
            vec!["docker-compose".into(), "up".into()],
            vec!["sh".into(), "-c".into(), "docker compose up --exit-code-from app".into()],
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

        // Non-docker command with low CPU is NOT refused.
        let mut non_docker = clean_linux_sliced();
        non_docker.cmd = vec!["cargo".into(), "test".into(), "docker_client_test".into()];
        non_docker.slice_peak_mb = 45;
        non_docker.scope_peak_mb = 45;
        non_docker.cpu_ms = 200;
        let p_non = evaluate(&non_docker);
        assert!(!p_non.refused);
    }

    #[test]
    fn json_format_is_single_line_and_round_trips_for_proposal_and_refusal() {
        let proposal = evaluate(&clean_linux_sliced());
        let json = proposal.format_json();
        assert!(!json.contains('\n'), "JSON output must be a single line: {json}");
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
        let ref_parsed: SizingProposal = serde_json::from_str(&ref_json).expect("valid refusal JSON");
        assert_eq!(ref_parsed, ref_prop);
        assert!(ref_parsed.refused);
        assert_eq!(ref_parsed.proposed, None);
    }
}
