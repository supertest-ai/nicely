//! Latest observed/smoothed machine telemetry carried on [`super::WorldState`].
use serde::{Deserialize, Serialize};

use crate::engine::wire::{MachineSample, sanitize_non_neg_rate};

/// Latest smoothed/observed machine telemetry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineFacts {
    pub busy_cores: f64,
    /// Highest `busy_cores` observed by the sampler since the server started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_busy_cores: Option<f64>,
    pub ours_cores: f64,
    pub yielding_cores: f64,
    pub outside_ema: f64,
    pub competing_ema: f64,
    /// Cores that active `--unmeasured` bookings subtracted from outside load on the last
    /// accepted sample (#164). Telemetry only: feedback uses its own local value.
    #[serde(default)]
    pub unmeasured_credit_cores: f64,
    pub mem_avail_mb: usize,
    /// Sum of running tasks' non-reclaimable Linux cgroup slice memory (MB, from `memory.stat`),
    /// when at least one running task reported a readable slice. Telemetry only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ours_nonreclaimable_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_ceiling_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_vm_mem_mb: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_mem_mb: Option<u64>,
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
    pub mem_pressure: bool,
    pub pressure_label: String,
    pub load1: f64,
    pub psi_cpu_pct: Option<f64>,
    pub has_sample: bool,
}

impl MachineFacts {
    pub fn initial(mem_budget_mb: usize) -> Self {
        Self {
            busy_cores: 0.0,
            peak_busy_cores: None,
            ours_cores: 0.0,
            yielding_cores: 0.0,
            outside_ema: 0.0,
            competing_ema: 0.0,
            unmeasured_credit_cores: 0.0,
            mem_avail_mb: mem_budget_mb,
            mem_ours_nonreclaimable_mb: None,
            mem_ceiling_mb: None,
            container_vm_mem_mb: None,
            daemon_mem_mb: None,
            daemon_anon_mb: None,
            swap_used_bytes: None,
            swap_in_bytes_per_sec: None,
            swap_out_bytes_per_sec: None,
            mem_pressure: false,
            pressure_label: "normal".into(),
            load1: 0.0,
            psi_cpu_pct: None,
            has_sample: false,
        }
    }

    /// Applies telemetry-only sample fields without affecting pressure or scheduling state.
    pub(super) fn apply_passive_telemetry(&mut self, sample: &MachineSample) {
        self.swap_used_bytes = sample.swap_used_bytes;
        self.swap_in_bytes_per_sec = sanitize_non_neg_rate(sample.swap_in_bytes_per_sec);
        self.swap_out_bytes_per_sec = sanitize_non_neg_rate(sample.swap_out_bytes_per_sec);
        self.load1 = sample.load1;
        self.psi_cpu_pct = sample.psi_cpu_pct;
        self.has_sample = true;
    }
}
