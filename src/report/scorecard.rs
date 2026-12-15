//! Human-readable rendering of the 4-line top-of-report scheduler scorecard.
use std::fmt::Write as _;

use crate::fold::{
    CapacityTakeaway, CapacityVerdict, EffectiveCapSource, FoldReport, PackingScore,
};

fn fmt_wait_ms(ms: f64) -> String {
    if ms < 500.0 {
        "0s".to_string()
    } else if ms < 10_000.0 {
        format!("{:.1}s", ms / 1_000.0)
    } else if ms < 60_000.0 {
        format!("{:.0}s", ms / 1_000.0)
    } else {
        format!("{:.1}m", ms / 60_000.0)
    }
}

fn format_gib_range(lo: f64, hi: f64) -> String {
    if (hi - lo).abs() < 0.05 {
        format!("{lo:.1} GiB")
    } else {
        format!("{lo:.1}–{hi:.1} GiB")
    }
}

fn format_cap_fallback_caveat(p: &PackingScore) -> Option<String> {
    if p.cap_fallback_samples == 0 || p.cap_sample_count == 0 {
        return None;
    }
    if p.cap_fallback_samples == p.cap_sample_count {
        Some("no server_start RAM cap; fell back to mem_budget_mb".to_string())
    } else {
        Some(format!(
            "{}/{} samples lacked server_start RAM cap; fell back to mem_budget_mb",
            p.cap_fallback_samples, p.cap_sample_count
        ))
    }
}

/// Format the neutral Capacity takeaway sentence from structured scorecard data.
pub fn format_capacity_takeaway(cap: &CapacityTakeaway) -> String {
    match cap.verdict {
        CapacityVerdict::HardwareRamLimit => {
            let cap_label = match (cap.cap_source, cap.mem_ceiling_gib, cap.mem_phys_gib) {
                (EffectiveCapSource::Ceiling, Some(ceil), Some(phys)) if ceil < phys => {
                    format!(" (cgroup ceiling {ceil:.1} GiB < {phys:.1} GiB physical)")
                }
                (EffectiveCapSource::Ceiling, Some(ceil), _) => {
                    format!(" (cgroup ceiling {ceil:.1} GiB)")
                }
                (EffectiveCapSource::Physical, _, Some(phys)) => {
                    format!(" (physical RAM {phys:.1} GiB)")
                }
                _ => String::new(),
            };
            let mut details = Vec::new();
            if cap.waited_min > 0.0 {
                details.push(format!(
                    "{:.1} task-min ({:.0}% of wait) waited on hardware RAM",
                    cap.waited_min,
                    cap.waited_share * 100.0
                ));
            }
            if cap.ooms > 0 {
                let noun = if cap.ooms == 1 { "OOM" } else { "OOMs" };
                details.push(format!("{} {noun}", cap.ooms));
            }
            if cap.backstop_min > 0.0 {
                details.push(format!("backstop {:.1}m", cap.backstop_min));
            }
            if cap.scarcity_min >= 1.0 {
                details.push(format!(
                    "scarcity {:.1}m below safe RAM reserve",
                    cap.scarcity_min
                ));
            } else if cap.queued_scarcity_share >= 0.15 {
                details.push(format!(
                    "{:.0}% of queued time below safe RAM reserve",
                    cap.queued_scarcity_share * 100.0
                ));
            }
            if details.is_empty() {
                format!("Hardware RAM limit hit{cap_label}.")
            } else {
                format!(
                    "Hardware RAM limit hit{cap_label} — {}.",
                    details.join("; ")
                )
            }
        }
        CapacityVerdict::HardwareCpuLimit => format!(
            "Hardware CPU limit hit — {:.1} task-min ({:.0}% of wait) waited on saturated CPUs.",
            cap.waited_min,
            cap.waited_share * 100.0
        ),
        CapacityVerdict::FixBookingsOrBudget => {
            let free_range = match (cap.free_ram_gib_p10, cap.free_ram_gib_p90) {
                (Some(lo), Some(hi)) => format_gib_range(lo, hi),
                (Some(lo), None) | (None, Some(lo)) => format!("{lo:.1} GiB"),
                (None, None) => "0.0 GiB".to_string(),
            };
            format!(
                "No hardware limit hit — fix bookings or raise budget first ({free_range} RAM sat free during memory waits; re-check after tuning)."
            )
        }
        CapacityVerdict::NoHardwareLimit => "No hardware limit hit in this window.".to_string(),
    }
}

pub(crate) fn write_scorecard(out: &mut String, report: &FoldReport) {
    let host = &report.host;
    let sc = &report.scorecard;
    let p = &sc.packing;
    let s = &sc.safety;
    let w = &sc.wait;
    let b = &sc.waited_on;

    let _ = writeln!(
        out,
        "[{host}] scheduler scorecard ({}s samples: {:.1}m queued, {:.1}m active):",
        sc.sample_resolution_s, p.queued_minutes, p.active_minutes
    );

    // Line 1: Packing (Busy while waiting).
    if p.uncontested {
        let unsafe_tag = if !s.passed { " [UNSAFE]" } else { "" };
        match p.active_dru {
            Some(act) => {
                let note_suffix = format_cap_fallback_caveat(p)
                    .map(|n| format!(" · note: {n}"))
                    .unwrap_or_default();
                let _ = writeln!(
                    out,
                    "    Packing:   uncontested ({}s queued < 60s; active {:.0}% busy){unsafe_tag}{note_suffix}",
                    p.queued_duration_s,
                    act * 100.0
                );
            }
            None => {
                let _ = writeln!(
                    out,
                    "    Packing:   uncontested ({}s queued < 60s; no active samples){unsafe_tag}",
                    p.queued_duration_s
                );
            }
        }
    } else {
        let dru_pct = p.queued_dru.unwrap_or(0.0) * 100.0;
        let act_pct = p.active_dru.unwrap_or(0.0) * 100.0;
        let cpu_pct = p.queued_cpu.unwrap_or(0.0) * 100.0;
        let ours_pct = p.queued_cpu_ours.unwrap_or(0.0) * 100.0;
        let out_pct = p.queued_cpu_outside.unwrap_or(0.0) * 100.0;
        let ram_pct = p.queued_safe_ram.unwrap_or(0.0) * 100.0;
        let booked_pct = p.queued_booked_of_budget.unwrap_or(0.0) * 100.0;
        let invalid_tag = if !s.passed {
            " [INVALID — UNSAFE]"
        } else {
            ""
        };
        let cap_desc = match (p.cap_source, p.effective_mem_cap_gib) {
            (EffectiveCapSource::Ceiling, Some(c)) => format!(" of {c:.1} GiB ceiling"),
            (EffectiveCapSource::Physical, Some(c)) => format!(" of {c:.1} GiB physical"),
            (EffectiveCapSource::BudgetFallback, Some(c)) => {
                format!(" of {c:.1} GiB budget* (*no server_start RAM cap)")
            }
            (EffectiveCapSource::Mixed, Some(c)) if p.cap_fallback_samples > 0 => {
                format!(
                    " of {c:.1} GiB cap* (*{}/{} queued samples fell back to budget)",
                    p.cap_fallback_samples, p.cap_sample_count
                )
            }
            (EffectiveCapSource::Mixed, Some(c)) => format!(" of {c:.1} GiB cap"),
            _ => String::new(),
        };
        let budget_desc = p
            .mem_budget_gib
            .map(|bg| format!(" of {bg:.1} GiB budget"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "    Packing:   {dru_pct:.0}% busy while waiting{invalid_tag} (active {act_pct:.0}%) · CPU {cpu_pct:.0}% ({ours_pct:.0}% ours + {out_pct:.0}% outside) · Safe RAM {ram_pct:.0}%{cap_desc} · booked {booked_pct:.0}%{budget_desc}"
        );
    }

    // Line 2: Safety (Hard Pass/Fail Gate).
    let gate = if s.passed {
        "PASS".to_string()
    } else {
        format!("UNSAFE ({})", s.fail_reasons.join(", "))
    };
    let oom_noun = if s.ooms == 1 { "OOM" } else { "OOMs" };
    let min_avail = s
        .min_mem_avail_mb
        .map(|m| format!("{:.1} GiB", m / 1024.0))
        .unwrap_or_else(|| "-".to_string());
    let p10_avail = s
        .queued_p10_mem_avail_mb
        .map(|m| format!("{:.1} GiB", m / 1024.0))
        .unwrap_or_else(|| "-".to_string());
    let _ = writeln!(
        out,
        "    Safety:    {gate} · {} {oom_noun} · backstop {:.1}m · scarcity {:.1}m · min avail {min_avail} (queued p10 {p10_avail}) · CPU PSI >=20% {:.1}m",
        s.ooms, s.backstop_min, s.scarcity_min, s.cpu_psi_spike_min
    );

    // Line 3: Queue Wait & Starvation.
    if w.total_tasks == 0 {
        let _ = writeln!(
            out,
            "    Wait:      0.0 task-min (0% of time) · 0/0 tasks waited"
        );
    } else {
        let p50 = fmt_wait_ms(w.p50_ms.unwrap_or(0.0));
        let p95 = fmt_wait_ms(w.p95_ms.unwrap_or(0.0));
        let max = fmt_wait_ms(w.max_ms.unwrap_or(0.0));
        let size_suffix = if w.small_mem_tasks > 0 && w.large_mem_tasks > 0 {
            format!(
                " · <=1 GiB p95 {} vs >1 GiB p95 {}",
                fmt_wait_ms(w.small_mem_p95_ms.unwrap_or(0.0)),
                fmt_wait_ms(w.large_mem_p95_ms.unwrap_or(0.0))
            )
        } else {
            String::new()
        };
        let class_suffix = if w.by_class.len() > 1 {
            let parts: Vec<String> = w
                .by_class
                .iter()
                .map(|c| format!("{} {}", c.class, fmt_wait_ms(c.p95_ms.unwrap_or(0.0))))
                .collect();
            format!(" · class p95: {}", parts.join(", "))
        } else {
            String::new()
        };
        let _ = writeln!(
            out,
            "    Wait:      {:.1} task-min ({:.0}% of time) · {}/{} tasks waited · p50 {p50} / p95 {p95} / max {max}{size_suffix}{class_suffix}",
            w.total_waited_task_minutes,
            w.wait_share * 100.0,
            w.waited_tasks,
            w.total_tasks
        );
    }

    // Line 4: Why Tasks Waited & Neutral Capacity Takeaway.
    if b.total_waited_task_minutes > 0.0 {
        let _ = writeln!(
            out,
            "    Waited on: hardware RAM {:.0}% ({:.1}m) · RAM bookings/budget {:.0}% ({:.1}m) · hardware CPU {:.0}% ({:.1}m) · scheduler/feedback {:.0}% ({:.1}m)",
            b.hardware_ram_share * 100.0,
            b.hardware_ram_min,
            b.ram_bookings_budget_share * 100.0,
            b.ram_bookings_budget_min,
            b.hardware_cpu_share * 100.0,
            b.hardware_cpu_min,
            b.scheduler_feedback_share * 100.0,
            b.scheduler_feedback_min
        );
    } else {
        let _ = writeln!(out, "    Waited on: none (0.0 waited task-min)");
    }
    let _ = writeln!(
        out,
        "    Capacity:  {}",
        format_capacity_takeaway(&sc.capacity)
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_cap(verdict: CapacityVerdict) -> CapacityTakeaway {
        CapacityTakeaway {
            verdict,
            cap_source: EffectiveCapSource::Physical,
            mem_ceiling_gib: None,
            mem_phys_gib: Some(30.0),
            waited_min: 1.0,
            waited_share: 1.0,
            ooms: 0,
            backstop_min: 0.0,
            scarcity_min: 0.0,
            queued_scarcity_share: 0.0,
            free_ram_gib_p10: None,
            free_ram_gib_p90: None,
        }
    }

    #[test]
    fn capacity_takeaway_formatting_covers_all_four_verdicts() {
        let mut ram = base_cap(CapacityVerdict::HardwareRamLimit);
        ram.cap_source = EffectiveCapSource::Ceiling;
        ram.mem_ceiling_gib = Some(24.0);
        assert!(
            format_capacity_takeaway(&ram).contains("cgroup ceiling 24.0 GiB < 30.0 GiB physical")
        );

        let cpu = base_cap(CapacityVerdict::HardwareCpuLimit);
        assert!(format_capacity_takeaway(&cpu).contains("Hardware CPU limit hit"));

        let mut bk = base_cap(CapacityVerdict::FixBookingsOrBudget);
        bk.free_ram_gib_p10 = Some(16.0);
        bk.free_ram_gib_p90 = Some(20.0);
        assert!(format_capacity_takeaway(&bk).contains("16.0–20.0 GiB RAM sat free"));

        assert_eq!(
            format_capacity_takeaway(&base_cap(CapacityVerdict::NoHardwareLimit)),
            "No hardware limit hit in this window."
        );
    }
}
