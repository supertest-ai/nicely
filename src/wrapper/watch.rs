use super::*;
use crate::runtime::sampler::{RootfulTwinTracker, largest_peak_kb, read_cgroup_u64};

#[derive(Default)]
pub(super) struct Watch {
    pub peak: AtomicU64,
    pub scope_peak: AtomicU64,
    pub cpu_ms: AtomicU64,
    pub peak_mc: AtomicU64,
    pub throttled_usec: AtomicU64,
    pub throttled_seen: AtomicBool,
    pub over: AtomicBool,
    pub done: Arc<AtomicBool>,
    pub combined_peak: AtomicU64,
}

pub(super) struct CommandWatch {
    pub scoped: bool,
    pub sliced: bool,
    pub unit_pid: i32,
    pub mem_cap_mb: usize,
    pub twin: Arc<Mutex<RootfulTwinTracker>>,
    pub docker: Option<Arc<Mutex<docker::Usage>>>,
}

impl CommandWatch {
    pub fn start(self, stats: Arc<Watch>, child_pid: i32, own_pgrp: bool) {
        let cg = if self.sliced {
            slice_cgroup(self.unit_pid)
        } else {
            scope_cgroup(self.unit_pid, false)
        };
        let scope = self.sliced.then(|| scope_cgroup(self.unit_pid, true));
        let mut window = PeakWindow::new(Instant::now());
        thread::spawn(move || {
            while !stats.done.load(Relaxed) {
                // Constraint: a Docker Engine request can hang, so this loop reads the meter's last
                // sample and never asks the Engine itself.
                let docker = self
                    .docker
                    .as_ref()
                    .map(|d| *d.lock().unwrap())
                    .unwrap_or_default();
                let (mb, current) = if self.scoped {
                    let (ms, mb, thr) = if self.sliced {
                        let mut t = self.twin.lock().unwrap_or_else(|e| e.into_inner());
                        sample_sliced(Path::new(&cg), &mut t)
                    } else {
                        cgroup_usage(&cg)
                    };
                    stats.cpu_ms.fetch_max(ms, Relaxed);
                    if let Some(us) = thr {
                        stats.throttled_usec.fetch_max(us, Relaxed);
                        stats.throttled_seen.store(true, Relaxed);
                    }
                    if let Some(ref scg) = scope {
                        stats.scope_peak.fetch_max(cgroup_mem_peak_mb(scg), Relaxed);
                    }
                    let current = if docker.extra_current_mb > 0 {
                        read_cgroup_u64(Path::new(&cg), "memory.current").unwrap_or(0) >> 20
                    } else {
                        0
                    };
                    (mb, current)
                } else {
                    let (kb, cpu, pids) = task_usage(child_pid, own_pgrp);
                    stats.cpu_ms.fetch_max((cpu * 1000.0) as u64, Relaxed);
                    let own_peak = largest_peak_kb(&pids);
                    if self.mem_cap_mb > 0
                        && (kb >> 10) as usize > self.mem_cap_mb
                        && !stats.over.swap(true, Relaxed)
                    {
                        if own_pgrp {
                            unsafe {
                                libc::killpg(child_pid, libc::SIGKILL);
                            }
                        }
                        for p in pids {
                            unsafe {
                                libc::kill(p, libc::SIGKILL);
                            }
                        }
                    }
                    (kb.max(own_peak) >> 10, kb >> 10)
                };
                stats.peak.fetch_max(mb, Relaxed);
                stats
                    .combined_peak
                    .fetch_max(current.saturating_add(docker.extra_current_mb), Relaxed);
                let total = stats
                    .cpu_ms
                    .load(Relaxed)
                    .saturating_add(docker.extra_cpu_ms);
                if let Some(mc) = window.observe(Instant::now(), total) {
                    stats.peak_mc.fetch_max(mc, Relaxed);
                }
                thread::sleep(Duration::from_millis(200));
            }
        });
    }
}

impl Watch {
    pub fn report_cpu(&self, up: &Up, reaped: u64, external: u64, duration_ms: u64) -> (u64, u64) {
        // Constraint: the kernel's reaped-children CPU time counts only children that were waited for;
        // the sampler also sees descendants nobody waited for.
        let cpu_ms = self
            .cpu_ms
            .load(Relaxed)
            .max(reaped)
            .saturating_add(external);
        let peak_mc = self
            .peak_mc
            .load(Relaxed)
            .max(cpu_ms.saturating_mul(1000) / duration_ms.max(1));
        up.send(&format!("CPU {cpu_ms}"));
        up.send(&format!("PEAK_MC {peak_mc}"));
        if self.throttled_seen.load(Relaxed) {
            up.send(&format!(
                "THROTTLED_USEC {}",
                self.throttled_usec.load(Relaxed)
            ));
        }
        (cpu_ms, peak_mc)
    }
}
