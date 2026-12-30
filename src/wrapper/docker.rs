use super::{history, run_bounded_probe};
use crate::engine::types::OversizeKind;
use crate::pool::Want;
use crate::runtime::sampler::{read_cgroup_u64, read_cpu_stat_usec};
use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use std::time::{Duration, Instant};

struct Engine(PathBuf);

impl Engine {
    fn local() -> Option<Self> {
        // Constraint: as in the Docker CLI, DOCKER_CONTEXT overrides DOCKER_HOST.
        let endpoint = if std::env::var("DOCKER_CONTEXT")
            .unwrap_or_default()
            .is_empty()
            && let Ok(host) = std::env::var("DOCKER_HOST")
            && !host.is_empty()
        {
            host
        } else {
            let mut cmd = Command::new("docker");
            cmd.args([
                "context",
                "inspect",
                "--format",
                "{{.Endpoints.docker.Host}}",
            ]);
            run_bounded_probe(cmd, Instant::now() + Duration::from_secs(3), 4096)?
        };
        let path = PathBuf::from(endpoint.trim().strip_prefix("unix://")?);
        path.is_absolute().then_some(Self(path))
    }

    fn get(&self, path: &str) -> Option<Value> {
        // Constraint: an HTTP/1.0 request gets a close-delimited reply; an HTTP/1.1 one may be chunked.
        let mut stream = UnixStream::connect(&self.0).ok()?;
        let timeout = Some(Duration::from_secs(2));
        stream.set_read_timeout(timeout).ok()?;
        stream.set_write_timeout(timeout).ok()?;
        write!(
            stream,
            "GET /v1.44/{path} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .ok()?;
        let mut response = String::new();
        const LIMIT: u64 = 4 << 20;
        stream.take(LIMIT).read_to_string(&mut response).ok()?;
        let (headers, body) = response.split_once("\r\n\r\n")?;
        if response.len() >= LIMIT as usize || headers.split_whitespace().nth(1)? != "200" {
            return None;
        }
        serde_json::from_str(body).ok()
    }

    fn containers(&self, task: &str) -> Option<Vec<String>> {
        let list = self.get(&format!(
            "containers/json?filters=%7B%22label%22%3A%5B%22nicely.task%3D{task}%22%5D%7D"
        ))?;
        Some(
            list.as_array()?
                .iter()
                .filter_map(|item| {
                    let id = item["Id"].as_str()?;
                    (item["Labels"]["nicely.task"] == task
                        && id.len() == 64
                        && id.bytes().all(|b| b.is_ascii_hexdigit()))
                    .then(|| id.to_owned())
                })
                .collect(),
        )
    }

    fn stats(&self, id: &str) -> Option<Sample> {
        let stats = self.get(&format!("containers/{id}/stats?stream=false&one-shot=true"))?;
        Some(Sample {
            current: stats["memory_stats"]["usage"].as_u64()?,
            peak: 0,
            cpu_ns: stats["cpu_stats"]["cpu_usage"]["total_usage"].as_u64()?,
        })
    }

    fn locate(&self, id: &str, slice: Option<&Path>) -> Option<Location> {
        if !cfg!(target_os = "linux") {
            return Some(Location::default());
        }
        let inspect = self.get(&format!("containers/{id}/json"))?;
        let dir = inspect["State"]["Pid"].as_u64().and_then(|pid| {
            let cg = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
            let path = Path::new(cg.lines().find_map(|l| l.strip_prefix("0::/"))?);
            // Constraint: Docker reports State.Pid in the daemon's pid namespace, and it may be recycled,
            // so it counts only when its cgroup is this container's.
            let leaf = path.file_name()?.to_str()?;
            (leaf == format!("docker-{id}.scope") || leaf == id)
                .then(|| Path::new("/sys/fs/cgroup").join(path))
        });
        let covered = slice.is_some_and(|slice| {
            let name = slice
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            match &dir {
                Some(dir) => {
                    dir.starts_with(slice)
                        || dir.starts_with(Path::new("/sys/fs/cgroup").join(name))
                }
                None => inspect["HostConfig"]["CgroupParent"] == name,
            }
        });
        Some(Location { dir, covered })
    }
}

#[derive(Default)]
struct Location {
    dir: Option<PathBuf>,
    covered: bool,
}

struct Sample {
    current: u64,
    peak: u64,
    cpu_ns: u64,
}

impl Location {
    fn kernel(&self) -> Option<Sample> {
        let dir = self.dir.as_ref()?;
        Some(Sample {
            current: read_cgroup_u64(dir, "memory.current")?,
            peak: read_cgroup_u64(dir, "memory.peak").unwrap_or(0),
            cpu_ns: read_cpu_stat_usec(dir)?.saturating_mul(1000),
        })
    }
}

pub(super) struct MemoryPeaks {
    pub reported: u64,
    pub history: u64,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Usage {
    pub docker: bool,
    pub peak_mb: Option<u64>,
    pub extra_cpu_ms: u64,
    pub extra_current_mb: u64,
    pub extra_peak_mb: u64,
}

impl Usage {
    pub fn sent_peak_mb(&self, container_peak_mb: Option<u64>) -> Option<u64> {
        if self.docker {
            self.peak_mb
        } else {
            container_peak_mb
        }
    }

    pub fn memory_peaks(
        &self,
        host: u64,
        simultaneous: u64,
        in_vm: bool,
        history_host_only: bool,
    ) -> MemoryPeaks {
        let total = if in_vm {
            host
        } else {
            host.max(simultaneous).max(self.extra_peak_mb)
        };
        MemoryPeaks {
            reported: total,
            history: if history_host_only { host } else { total },
        }
    }
}

impl super::Up {
    pub(super) fn report_containers(&self, peak: Option<u64>, twin: bool, leftovers: bool) {
        if let Some(mb) = peak {
            self.send(&format!("CONTAINER_PEAK_MB {mb}"));
        }
        if twin {
            self.send("CONTAINER_CGROUP rootful-twin");
        }
        if leftovers {
            self.send("CONTAINER_LEFT_RUNNING 1");
        }
    }
}

#[derive(Default)]
struct Meter {
    locations: HashMap<String, Location>,
    last_cpu_ns: HashMap<String, u64>,
    extra_cpu_ns: u64,
    usage: Usage,
}

impl Meter {
    fn poll(&mut self, engine: &Engine, task: &str, slice: Option<&Path>) -> Option<()> {
        let ids = engine.containers(task)?;
        let mut samples = Vec::new();
        for id in ids {
            if !self.locations.contains_key(&id) {
                let Some(loc) = engine.locate(&id, slice) else {
                    continue;
                };
                self.locations.insert(id.clone(), loc);
            }
            let loc = &self.locations[&id];
            if let Some(sample) = loc.kernel().or_else(|| engine.stats(&id)) {
                samples.push((id, loc.covered, sample));
            }
        }
        self.observe(samples);
        Some(())
    }

    fn observe(&mut self, samples: Vec<(String, bool, Sample)>) {
        let mut current = 0u64;
        let mut extra = 0u64;
        for (id, covered, sample) in samples {
            current = current.saturating_add(sample.current);
            let peak = sample.peak.max(current).div_ceil(1 << 20);
            self.usage.peak_mb = Some(peak.max(self.usage.peak_mb.unwrap_or(0)));
            if !covered {
                extra = extra.saturating_add(sample.current);
                self.usage.extra_peak_mb =
                    self.usage.extra_peak_mb.max(sample.peak.div_ceil(1 << 20));
                // Constraint: a container restart resets its cumulative CPU counter under the same ID.
                let previous = self.last_cpu_ns.insert(id, sample.cpu_ns).unwrap_or(0);
                let change = sample.cpu_ns.checked_sub(previous).unwrap_or(sample.cpu_ns);
                self.extra_cpu_ns = self.extra_cpu_ns.saturating_add(change);
            }
        }
        self.usage.extra_current_mb = extra.div_ceil(1 << 20);
        self.usage.extra_peak_mb = self.usage.extra_peak_mb.max(self.usage.extra_current_mb);
        self.usage.extra_cpu_ms = self.extra_cpu_ns / 1_000_000;
    }
}

pub(super) fn want_key(docker: Option<&Docker>) -> String {
    docker.map_or_else(String::new, |d| {
        format!(
            " docker={},{}",
            d.declared.fixed_mb, d.declared.per_worker_mb
        )
    })
}

pub(super) fn finish(usage: Option<Arc<Mutex<Usage>>>) -> Usage {
    let Some(usage) = usage else {
        return Usage::default();
    };
    let sample = *usage.lock().unwrap();
    if sample.peak_mb.is_none() {
        eprintln!(
            "nicely: no Docker samples for this task, check the nicely.task label and socket"
        );
    }
    Usage {
        docker: true,
        ..sample
    }
}

#[derive(Default)]
struct DeclaredContainerMem {
    fixed_mb: usize,
    per_worker_mb: usize,
}

pub(super) struct Docker {
    engine: Engine,
    vm_budget: Option<usize>,
    declared: DeclaredContainerMem,
}

impl Docker {
    pub fn prepare(
        enabled: bool,
        history: &[history::Run],
        range: &mut Want,
        fixed: usize,
        per: usize,
    ) -> Result<(Option<Self>, usize, usize), i32> {
        if !enabled {
            return Ok((None, fixed, per));
        }
        let Some(mut docker) = Self::connect() else {
            eprintln!("nicely: --docker requires a reachable local Linux Docker Engine socket");
            return Err(super::EXIT_UNAVAILABLE);
        };
        docker.declared = DeclaredContainerMem {
            fixed_mb: fixed,
            per_worker_mb: per,
        };
        let (fixed, per) = docker.book_memory_or_pin_width(history, range, fixed, per);
        Ok((Some(docker), fixed, per))
    }

    fn connect() -> Option<Self> {
        let engine = Engine::local()?;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            if let Some(info) = engine.get("info") {
                let _ = tx.send((engine, info));
            }
        });
        let (engine, info) = rx.recv_timeout(Duration::from_secs(3)).ok()?;
        if info["OSType"] != "linux" {
            return None;
        }
        let vm_budget = if cfg!(target_os = "macos") {
            let mb = (info["MemTotal"].as_u64()? >> 20) as usize;
            let budget = crate::engine::types::container_budget_from_vm_mb(mb);
            if budget == 0 {
                return None;
            }
            Some(budget)
        } else {
            None
        };
        Some(Self {
            engine,
            vm_budget,
            declared: DeclaredContainerMem::default(),
        })
    }

    fn book_memory_or_pin_width(
        &self,
        history: &[history::Run],
        range: &mut Want,
        fixed: usize,
        per: usize,
    ) -> (usize, usize) {
        if self.vm_budget.is_none() && fixed == 0 && per == 0 {
            return (0, 0);
        }
        let runs: Vec<_> = history
            .iter()
            .filter_map(|r| {
                Some(history::Run {
                    mb: r.docker_mb?,
                    client_only: false,
                    ..*r
                })
            })
            .collect();
        let want = Want {
            mem_fixed: fixed,
            mem_per_worker: per,
            ..*range
        };
        let (sized, _) = history::size_memory(&runs, None, want, false);
        if sized.mem_fixed == 0 && sized.mem_per_worker == 0 {
            range.cpu_max = range.cpu_min;
            (self.vm_budget.unwrap_or(0), 0)
        } else {
            (sized.mem_fixed, sized.mem_per_worker)
        }
    }

    pub fn fits_vm_grant(
        &self,
        vm_grant: usize,
        oversize_if_run_alone: Option<&OversizeKind>,
    ) -> bool {
        let vm_budget_when_run_alone = match oversize_if_run_alone {
            Some(
                OversizeKind::ContainerVm { budget_mb, .. }
                | OversizeKind::Both {
                    vm_budget_mb: budget_mb,
                    ..
                },
            ) => Some(*budget_mb),
            _ => None,
        };
        self.vm_budget.is_none_or(|budget| {
            vm_grant > 0 && (vm_grant <= budget || vm_budget_when_run_alone == Some(budget))
        })
    }

    pub fn start(
        self,
        task: String,
        slice: Option<PathBuf>,
        done: Arc<AtomicBool>,
    ) -> Arc<Mutex<Usage>> {
        let usage = Arc::new(Mutex::new(Usage::default()));
        let out = usage.clone();
        std::thread::spawn(move || {
            let mut meter = Meter::default();
            while !done.load(Relaxed) {
                if meter.poll(&self.engine, &task, slice.as_deref()).is_none() {
                    meter.usage.extra_current_mb = 0;
                }
                *out.lock().unwrap() = meter.usage;
                std::thread::sleep(Duration::from_millis(200));
            }
        });
        usage
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successive_containers_keep_cpu_without_summing_disjoint_peaks_or_charging_the_slice_twice() {
        let sample = |id: &str, covered, mb: u64, peak: u64, ms: u64| {
            (
                id.to_owned(),
                covered,
                Sample {
                    current: mb << 20,
                    peak: peak << 20,
                    cpu_ns: ms * 1_000_000,
                },
            )
        };
        let mut meter = Meter::default();
        meter.observe(vec![
            sample("in-slice", true, 40, 100, 600),
            sample("other", false, 30, 80, 300),
        ]);
        assert_eq!(meter.usage.peak_mb, Some(100));
        assert_eq!(meter.usage.extra_cpu_ms, 300);
        meter.observe(vec![
            sample("other", false, 70, 80, 450),
            sample("new", false, 60, 70, 100),
        ]);
        meter.observe(vec![sample("other", false, 20, 80, 20)]);
        assert_eq!(meter.usage.peak_mb, Some(130));
        assert_eq!(meter.usage.extra_current_mb, 20);
        assert_eq!(meter.usage.extra_cpu_ms, 570);
    }

    #[test]
    fn first_vm_run_learns_at_minimum_width_then_fits_measured_widths() {
        let docker = Docker {
            engine: Engine(PathBuf::new()),
            vm_budget: Some(3000),
            declared: DeclaredContainerMem::default(),
        };
        let mut want = Want {
            cpu_min: 1,
            cpu_max: 8,
            mem_fixed: 100,
            mem_per_worker: 0,
            mem_cap: None,
        };
        let legacy = history::Run {
            container_peak_mb: Some(8000),
            ..Default::default()
        };
        let mut first = want;
        assert_eq!(
            docker.book_memory_or_pin_width(&[legacy], &mut first, 0, 0),
            (3000, 0)
        );
        assert_eq!(first.cpu_max, 1);
        let run = |w, mb| history::Run {
            workers: w,
            docker_mb: Some(mb),
            dur_ms: 1500,
            ..Default::default()
        };
        let (fixed, per) =
            docker.book_memory_or_pin_width(&[legacy, run(1, 800), run(4, 2000)], &mut want, 0, 0);
        assert_eq!(want.cpu_max, 8);
        assert_eq!(fixed + per, 1000);
        assert_eq!(fixed + per * 4, 2500);
        assert!(fixed + per * 8 > 3000);
    }

    #[test]
    fn without_a_vm_budget_or_floors_booking_leaves_the_width_alone() {
        let docker = Docker {
            engine: Engine(PathBuf::new()),
            vm_budget: None,
            declared: DeclaredContainerMem::default(),
        };
        let mut want = Want {
            cpu_min: 1,
            cpu_max: 8,
            mem_fixed: 0,
            mem_per_worker: 0,
            mem_cap: None,
        };
        assert_eq!(
            docker.book_memory_or_pin_width(&[], &mut want, 0, 0),
            (0, 0)
        );
        assert_eq!(want.cpu_max, 8);
    }

    #[test]
    fn a_separate_container_booking_never_inflates_client_history() {
        let usage = Usage {
            extra_peak_mb: 900,
            ..Default::default()
        };
        let separate = usage.memory_peaks(100, 300, false, true);
        assert_eq!(separate.history, 100);
        assert_eq!(separate.reported, 900);
        assert_eq!(usage.memory_peaks(100, 300, false, false).history, 900);
    }

    #[test]
    fn vm_grant_above_budget_fits_only_when_running_alone_in_the_same_vm() {
        let docker = Docker {
            engine: Engine(PathBuf::new()),
            vm_budget: Some(3000),
            declared: DeclaredContainerMem::default(),
        };
        let alone = |budget_mb| OversizeKind::ContainerVm {
            asked_mb: 5000,
            budget_mb,
        };
        assert!(docker.fits_vm_grant(3000, None));
        assert!(!docker.fits_vm_grant(0, None));
        assert!(!docker.fits_vm_grant(5000, None));
        assert!(docker.fits_vm_grant(5000, Some(&alone(3000))));
        assert!(!docker.fits_vm_grant(5000, Some(&alone(6000))));
    }
}
