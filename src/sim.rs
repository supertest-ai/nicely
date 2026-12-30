use crate::engine::types::{ConnId, EngineConfig, PriorityClass, SchedMode, TaskId};
use crate::engine::wire::{ClientFrame, MachineSample, WantFrame, WireKind, WirePacket};
use crate::engine::world::PendingOp;
use crate::engine::{EngineState, step_batch};
use crate::pool::{self, ChargeRule};
use crate::wrapper::history;
use std::collections::HashMap;

const WIDTHS: [usize; 7] = [2, 4, 6, 8, 12, 16, 24];

struct Curve {
    wall: [f64; 7],
    cpu: [f64; 7],
    peak: [f64; 7],
}

const VT: Curve = Curve {
    wall: [24.6, 16.9, 15.4, 13.9, 12.6, 13.3, 12.5],
    cpu: [48.1, 47.9, 48.0, 48.1, 48.7, 49.7, 50.6],
    peak: [553., 969., 1391., 1786., 2607., 3406., 4216.],
};
const NINJA: Curve = Curve {
    wall: [20.3, 10.7, 8.8, 8.8, 8.8, 8.8, 8.8],
    cpu: [40.1; 7],
    peak: [4., 5., 6., 8., 9., 11., 14.],
};
const PW: Curve = Curve {
    wall: [23.7, 17.2, 16.2, 16.7, 18.2, 20.8, 26.4],
    cpu: [56.1, 61.0, 68.3, 74.7, 85.7, 99.7, 127.8],
    peak: [664., 1104., 1490., 1923., 2713., 3543., 5075.],
};
const BUNDLE: Curve = Curve {
    wall: [6.3, 3.5, 3.0, 3.0, 3.0, 3.0, 3.0],
    cpu: [12.2, 12.3, 12.4, 12.5, 12.7, 13.1, 13.8],
    peak: [434., 455., 474., 495., 539., 577., 661.],
};
const PY: Curve = Curve {
    wall: [13.5, 8.6, 8.1, 7.8, 9.8, 14.2, 27.3],
    cpu: [25.8, 27.1, 29.1, 30.6, 35.1, 41.6, 62.8],
    peak: [95., 142., 197., 237., 331., 425., 614.],
};
const SUB: Curve = Curve {
    wall: [7.4, 5.9, 4.3, 4.3, 4.4, 4.4, 4.4],
    cpu: [14.3, 14.4, 14.4, 14.3, 14.3, 14.4, 14.4],
    peak: [546., 970., 1373., 1381., 1400., 1380., 1372.],
};
const MAKE: Curve = Curve {
    wall: [10.2, 5.6, 4.8, 4.8, 4.8, 4.8, 4.8],
    cpu: [20.1; 7],
    peak: [4., 4., 6., 7., 8., 10., 12.],
};

impl Curve {
    fn at(&self, w: usize) -> (f64, f64, f64) {
        if w <= 1 {
            let per = (self.peak[1] - self.peak[0]) / 2.0;
            return (self.cpu[0], self.cpu[0], self.peak[0] - per);
        }
        let i = WIDTHS.iter().rposition(|&x| x <= w).unwrap().min(5);
        let f = (w.min(24) - WIDTHS[i]) as f64 / (WIDTHS[i + 1] - WIDTHS[i]) as f64;
        let lerp = |v: &[f64; 7]| v[i] + f * (v[i + 1] - v[i]);
        (lerp(&self.wall), lerp(&self.cpu), lerp(&self.peak))
    }
}

#[derive(Clone, Copy)]
enum Model {
    Tool(&'static Curve),
    Single(f64, f64),
    Nest,
    Amdahl(f64, f64),
    Burst(f64, f64, f64),
}

impl Model {
    fn at(self, w: usize) -> (f64, f64, f64) {
        match self {
            Model::Tool(c) => c.at(w),
            Model::Single(s, mb) => (s, s, mb),
            Model::Nest => {
                let (wall, cpu, peak) = SUB.at(w.saturating_sub(1).clamp(1, 4));
                (wall.max(1.6), cpu + 1.6, peak + 613.)
            }
            Model::Amdahl(serial, work) => (serial + work / w as f64, serial + work, 100.),
            Model::Burst(quiet, frac, busy) => {
                (quiet + busy, w as f64 * (frac * quiet + busy), 100.)
            }
        }
    }

    fn rate(self, w: usize, t: f64, began: f64, f: f64) -> f64 {
        match self {
            Model::Burst(quiet, frac, _) if t < began + quiet * f => frac * w as f64,
            Model::Burst(..) => w as f64,
            _ => {
                let (wall, cpu, _) = self.at(w);
                cpu / wall
            }
        }
    }

    // Constraint: the sweep these models come from measured averages only, so a tool's peak is
    // taken as its average, below its real bursts.
    fn peak_cores(self, w: usize) -> f64 {
        let (wall, cpu, _) = self.at(w);
        match self {
            Model::Amdahl(_, work) if work / w as f64 >= 1.0 => w as f64,
            Model::Burst(..) => w as f64,
            _ => cpu / wall,
        }
    }
}

struct Spec {
    name: &'static str,
    model: Model,
    lo: usize,
    hi: usize,
    per: usize,
    fixed: usize,
    dep: Option<&'static str>,
}

fn toy() -> Vec<Spec> {
    let t = |name, model, lo, hi, per, fixed, dep| Spec {
        name,
        model,
        lo,
        hi,
        per,
        fixed,
        dep,
    };
    vec![
        t("e2e:build", Model::Single(0.5, 97.), 1, 1, 0, 300, None),
        t("e2e:e2e", Model::Tool(&PW), 2, 8, 500, 0, Some("e2e:build")),
        t("unit:test", Model::Tool(&VT), 2, 8, 300, 0, None),
        t("py:test", Model::Tool(&PY), 2, 8, 100, 0, None),
        t("native:ninja", Model::Tool(&NINJA), 2, 8, 0, 0, None),
        t("native:make", Model::Tool(&MAKE), 2, 8, 0, 0, None),
        t("bundle:build", Model::Tool(&BUNDLE), 2, 8, 0, 600, None),
        t("types:tsc-a", Model::Single(2.8, 613.), 1, 1, 0, 800, None),
        t("types:tsc-b", Model::Single(2.8, 613.), 1, 1, 0, 800, None),
        t("types:lint", Model::Single(2.8, 613.), 1, 1, 0, 800, None),
        t("nest:run", Model::Nest, 2, 6, 0, 3072, None),
    ]
}

#[derive(Debug)]
pub(crate) struct Outcome {
    pub pool: usize,
    pub finish: Vec<f64>,
    pub idle_fit: f64,
    pub used: f64,
    pub granted: f64,
    pub starved: f64,
    pub pool_mean: f64,
    pub resizes: usize,
}

#[derive(Clone, Copy)]
struct Outside {
    cores: usize,
    competing: f64,
    step: Option<(f64, f64, f64)>,
    yielding: f64,
    arm: Arm,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Arm {
    Share,
    Subtract,
}

pub(crate) type Histories = HashMap<&'static str, Vec<history::Run>>;

pub(crate) fn scenario(
    starts: &[f64],
    pool: usize,
    grouped: bool,
    hist: &mut Histories,
    rng: &mut Rng,
) -> Outcome {
    scenario_of(toy(), starts, pool, grouped, hist, rng)
}

fn with_setup() -> Vec<Spec> {
    const NAMES: [&str; 12] = [
        "s:a", "s:b", "s:c", "s:d", "s:e", "s:f", "s:g", "s:h", "s:i", "s:j", "s:k", "s:l",
    ];
    let mut v = toy();
    for s in v.iter_mut().filter(|s| s.hi > s.lo) {
        s.lo = 4;
    }
    v.extend(NAMES.map(|name| Spec {
        name,
        model: Model::Single(1.5, 50.),
        lo: 1,
        hi: 1,
        per: 0,
        fixed: 100,
        dep: None,
    }));
    v
}

fn scenario_of(
    specs: Vec<Spec>,
    starts: &[f64],
    pool: usize,
    grouped: bool,
    hist: &mut Histories,
    rng: &mut Rng,
) -> Outcome {
    scenario_fed(specs, starts, pool, grouped, hist, rng, None)
}

fn scenario_fed(
    specs: Vec<Spec>,
    starts: &[f64],
    pool: usize,
    grouped: bool,
    hist: &mut Histories,
    rng: &mut Rng,
    outside: Option<Outside>,
) -> Outcome {
    let cores = outside.map_or(24, |o| o.cores);
    let mut cfg = EngineConfig::new(cores, 9_000);
    cfg.feedback = outside.is_some();
    cfg.sched = if grouped {
        SchedMode::Group
    } else {
        SchedMode::Easy
    };
    cfg.charge_rule = ChargeRule::V0Whole;
    cfg.reserve = 0;
    cfg.idle_exit_s = 0;
    let mut s = EngineState::new(cfg, 1_700_000_000_000);
    s.world.machine.mem_avail_mb = 64_000;
    if pool != cores {
        s.world.pool_cpus = pool;
    }
    let mut seq = 0u64;
    let mut batch_id = 0u64;
    let mut asked = std::collections::HashSet::new();
    let mut key_to_task: HashMap<u64, (ConnId, TaskId)> = HashMap::new();
    let mut ends: HashMap<u64, f64> = HashMap::new();
    let mut noise: HashMap<u64, f64> = HashMap::new();
    let mut done: HashMap<u64, f64> = HashMap::new();
    let mut began: HashMap<u64, f64> = HashMap::new();
    let (mut next_tick, mut starved, mut pool_s, mut resizes) = (1.0f64, 0.0, 0.0, 0);
    let mut acc = (0.0f64, 0.0f64, 0.0f64);
    let id = |r: usize, i: usize| (r * 100 + i) as u64;
    let total = starts.len() * specs.len();
    let (mut t, mut idle_fit, mut used, mut granted) = (0.0f64, 0.0, 0.0, 0.0);
    while done.len() < total {
        let mono_ms = (t * 1000.0).round() as u64;
        let wall_ms = 1_700_000_000_000 + mono_ms;
        batch_id += 1;
        let mut batch: Vec<WirePacket> = Vec::new();

        let mut finished: Vec<(u64, f64)> = ends
            .iter()
            .filter(|(_, e)| **e <= t)
            .map(|(&id, &e)| (id, e))
            .collect();
        finished.sort_by_key(|&(id, _)| id);
        for (sim_id, end) in finished {
            let spec = &specs[sim_id as usize % 100];
            let (conn, tid) = key_to_task[&sim_id];
            let g = s.world.tasks[&tid].grant.unwrap();
            let (wall, cpu, peak) = spec.model.at(g.cpus);
            let f = noise[&sim_id];
            let (wall, cpu) = (wall * f, cpu * f);
            hist.entry(spec.name).or_default().push(history::Run {
                failed: false,
                unmeasured: false,
                client_only: false,
                workers: g.cpus,
                mb: peak as u64,
                killed: false,
                dur_ms: (wall * 1000.0) as u64,
                cpu_ms: Some((cpu * 1000.0) as u64),
                peak_mc: Some((spec.model.peak_cores(g.cpus) * 1000.0) as u64),
                ..Default::default()
            });
            let h = hist.get_mut(spec.name).unwrap();
            if h.len() > 10 {
                h.remove(0);
            }
            seq += 1;
            batch.push(WirePacket {
                seq,
                batch_id,
                mono_ms,
                wall_ms,
                kind: WireKind::Frame {
                    conn,
                    frame: ClientFrame::Done,
                },
            });
            seq += 1;
            batch.push(WirePacket {
                seq,
                batch_id,
                mono_ms,
                wall_ms,
                kind: WireKind::ConnClosed { conn },
            });
            ends.remove(&sim_id);
            done.insert(sim_id, end);
        }
        let mut newly_asked = Vec::new();
        for (r, &st) in starts.iter().enumerate().filter(|(_, st)| **st <= t) {
            for (i, spec) in specs.iter().enumerate() {
                let ready = spec.dep.is_none_or(|d| {
                    let j = specs.iter().position(|x| x.name == d).unwrap();
                    done.contains_key(&id(r, j))
                });
                if ready && asked.insert(id(r, i)) {
                    let _ = st;
                    let sim_id = id(r, i);
                    let conn = ConnId(sim_id + 1);
                    let want_frame = build_want_frame(r, spec, hist);
                    seq += 1;
                    batch.push(WirePacket {
                        seq,
                        batch_id,
                        mono_ms,
                        wall_ms,
                        kind: WireKind::ConnOpened {
                            conn,
                            peer: None,
                            user: None,
                        },
                    });
                    seq += 1;
                    batch.push(WirePacket {
                        seq,
                        batch_id,
                        mono_ms,
                        wall_ms,
                        kind: WireKind::Frame {
                            conn,
                            frame: ClientFrame::Want(Box::new(want_frame)),
                        },
                    });
                    newly_asked.push((sim_id, conn));
                }
            }
        }
        while let Some(o) = outside.filter(|_| next_tick <= t) {
            let before = s.world.pool_cpus;
            let (ours, comp, y) = acc;
            let op = s.world.alloc_op();
            s.world
                .pending_ops
                .insert(op, PendingOp::SampleMachine { roots: vec![] });
            seq += 1;
            batch.push(WirePacket {
                seq,
                batch_id,
                mono_ms,
                wall_ms,
                kind: WireKind::Sampled {
                    op,
                    sample: Box::new(MachineSample {
                        dt_ms: 1_000,
                        busy_mc: ((ours + comp + y) * 1000.0).round() as u64,
                        ours_mc: (ours * 1000.0).round() as u64,
                        yielding_mc: if o.arm == Arm::Subtract {
                            (y * 1000.0).round() as u64
                        } else {
                            0
                        },
                        per_root: vec![],
                        mem_avail_mb: 64_000,
                        mem_ceiling_mb: None,
                        container_vm_mem_mb: None,
                        daemon_mem_mb: None,
                        daemon_anon_mb: None,
                        swap_used_bytes: None,
                        swap_in_bytes_per_sec: None,
                        swap_out_bytes_per_sec: None,
                        mem_pressure: false,
                        pressure_label: "normal".into(),
                        load1: ours + comp + y,
                        psi_cpu_pct: None,
                        run_liveness: vec![],
                        slice_mem_supported: false,
                    }),
                },
            });
            let pkt = batch.pop().unwrap();
            let mut d = crate::engine::world::WorldDelta::default();
            let facts = crate::engine::session::project_wire(
                &mut s.sessions,
                &pkt,
                &s.world.config.version.clone(),
                s.world.config.protocol,
                s.world.config.pid,
            );
            for f in facts {
                s.world.apply_fact(f, &mut d);
            }
            resizes += (s.world.pool_cpus != before) as usize;
            pool_s += s.world.pool_cpus as f64;
            next_tick += 1.0;
            acc = (0.0, 0.0, 0.0);
        }

        let before_free = s.world.free_mc();
        if !batch.is_empty() {
            step_batch(&mut s, &batch);
        }
        for (sim_id, conn) in newly_asked {
            if let Some(crate::engine::session::ConnRole::Task(tid)) = s.sessions.role_of(conn) {
                key_to_task.insert(sim_id, (conn, tid));
            }
        }
        assert!(
            s.world.free_mc() >= before_free.min(0),
            "overdrawn: {before_free} -> {}",
            s.world.free_mc()
        );
        let mut started: Vec<u64> = key_to_task
            .iter()
            .filter_map(|(&sim_id, &(_, tid))| {
                let task = s.world.tasks.get(&tid)?;
                (task.grant.is_some() && !ends.contains_key(&sim_id)).then_some(sim_id)
            })
            .collect();
        started.sort();
        for sim_id in started {
            let (_, tid) = key_to_task[&sim_id];
            let task = &s.world.tasks[&tid];
            if let Some(g) = task.grant {
                let spec = &specs[sim_id as usize % 100];
                assert!(
                    g.cpus >= 1 && g.cpus <= s.world.pool_cpus,
                    "{} got {g:?}",
                    spec.name
                );
                let (wall, cpu, _) = spec.model.at(g.cpus);
                let f = rng.factor();
                noise.insert(sim_id, f);
                let (wall, cpu) = (wall * f, cpu * f);
                ends.insert(sim_id, t + wall);
                began.insert(sim_id, t);
                used += cpu;
                granted += wall * g.cpus as f64;
            }
        }
        assert!(
            s.world.reserved_mem_mb() <= s.world.config.mem_budget_mb,
            "memory over the budget"
        );
        let bursts = ends
            .keys()
            .filter_map(|id| match specs[*id as usize % 100].model {
                Model::Burst(quiet, ..) => Some(began[id] + quiet * noise[id]),
                _ => None,
            });
        let next = ends
            .values()
            .copied()
            .chain(starts.iter().copied())
            .chain(outside.and_then(|o| o.step).map(|(at, ..)| at))
            .chain(outside.map(|_| next_tick))
            .chain(bursts)
            .filter(|&x| x > t)
            .fold(f64::MAX, f64::min);
        assert!(
            t < 3600.0,
            "still running at {t:.1} s: {:?}",
            crate::engine::schedule::unified_queue(&s.world)
        );
        assert!(
            next < f64::MAX || done.len() == total,
            "stuck at {t:.1} s with nothing running: {:?}",
            crate::engine::schedule::unified_queue(&s.world)
        );
        let free = (s.world.free_mc().max(0) / 1000) as usize;
        let free_mem = s.world.free_mem_mb();
        let fits = crate::engine::schedule::unified_queue(&s.world)
            .iter()
            .any(|&q| match q {
                crate::engine::types::QueueId::Task(tid) => {
                    let want = s.world.tasks[&tid].want.want;
                    let lo = want.cpu_min.min(s.world.pool_cpus);
                    lo <= free && pool::mem_for(&want, lo) <= free_mem
                }
                _ => false,
            });
        if fits && next < f64::MAX {
            idle_fit += free as f64 * (next - t);
        }
        if let Some(o) = outside {
            let dt = next - t;
            let ours: f64 = ends
                .keys()
                .map(|sim_id| {
                    let (_, tid) = key_to_task[sim_id];
                    let w = s.world.tasks[&tid].grant.unwrap().cpus;
                    specs[*sim_id as usize % 100]
                        .model
                        .rate(w, t, began[sim_id], noise[sim_id])
                })
                .sum();
            let (want, yielding) = match o.step {
                Some((at, c, y)) if t >= at => (c, y),
                _ => (o.competing, o.yielding),
            };
            let n = o.cores as f64;
            let fair = (n / (ours + want)).min(1.0);
            let y = yielding.min(n - (ours + want) * fair).max(0.0);
            acc.0 += ours * fair * dt;
            acc.1 += want * fair * dt;
            acc.2 += y * dt;
            starved += want * (1.0 - fair) * dt;
        }
        t = next;
    }
    let finish = (0..starts.len())
        .map(|r| {
            (0..specs.len())
                .map(|i| done[&id(r, i)])
                .fold(0.0, f64::max)
        })
        .collect();
    Outcome {
        pool,
        finish,
        idle_fit,
        used,
        granted,
        starved,
        pool_mean: pool_s / (next_tick - 1.0).max(1.0),
        resizes,
    }
}

fn build_want_frame(run: usize, spec: &Spec, hist: &Histories) -> WantFrame {
    let h = hist.get(spec.name).map(Vec::as_slice).unwrap_or_default();
    let declared = pool::Want {
        cpu_min: spec.lo,
        cpu_max: spec.hi,
        mem_per_worker: spec.per,
        mem_fixed: spec.fixed,
        mem_cap: None,
    };
    let (want, hist_mb) = crate::wrapper::sized(declared, h, false);
    let hist_peak_mc = h
        .iter()
        .filter(|r| !r.failed && !r.killed)
        .filter_map(|r| r.peak_mc)
        .max();
    WantFrame {
        want,
        class: PriorityClass::Gate,
        est_ms: history::duration(h),
        group: format!("run{run}"),
        task: spec.name.into(),
        run: format!("run{run}"),
        thread: None,
        task_id: None,
        tags: Default::default(),
        repo: None,
        pid: None,
        enforce: None,
        hist_mb,
        hist_cores: history::cores(h),
        hist_cap: history::cap(h),
        hist_peak_mc,
        model: history::model(h),
        wait_updates: false,
        container_mem_mb: 0,
        container_mem_per_worker_mb: 0,
        unmeasured: false,
        share: None,
        docker_declared: None,
        unscoped: false,
        arrived_ms: None,
    }
}

pub(crate) struct Rng(u64);

impl Rng {
    fn factor(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let u = (self.0.wrapping_mul(0x2545F4914F6CDD1D) >> 11) as f64 / (1u64 << 53) as f64;
        0.9 + 0.2 * u
    }
}

pub(crate) fn benchmark(grouped: bool, seed: u64) -> Vec<(&'static str, Outcome)> {
    let mut hist = Histories::new();
    let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    let mut run = |starts: &[f64], pool| scenario(starts, pool, grouped, &mut hist, &mut rng);
    for _ in 0..2 {
        run(&[0.0], 24);
    }
    let mut v = vec![
        ("i: one run", run(&[0.0], 24)),
        ("ii: three at once", run(&[0.0; 3], 24)),
        ("iii: four, 30 s apart", run(&[0.0, 30.0, 60.0, 90.0], 24)),
        ("iv: three, outside 8", run(&[0.0; 3], 16)),
    ];
    let mut first = |pool| scenario(&[0.0; 3], pool, grouped, &mut Histories::new(), &mut rng);
    v.push(("v: three, first runs", first(24)));
    v.push(("vi: v, outside 8", first(16)));
    let o = scenario_of(
        with_setup(),
        &[0.0; 3],
        12,
        grouped,
        &mut Histories::new(),
        &mut rng,
    );
    v.push(("vii: 4.., setup, out 12", o));
    v
}

const SEEDS: u64 = 21;

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

#[test]
fn sim_the_benchmark_scenarios_finish_every_task_within_the_machine() {
    let mut means = HashMap::new();
    for grouped in [true, false] {
        let seeds: Vec<_> = (1..=SEEDS).map(|seed| benchmark(grouped, seed)).collect();
        println!(
            "--sched {:<15} {:>7} {:>7} {:>7} {:>11} {:>9} {:>6}   (medians of {SEEDS} seeds)",
            if grouped { "group" } else { "easy" },
            "last s",
            "first s",
            "mean s",
            "idle-fit s",
            "used/grant",
            "util"
        );
        for (i, (name, _)) in seeds[0].iter().enumerate() {
            let col =
                |f: &dyn Fn(&Outcome) -> f64| median(seeds.iter().map(|b| f(&b[i].1)).collect());
            let n = seeds[0][i].1.finish.len() as f64;
            let last = col(&|o| o.finish.iter().copied().fold(0.0, f64::max));
            println!(
                "{name:<22} {last:>7.1} {:>7.1} {:>7.1} {:>11.0} {:>9.2} {:>6.2}",
                col(&|o| o.finish.iter().copied().fold(f64::MAX, f64::min)),
                col(&|o| o.finish.iter().sum::<f64>() / n),
                col(&|o| o.idle_fit),
                col(&|o| o.used / o.granted),
                col(&|o| o.used / (o.pool as f64 * o.finish.iter().copied().fold(0.0, f64::max))),
            );
            for b in &seeds {
                let o = &b[i].1;
                assert!(o.finish.iter().all(|f| f.is_finite() && *f > 0.0), "{o:?}");
            }
            means.insert((grouped, *name), col(&|o| o.finish.iter().sum::<f64>() / n));
        }
    }
    for (&(grouped, name), group) in means.iter().filter(|((g, _), _)| *g) {
        let easy = means[&(!grouped, name)];
        assert!(
            *group <= easy,
            "{name}: group's mean {group:.1} s, easy's {easy:.1} s"
        );
    }
}

fn widths_over_runs(runs: &[(Model, bool)]) -> Vec<usize> {
    let blocker = Spec {
        name: "blocker",
        model: Model::Single(100., 1.),
        lo: 6,
        hi: 6,
        per: 0,
        fixed: 0,
        dep: None,
    };
    let mut hist = Histories::new();
    runs.iter()
        .map(|&(model, narrow)| {
            let spec = Spec {
                name: "suite",
                model,
                lo: 2,
                hi: 8,
                per: 0,
                fixed: 0,
                dep: None,
            };
            let mut cfg = EngineConfig::new(8, 9_000);
            cfg.sched = SchedMode::Group;
            cfg.charge_rule = ChargeRule::V0Whole;
            cfg.reserve = 0;
            cfg.idle_exit_s = 0;
            let mut s = EngineState::new(cfg, 1_700_000_000_000);
            s.world.machine.mem_avail_mb = 64_000;
            let mut seq = 0u64;
            if narrow {
                let wf = build_want_frame(0, &blocker, &hist);
                seq += 1;
                let p1 = WirePacket {
                    seq,
                    batch_id: 1,
                    mono_ms: 0,
                    wall_ms: 1_700_000_000_000,
                    kind: WireKind::ConnOpened {
                        conn: ConnId(1),
                        peer: None,
                        user: None,
                    },
                };
                seq += 1;
                let p2 = WirePacket {
                    seq,
                    batch_id: 1,
                    mono_ms: 0,
                    wall_ms: 1_700_000_000_000,
                    kind: WireKind::Frame {
                        conn: ConnId(1),
                        frame: ClientFrame::Want(Box::new(wf)),
                    },
                };
                step_batch(&mut s, &[p1, p2]);
            }
            let wf = build_want_frame(1, &spec, &hist);
            seq += 1;
            let p1 = WirePacket {
                seq,
                batch_id: 2,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::ConnOpened {
                    conn: ConnId(2),
                    peer: None,
                    user: None,
                },
            };
            seq += 1;
            let p2 = WirePacket {
                seq,
                batch_id: 2,
                mono_ms: 0,
                wall_ms: 1_700_000_000_000,
                kind: WireKind::Frame {
                    conn: ConnId(2),
                    frame: ClientFrame::Want(Box::new(wf)),
                },
            };
            step_batch(&mut s, &[p1, p2]);
            let Some(crate::engine::session::ConnRole::Task(tid)) = s.sessions.role_of(ConnId(2))
            else {
                panic!("task not bound");
            };
            let w = s.world.tasks[&tid].grant.expect("started").cpus;
            let (wall, cpu, _) = model.at(w);
            hist.entry("suite").or_default().push(history::Run {
                failed: false,
                unmeasured: false,
                client_only: false,
                workers: w,
                mb: 100,
                killed: false,
                dur_ms: (wall * 1000.0) as u64,
                cpu_ms: Some((cpu * 1000.0) as u64),
                peak_mc: Some((model.peak_cores(w) * 1000.0) as u64),
                ..Default::default()
            });
            let h = hist.get_mut("suite").unwrap();
            if h.len() > 10 {
                h.remove(0);
            }
            w
        })
        .collect()
}

const SUITE: Model = Model::Amdahl(3., 20.);

#[test]
fn sim_a_suite_with_serial_phases_started_narrow_gets_its_width_back() {
    let runs: Vec<_> = (0..6).map(|i| (SUITE, i == 0)).collect();
    assert_eq!(widths_over_runs(&runs), [2, 8, 8, 8, 8, 8]);
}

#[test]
fn sim_a_streak_of_no_op_runs_never_holds_a_full_run_narrow() {
    let noop = Model::Amdahl(0.3, 0.);
    let runs: Vec<_> = (0..10)
        .map(|_| (noop, false))
        .chain([(SUITE, false); 2])
        .collect();
    assert_eq!(widths_over_runs(&runs)[10..], [2, 8]);
}

const TWENTY: [&str; 20] = [
    "j:a", "j:b", "j:c", "j:d", "j:e", "j:f", "j:g", "j:h", "j:i", "j:j", "j:k", "j:l", "j:m",
    "j:n", "j:o", "j:p", "j:q", "j:r", "j:s", "j:t",
];

fn jobs(names: &[&'static str], width: usize, model: Model) -> Vec<Spec> {
    names
        .iter()
        .map(|&name| Spec {
            name,
            model,
            lo: width,
            hi: width,
            per: 0,
            fixed: 100,
            dep: None,
        })
        .collect()
}

fn backlog(names: &[&'static str], width: usize, secs: f64) -> Vec<Spec> {
    jobs(names, width, Model::Amdahl(0., secs * width as f64))
}

type Case = (&'static str, Vec<Spec>, Vec<f64>, Outside, bool);

const COSTLY: [&str; 2] = ["14: 6 yield, +6 comp", "14: 6 yield -> comp"];

fn outside_scenarios(seed: u64, arm: Arm, quiet: bool) -> Vec<(&'static str, Outcome)> {
    let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    let mut hist = Histories::new();
    for _ in 0..2 {
        scenario(&[0.0], 24, true, &mut hist, &mut rng);
    }
    let out = |cores, competing, yielding| Outside {
        cores,
        competing,
        step: None,
        yielding,
        arm,
    };
    let step = |o: Outside, at, after| Outside {
        step: Some((at, after, o.yielding)),
        ..o
    };
    let shift = |o: Outside, at, competing, yielding| Outside {
        step: Some((at, competing, yielding)),
        ..o
    };
    let cases: Vec<Case> = vec![
        (
            "ii, 8 yielding",
            toy(),
            vec![0.0; 3],
            out(24, 0.0, 8.0),
            true,
        ),
        (
            "ii, 8 competing",
            toy(),
            vec![0.0; 3],
            out(24, 8.0, 0.0),
            true,
        ),
        (
            "ii, 4 comp + 8 yield",
            toy(),
            vec![0.0; 3],
            out(24, 4.0, 8.0),
            true,
        ),
        (
            "ii, 20 competing",
            toy(),
            vec![0.0; 3],
            out(24, 20.0, 0.0),
            true,
        ),
        (
            "vii, 6 comp + 6 yield",
            with_setup(),
            vec![0.0; 3],
            out(24, 6.0, 6.0),
            false,
        ),
        (
            "14: 5->8 comp, 20x1",
            backlog(&TWENTY, 1, 120.0),
            vec![60.0],
            step(out(14, 5.0, 0.0), 90.0, 8.0),
            false,
        ),
        (
            "14: 5 comp, 10x6 queue",
            backlog(&TWENTY[..10], 6, 60.0),
            vec![30.0],
            out(14, 5.0, 0.0),
            false,
        ),
        (
            "14: 3->9 comp, bursts",
            jobs(&TWENTY[..10], 3, Model::Burst(20.0, 0.3, 20.0)),
            vec![30.0],
            step(out(14, 3.0, 0.0), 50.0, 9.0),
            false,
        ),
        (
            COSTLY[0],
            backlog(&TWENTY, 1, 120.0),
            vec![30.0],
            shift(out(14, 0.0, 6.0), 90.0, 6.0, 6.0),
            false,
        ),
        (
            COSTLY[1],
            backlog(&TWENTY, 1, 120.0),
            vec![30.0],
            shift(out(14, 0.0, 6.0), 90.0, 6.0, 0.0),
            false,
        ),
    ];
    cases
        .into_iter()
        .map(|(name, specs, starts, mut o, warm)| {
            if quiet {
                o.yielding = 0.0;
                o.step = o.step.map(|(at, c, _)| (at, c, 0.0));
            }
            let mut h = if warm { hist.clone() } else { Histories::new() };
            let r = scenario_fed(specs, &starts, o.cores, true, &mut h, &mut rng, Some(o));
            (name, r)
        })
        .collect()
}

#[test]
fn sim_discounting_yielding_outside_load_costs_competing_work_what_a_quiet_machine_would() {
    let seeds: u64 = 3;
    let runs = |arm, quiet| -> Vec<_> {
        (1..=seeds)
            .map(|seed| outside_scenarios(seed, arm, quiet))
            .collect()
    };
    let (share, sub) = (runs(Arm::Share, false), runs(Arm::Subtract, false));
    let quiet = runs(Arm::Share, true);
    println!(
        "{:<24} {:<7} {:>7} {:>7} {:>7} {:>6} {:>8} {:>7}   (medians of {seeds} seeds)",
        "outside", "fed", "last s", "first s", "mean s", "pool", "starved", "resizes"
    );
    for (i, (name, _)) in share[0].iter().enumerate() {
        for (fed, seeds) in [("v0.4.1", &share), ("(b)", &sub)] {
            let col =
                |f: &dyn Fn(&Outcome) -> f64| median(seeds.iter().map(|b| f(&b[i].1)).collect());
            let n = seeds[0][i].1.finish.len() as f64;
            println!(
                "{name:<24} {fed:<7} {:>7.1} {:>7.1} {:>7.1} {:>6.1} {:>8.1} {:>7.0}",
                col(&|o| o.finish.iter().copied().fold(0.0, f64::max)),
                col(&|o| o.finish.iter().copied().fold(f64::MAX, f64::min)),
                col(&|o| o.finish.iter().sum::<f64>() / n),
                col(&|o| o.pool_mean),
                col(&|o| o.starved),
                col(&|o| o.resizes as f64),
            );
        }
        for ((a, b), q) in share.iter().zip(&sub).zip(&quiet) {
            let (v041, b, q) = (&a[i].1, &b[i].1, &q[i].1);
            assert!(
                (b.starved - q.starved).abs() < 1e-6 && b.finish == q.finish,
                "{name}: (b) starved {:.1} CPU-s, v0.4.1 without background work {:.1}",
                b.starved,
                q.starved
            );
            if COSTLY.contains(name) {
                continue;
            }
            assert!(
                b.starved <= v041.starved + 1.0,
                "{name}: (b) starved {:.1} CPU-s, v0.4.1 {:.1}",
                b.starved,
                v041.starved
            );
            if *name == "ii, 8 yielding" {
                assert_eq!((b.pool_mean, b.resizes), (24.0, 0), "{name}");
            }
        }
    }
}

#[test]
fn sim_a_burst_is_busy_from_the_time_it_was_scheduled_at() {
    let (began, f) = (13.436, 1.0695);
    let m = Model::Burst(20.0, 0.3, 20.0);
    assert_eq!(m.rate(4, began + 20.0 * f, began, f), 4.0);
    assert!(m.rate(4, began, began, f) < 2.0);
}

#[test]
fn sim_v1_peak_packs_low_peak_tasks_and_ratchets_burst_debt() {
    use crate::engine::{
        self,
        effect::Effect,
        types::{OwnerId, TaskId},
        wire::{MachineSample, RootUsage},
    };

    for (rule, expected_running) in [(ChargeRule::V0Whole, 1usize), (ChargeRule::V1Peak, 4usize)] {
        let mut cfg = EngineConfig::new(1, 16_000);
        cfg.sched = SchedMode::Group;
        cfg.charge_rule = rule;
        cfg.reserve = 0;
        cfg.feedback = false;
        cfg.idle_exit_s = 0;
        let mut st = EngineState::new(cfg, 1_700_000_000_000);
        st.world.machine.mem_avail_mb = 16_000;
        let mut seq = 0u64;
        let mut granted = Vec::new();
        for id in 1..=5u64 {
            let conn = ConnId(id);
            seq += 1;
            let effects = engine::step_batch(
                &mut st,
                &[
                    WirePacket {
                        seq,
                        batch_id: id * 2 - 1,
                        mono_ms: 0,
                        wall_ms: 1_700_000_000_000,
                        kind: WireKind::ConnOpened {
                            conn,
                            peer: None,
                            user: None,
                        },
                    },
                    WirePacket {
                        seq: seq + 1,
                        batch_id: id * 2 - 1,
                        mono_ms: 0,
                        wall_ms: 1_700_000_000_000,
                        kind: WireKind::Frame {
                            conn,
                            frame: ClientFrame::Want(Box::new(WantFrame {
                                want: pool::Want {
                                    cpu_min: 1,
                                    cpu_max: 1,
                                    mem_per_worker: 100,
                                    mem_fixed: 0,
                                    mem_cap: None,
                                },
                                class: PriorityClass::Gate,
                                est_ms: 10_000,
                                group: format!("r{id}"),
                                task: format!("quiet-{id}"),
                                run: format!("r{id}"),
                                thread: None,
                                task_id: None,
                                tags: Default::default(),
                                repo: None,
                                pid: None,
                                enforce: None,
                                hist_mb: None,
                                hist_cores: Some(0.25),
                                hist_cap: None,
                                hist_peak_mc: Some(250),
                                model: Vec::new(),
                                wait_updates: false,
                                container_mem_mb: 0,
                                container_mem_per_worker_mb: 0,
                                unmeasured: false,
                                share: None,
                                docker_declared: None,
                                unscoped: false,
                                arrived_ms: None,
                            })),
                        },
                    },
                ],
            );
            seq += 1;
            for effect in effects {
                if let Effect::Send {
                    conn,
                    frame: crate::engine::wire::ServerFrame::GrantTask { cpus, .. },
                } = effect
                {
                    assert_eq!(cpus, 1, "the caller still receives one worker");
                    granted.push(conn);
                }
            }
        }
        let expected: Vec<_> = (1..=expected_running as u64).map(ConnId).collect();
        assert_eq!(granted, expected, "rule={rule:?}");
    }

    let mut cfg = EngineConfig::new(4, 16_000);
    cfg.sched = SchedMode::Group;
    cfg.charge_rule = ChargeRule::V1Peak;
    cfg.reserve = 0;
    cfg.feedback = false;
    cfg.idle_exit_s = 0;
    let mut st = EngineState::new(cfg, 1_700_000_000_000);
    st.world.machine.mem_avail_mb = 16_000;
    let mut seq = 0u64;
    let mut bid = 0u64;
    let add_bursty = |st: &mut EngineState, seq: &mut u64, bid: &mut u64, id: u64, mono_ms: u64| {
        let conn = ConnId(id);
        *bid += 1;
        *seq += 1;
        let p1 = WirePacket {
            seq: *seq,
            batch_id: *bid,
            mono_ms,
            wall_ms: 1_700_000_000_000 + mono_ms,
            kind: WireKind::ConnOpened {
                conn,
                peer: None,
                user: None,
            },
        };
        *seq += 1;
        let p2 = WirePacket {
            seq: *seq,
            batch_id: *bid,
            mono_ms,
            wall_ms: 1_700_000_000_000 + mono_ms,
            kind: WireKind::Frame {
                conn,
                frame: ClientFrame::Want(Box::new(WantFrame {
                    want: pool::Want {
                        cpu_min: 4,
                        cpu_max: 4,
                        mem_per_worker: 0,
                        mem_fixed: 0,
                        mem_cap: None,
                    },
                    class: PriorityClass::Gate,
                    est_ms: 10_000,
                    group: format!("g{id}"),
                    task: format!("b{id}"),
                    run: format!("g{id}"),
                    thread: None,
                    task_id: None,
                    tags: Default::default(),
                    repo: None,
                    pid: None,
                    enforce: None,
                    hist_mb: None,
                    hist_cores: Some(0.5),
                    hist_cap: None,
                    hist_peak_mc: Some(500),
                    model: Vec::new(),
                    wait_updates: false,
                    container_mem_mb: 0,
                    container_mem_per_worker_mb: 0,
                    unmeasured: false,
                    share: None,
                    docker_declared: None,
                    unscoped: false,
                    arrived_ms: None,
                })),
            },
        };
        let _ = engine::step_batch(st, &[p1, p2]);
        st.world.check_invariants().unwrap();
    };
    add_bursty(&mut st, &mut seq, &mut bid, 1, 0);
    add_bursty(&mut st, &mut seq, &mut bid, 2, 0);
    assert_eq!(st.world.total_root_charge_mc(), 1000);

    bid += 1;
    seq += 1;
    let effs = engine::step_batch(
        &mut st,
        &[WirePacket {
            seq,
            batch_id: bid,
            mono_ms: 1000,
            wall_ms: 1_700_000_001_000,
            kind: WireKind::Tick,
        }],
    );
    let sample_op = effs
        .iter()
        .find_map(|e| match e {
            Effect::SampleMachine { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    bid += 1;
    seq += 1;
    let _ = engine::step_batch(
        &mut st,
        &[WirePacket {
            seq,
            batch_id: bid,
            mono_ms: 1000,
            wall_ms: 1_700_000_001_000,
            kind: WireKind::Sampled {
                op: sample_op,
                sample: Box::new(MachineSample {
                    dt_ms: 1000,
                    busy_mc: 6000,
                    ours_mc: 6000,
                    yielding_mc: 0,
                    per_root: vec![
                        RootUsage {
                            id: OwnerId::Task(TaskId(1)),
                            cpu_ms: 3000,
                            rss_kb: 0,
                            slice_nonreclaimable_kb: None,
                            overlaps_surviving_root: false,
                        },
                        RootUsage {
                            id: OwnerId::Task(TaskId(2)),
                            cpu_ms: 3000,
                            rss_kb: 0,
                            slice_nonreclaimable_kb: None,
                            overlaps_surviving_root: false,
                        },
                    ],
                    mem_avail_mb: 16_000,
                    mem_ceiling_mb: None,
                    container_vm_mem_mb: None,
                    daemon_mem_mb: None,
                    daemon_anon_mb: None,
                    swap_used_bytes: None,
                    swap_in_bytes_per_sec: None,
                    swap_out_bytes_per_sec: None,
                    mem_pressure: false,
                    pressure_label: "normal".into(),
                    load1: 6.0,
                    psi_cpu_pct: None,
                    run_liveness: Vec::new(),
                    slice_mem_supported: false,
                }),
            },
        }],
    );
    st.world.check_invariants().unwrap();
    assert_eq!(st.world.total_root_charge_mc(), 6000);
    assert_eq!(st.world.debt_mc, 2000, "overflow above pool becomes debt");

    add_bursty(&mut st, &mut seq, &mut bid, 3, 1000);
    assert!(
        st.world.tasks[&TaskId(3)].grant.is_none(),
        "must not admit while in burst debt"
    );

    bid += 1;
    seq += 1;
    let _ = engine::step_batch(
        &mut st,
        &[
            WirePacket {
                seq,
                batch_id: bid,
                mono_ms: 2000,
                wall_ms: 1_700_000_002_000,
                kind: WireKind::Frame {
                    conn: ConnId(1),
                    frame: ClientFrame::Done,
                },
            },
            WirePacket {
                seq: seq + 1,
                batch_id: bid,
                mono_ms: 2000,
                wall_ms: 1_700_000_002_000,
                kind: WireKind::ConnClosed { conn: ConnId(1) },
            },
        ],
    );
    st.world.check_invariants().unwrap();
    assert_eq!(st.world.debt_mc, 0, "debt repaid on release");
    assert!(
        st.world.tasks[&TaskId(3)].grant.is_some(),
        "task 3 admitted once debt repaid"
    );
}
