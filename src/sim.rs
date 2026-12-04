//! A deterministic simulation of the scheduler (the real `Server`, in virtual time) on the toy
//! workload of the scheduling benchmark: each moon run of the toy asks for its tasks as their
//! dependencies finish, with the ranges its moon.yml declares. A task's wall time, CPU time and peak
//! memory at a width come from the benchmark's sweep: each tool alone, unloaded, on a 24-vCPU Linux
//! machine, median of its runs at widths 2, 4, 6, 8, 12, 16 and 24 (interpolated between them).
//! Runs learn history (duration, memory, cores) as the wrapper does. Scenarios follow the
//! benchmark's: one run; three at once; four 30 s apart; three at once beside 8 cores of outside
//! load (the pool at its governed share, 16); and the three at once again as first runs, with no
//! history, alone and beside the outside load; and first runs as a larger repository declares
//! them (ranges from 4, a dozen one-CPU setup tasks per run) beside 12 cores of outside load. A second
//! table sizes the pool with the feedback loop beside steady outside load that yields, competes, or
//! both (`scenario_fed`), under the backstop as it was up to v0.4.1 and as it is. `cargo test sim_
//! -- --nocapture` prints both tables.
use super::*;
use crate::wrapper::history;

/// Widths the sweep measured.
const WIDTHS: [usize; 7] = [2, 4, 6, 8, 12, 16, 24];

/// A tool's medians at WIDTHS: wall s, CPU s, peak MB.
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
    /// (wall s, CPU s, peak MB) at width `w`: linear between measured widths. One worker does the
    /// two-worker CPU time alone, with one worker's share of the memory above the base.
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

/// How a task behaves at a width.
#[derive(Clone, Copy)]
enum Model {
    Tool(&'static Curve),
    /// Single-threaded: wall = CPU s, peak MB.
    Single(f64, f64),
    /// `moon run sub:test sub:tsc` inside the grant: tsc on one CPU, sub:test (1..4) on the rest.
    Nest,
    /// Serial s, then parallel CPU-s spread over its workers (Amdahl): busy below its width on
    /// average, at its width in the parallel phase.
    Amdahl(f64, f64),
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
        }
    }

    /// The most cores it keeps busy at once over a window (`PEAK_WINDOW`) at width `w`. The sweep
    /// measured averages only, so a tool's is taken as its average, which caps it lower than its
    /// real bursts would.
    fn peak(self, w: usize) -> f64 {
        let (wall, cpu, _) = self.at(w);
        match self {
            Model::Amdahl(_, work) if work / w as f64 >= 1.0 => w as f64,
            _ => cpu / wall,
        }
    }
}

/// A task of the toy's moon.yml: name, model, --cpus lo..hi, --mem-per-worker, --mem, deps.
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

/// What a scenario came to: each run's finish (s from the start), and over its time the CPU-seconds
/// left idle while a waiting task's minimum fitted, and CPU-seconds used against granted (the row
/// also gives them against the pool over the makespan: the machine's utilisation).
#[derive(Debug)]
pub(crate) struct Outcome {
    pub pool: usize,
    pub finish: Vec<f64>,
    pub idle_fit: f64,
    pub used: f64,
    pub granted: f64,
    /// Under `Outside`: competing CPU-seconds the outside asked for and didn't get, and the mean pool.
    pub starved: f64,
    pub pool_mean: f64,
    pub resizes: usize,
}

/// Recorded runs per task name, as the wrapper keeps them.
pub(crate) type Histories = HashMap<&'static str, Vec<history::Run>>;

/// Runs `starts.len()` toy runs, the i-th starting at `starts[i]` s, on a 24-CPU machine with a
/// 9000 MB budget, the pool at `pool`, `--sched group` (else `easy`). Learns into `hist`. Each task
/// takes its sweep's time at its width, times a factor drawn from `rng` (runs vary).
pub(crate) fn scenario(
    starts: &[f64],
    pool: usize,
    grouped: bool,
    hist: &mut Histories,
    rng: &mut Rng,
) -> Outcome {
    scenario_of(toy(), starts, pool, grouped, hist, rng)
}

/// The toy as a larger repository declares it once most of its tasks are governed: ranges from 4
/// (`--cpus 4..N`), and a dozen one-CPU setup tasks besides (dependency installs, code
/// generation), 1.5 s each, single-threaded.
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

/// `scenario` with other tasks than the toy's.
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

/// How the backstop sizes the pool.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Arm {
    /// As up to v0.4.1: every outside core shrinks the pool, contended or not, yielding or not.
    Share,
    /// Every competing outside core shrinks the pool, contended or not; yielding ones never do.
    Subtract,
    /// As it is: competing load shrinks the pool only under contention.
    Gate,
}

/// Outside load beside the runs on a machine of `cores`: cores of competing work (at normal
/// priority), stepping to `step.1` at `step.0` s if given, and of yielding work (background
/// priority: it runs only on what everything else leaves).
#[derive(Clone, Copy)]
pub(crate) struct Outside {
    pub cores: usize,
    pub competing: f64,
    pub step: Option<(f64, f64)>,
    pub yielding: f64,
    pub arm: Arm,
}

/// `scenario_of`, the pool sized by the feedback loop once a second when `outside` is given (the
/// machine then has its cores, and `pool` is ignored). When the governed tasks' use and the
/// competing load ask for more than the cores, each gets its proportional part (the kernel's fair
/// share); yielding load gets what's left. The loop sees each second's averages, as the server's
/// CPU-time deltas do. A task's time doesn't stretch when the machine is oversubscribed: the cost
/// lands on the outside, counted as the competing CPU-seconds it didn't get (`starved`).
fn scenario_fed(
    specs: Vec<Spec>,
    starts: &[f64],
    pool: usize,
    grouped: bool,
    hist: &mut Histories,
    rng: &mut Rng,
    outside: Option<Outside>,
) -> Outcome {
    let (mut next_tick, mut starved, mut pool_s, mut resizes) = (1.0f64, 0.0, 0.0, 0);
    // This second so far: CPU-seconds of ours, competing and yielding work.
    let mut acc = (0.0f64, 0.0f64, 0.0f64);
    let cores = outside.map_or(24, |o| o.cores);
    let pool = if outside.is_some() { cores } else { pool };
    let mut s = Server::new(cores, 0);
    s.easy = true;
    s.grouped = grouped;
    s.mem_budget = 9000;
    s.os_avail_mb = || 64_000;
    if pool != cores {
        s.resize(pool);
    }
    let base = Instant::now();
    let mut peers = vec![];
    // (run, spec index) -> state; ids are run * 100 + index.
    let mut asked = std::collections::HashSet::new();
    let mut ends: HashMap<u64, f64> = HashMap::new(); // running: id -> end (s)
    let mut noise: HashMap<u64, f64> = HashMap::new(); // running: id -> its time factor
    let mut done: HashMap<u64, f64> = HashMap::new(); // finished: id -> end (s)
    let id = |r: usize, i: usize| (r * 100 + i) as u64;
    let total = starts.len() * specs.len();
    let (mut t, mut idle_fit, mut used, mut granted) = (0.0f64, 0.0, 0.0, 0.0);
    while done.len() < total {
        s.clock = Some(base + Duration::from_secs_f64(t));
        // Finished tasks give their grants back and record their history.
        let mut finished: Vec<(u64, f64)> = ends
            .iter()
            .filter(|(_, e)| **e <= t)
            .map(|(&id, &e)| (id, e))
            .collect();
        finished.sort_by_key(|&(id, _)| id);
        for (tid, end) in finished {
            let spec = &specs[tid as usize % 100];
            let g = s.tasks[&tid].grant.unwrap();
            let (wall, cpu, peak) = spec.model.at(g.cpus);
            let f = noise[&tid];
            let (wall, cpu) = (wall * f, cpu * f);
            hist.entry(spec.name).or_default().push(history::Run {
                failed: false,
                workers: g.cpus,
                mb: peak as u64,
                killed: false,
                dur_ms: (wall * 1000.0) as u64,
                cpu_ms: Some((cpu * 1000.0) as u64),
                peak_mc: Some((spec.model.peak(g.cpus) * 1000.0) as u64),
            });
            let h = hist.get_mut(spec.name).unwrap();
            if h.len() > 10 {
                h.remove(0);
            }
            s.tasks.get_mut(&tid).unwrap().done = true;
            s.end_task(tid);
            ends.remove(&tid);
            done.insert(tid, end);
        }
        // The feedback loop's sample of the second that just ended.
        if let Some(o) = outside.filter(|_| next_tick <= t) {
            let (ours, competing, yielding) = acc;
            let busy = ours + competing + yielding;
            let held = (s.pool as isize - s.free).max(0) as usize;
            let step = match o.arm {
                Arm::Share => s.ctl.step(busy - ours, 0.0, ours, held, s.pool),
                Arm::Subtract => s.ctl.step(competing, 0.0, ours, held, s.pool),
                Arm::Gate => {
                    let idle = cores as f64 - busy + yielding;
                    s.ctl.step(competing, idle, ours, held, s.pool)
                }
            };
            if let Some(p) = step {
                s.resize(p);
                resizes += 1;
            }
            pool_s += s.pool as f64;
            next_tick += 1.0;
            acc = (0.0, 0.0, 0.0);
        }
        // Runs that have started ask for every task whose dependency is done.
        for (r, &st) in starts.iter().enumerate().filter(|(_, st)| **st <= t) {
            for (i, spec) in specs.iter().enumerate() {
                let ready = spec.dep.is_none_or(|d| {
                    let j = specs.iter().position(|x| x.name == d).unwrap();
                    done.contains_key(&id(r, j))
                });
                if ready && asked.insert(id(r, i)) {
                    let _ = st;
                    want(&mut s, &mut peers, id(r, i), r, spec, hist);
                }
            }
        }
        let before = s.free;
        s.schedule_tasks();
        // Scheduling never grants CPUs it doesn't have (a shrunk pool may already owe some).
        assert!(s.free >= before.min(0), "overdrawn: {before} -> {}", s.free);
        let mut started: Vec<u64> = s
            .tasks
            .iter()
            .filter(|(id, t)| t.grant.is_some() && !ends.contains_key(id))
            .map(|(id, _)| *id)
            .collect();
        started.sort();
        for tid in started {
            let task = &s.tasks[&tid];
            if let Some(g) = task.grant {
                let spec = &specs[tid as usize % 100];
                assert!(g.cpus >= 1 && g.cpus <= s.pool, "{} got {g:?}", spec.name);
                let (wall, cpu, _) = spec.model.at(g.cpus);
                let f = rng.factor();
                noise.insert(tid, f);
                let (wall, cpu) = (wall * f, cpu * f);
                ends.insert(tid, t + wall);
                used += cpu;
                granted += wall * g.cpus as f64;
            }
        }
        assert!(s.reserved_mb() <= s.mem_budget, "memory over the budget");
        let next = ends
            .values()
            .copied()
            .chain(starts.iter().copied().filter(|&st| st > t))
            .fold(f64::MAX, f64::min);
        let next = match outside {
            Some(_) => next.min(next_tick),
            _ => next,
        };
        assert!(
            (next < f64::MAX && t < 3600.0) || done.len() == total,
            "stuck at {t:.1} s with nothing running: {:?}",
            s.waiting_tasks()
        );
        // Until then: CPUs idle while some waiting task's minimum fits them.
        let free = s.free.max(0) as usize;
        let free_mem = s.free_mem(64_000);
        let fits = s.waiting_tasks().iter().any(|w| {
            let want = s.tasks[w].want;
            let lo = want.cpu_min.min(s.pool);
            lo <= free && want.mem_fixed + lo * want.mem_per_worker <= free_mem
        });
        if fits && next < f64::MAX {
            idle_fit += free as f64 * (next - t);
        }
        // Until then the running set is fixed (`next` is never past a tick or a step).
        if let Some(o) = outside {
            let r: f64 = ends
                .keys()
                .map(|id| {
                    let (wall, cpu, _) = specs[*id as usize % 100]
                        .model
                        .at(s.tasks[id].grant.unwrap().cpus);
                    cpu / wall
                })
                .sum();
            let want = o.step.filter(|st| t >= st.0).map_or(o.competing, |st| st.1);
            let n = cores as f64;
            let fair = (n / (r + want)).min(1.0);
            let (ours, competing) = (r * fair, want * fair);
            let yielding = o.yielding.min(n - ours - competing).max(0.0);
            let dt = next - t;
            acc = (
                acc.0 + ours * dt,
                acc.1 + competing * dt,
                acc.2 + yielding * dt,
            );
            starved += (want - competing) * dt;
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
        resizes,
        pool_mean: if next_tick > 1.0 {
            pool_s / (next_tick - 1.0)
        } else {
            pool as f64
        },
    }
}

/// A request as the wrapper makes it: memory and duration from history, as the server takes it.
fn want(
    s: &mut Server,
    peers: &mut Vec<UnixStream>,
    id: u64,
    run: usize,
    spec: &Spec,
    hist: &Histories,
) {
    let h = hist.get(spec.name).map(Vec::as_slice).unwrap_or_default();
    let per_worker = spec.per > 0;
    let mut want = pool::Want {
        cpu_min: spec.lo,
        cpu_max: spec.hi,
        mem_per_worker: spec.per,
        mem_fixed: spec.fixed,
    };
    let hist_mb = history::estimate(h, want.mem_fixed, want.mem_per_worker, want.cpu_max);
    if let Some(mb) = hist_mb {
        if per_worker {
            want.mem_per_worker = mb;
        } else {
            want.mem_fixed = mb;
        }
    }
    let (a, b) = UnixStream::pair().unwrap();
    peers.push(b);
    s.seq += 1;
    let task = Task {
        want,
        rank: 1,
        class: "gate".into(),
        grant: None,
        stream: a,
        pgid: None,
        done: false,
        peak_kb: 0,
        cpu_ms: None,
        seq: s.seq,
        asked: s.now(),
        est_ms: history::duration(h),
        started: None,
        group: format!("run{run}"),
        info: TaskInfo {
            task: spec.name.into(),
            run: format!("run{run}"),
            hist_mb,
            hist_cores: history::cores(h),
            hist_cap: history::cap(h),
            model: history::model(h),
            ..Default::default()
        },
        blocked: None,
        rec: Default::default(),
    };
    s.tasks.insert(id, task);
    s.join_group(id);
}

/// xorshift64*: a seeded source of variation, so every run of the simulation is the same.
pub(crate) struct Rng(u64);

impl Rng {
    /// A run's time factor, uniform in [0.9, 1.1]: the spread of repeated runs in the sweep.
    fn factor(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let u = (self.0.wrapping_mul(0x2545F4914F6CDD1D) >> 11) as f64 / (1u64 << 53) as f64;
        0.9 + 0.2 * u
    }
}

/// The benchmark's scenarios, after two single runs to learn history (its warm-ups), in order,
/// sharing history as one machine would; `--sched group`, else `easy`. One seed's variation.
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
    // First runs: no task has a duration, so none can backfill on time.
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

/// Seeds the table's medians are over.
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
    // The benchmark's finding, kept: run order finishes runs sooner on average than EASY alone.
    for (&(grouped, name), group) in means.iter().filter(|((g, _), _)| *g) {
        let easy = means[&(!grouped, name)];
        assert!(
            *group <= easy,
            "{name}: group's mean {group:.1} s, easy's {easy:.1} s"
        );
    }
}

/// The widths a 2..8 suite runs at on an 8-CPU machine, run after run, learning as it goes: each
/// run behaves as its model says, alone, or (`true`) beside a 6-CPU task, so it starts at 2.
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
            let mut s = Server::new(8, 0);
            (s.easy, s.grouped, s.mem_budget) = (true, true, 9000);
            s.os_avail_mb = || 64_000;
            let mut peers = vec![];
            if narrow {
                want(&mut s, &mut peers, 1, 0, &blocker, &hist);
                s.schedule_tasks();
            }
            want(&mut s, &mut peers, 2, 1, &spec, &hist);
            s.schedule_tasks();
            let w = s.tasks[&2].grant.expect("started").cpus;
            let (wall, cpu, _) = model.at(w);
            hist.entry("suite").or_default().push(history::Run {
                failed: false,
                workers: w,
                mb: 100,
                killed: false,
                dur_ms: (wall * 1000.0) as u64,
                cpu_ms: Some((cpu * 1000.0) as u64),
                peak_mc: Some((model.peak(w) * 1000.0) as u64),
            });
            let h = hist.get_mut("suite").unwrap();
            if h.len() > 10 {
                h.remove(0);
            }
            w
        })
        .collect()
}

/// 3 s serial, 20 CPU-s parallel: 1.8 cores on average at 2, but all 8 in its parallel phase.
const SUITE: Model = Model::Amdahl(3., 20.);

#[test]
fn sim_a_suite_with_serial_phases_started_narrow_gets_its_width_back() {
    let runs: Vec<_> = (0..6).map(|i| (SUITE, i == 0)).collect();
    assert_eq!(widths_over_runs(&runs), [2, 8, 8, 8, 8, 8]);
}

#[test]
fn sim_a_streak_of_no_op_runs_never_holds_a_full_run_narrow() {
    // Ten no-op builds (0.3 s on one core) leave only themselves in the history; the next real
    // one starts at its minimum, shows it uses more, and the one after has its width back.
    let noop = Model::Amdahl(0.3, 0.);
    let runs: Vec<_> = (0..10)
        .map(|_| (noop, false))
        .chain([(SUITE, false); 2])
        .collect();
    assert_eq!(widths_over_runs(&runs)[10..], [2, 8]);
}

/// `n` rigid jobs of `width` CPUs that keep every worker busy for `secs`, all ready at once.
fn backlog(names: &'static [&'static str], width: usize, secs: f64) -> Vec<Spec> {
    names
        .iter()
        .map(|&name| Spec {
            name,
            model: Model::Amdahl(0., secs * width as f64),
            lo: width,
            hi: width,
            per: 0,
            fixed: 0,
            dep: None,
        })
        .collect()
}

const TWENTY: [&str; 20] = [
    "j:a", "j:b", "j:c", "j:d", "j:e", "j:f", "j:g", "j:h", "j:i", "j:j", "j:k", "j:l", "j:m",
    "j:n", "j:o", "j:p", "j:q", "j:r", "j:s", "j:t",
];

/// Beside outside load, under one backstop `arm`, one seed's variation:
/// - on 24 cores, three toy runs at once (warmed history) beside yielding, competing or mixed
///   load, and three as a larger repository declares them (ranges from 4, setup tasks);
/// - on 14 cores beside 5 competing cores: twenty 1-CPU jobs of 2 minutes arrive at 60 s, and the
///   outside steps to 8 cores at 90 s (a demand step after grants are out);
/// - on 14 cores beside 5 steady competing cores: a backlog of ten 6-CPU jobs of a minute each.
fn outside_scenarios(arm: Arm, seed: u64) -> Vec<(&'static str, Outcome)> {
    let mut hist = Histories::new();
    let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    for _ in 0..2 {
        scenario(&[0.0], 24, true, &mut hist, &mut rng);
    }
    let out = |cores, competing, step, yielding| {
        Some(Outside {
            cores,
            competing,
            step,
            yielding,
            arm,
        })
    };
    let mut v = vec![];
    for (name, o) in [
        ("ii, 8 yielding", out(24, 0.0, None, 8.0)),
        ("ii, 8 competing", out(24, 8.0, None, 0.0)),
        ("ii, 4 comp + 8 yield", out(24, 4.0, None, 8.0)),
        ("ii, 20 competing", out(24, 20.0, None, 0.0)),
    ] {
        let mut h = hist.clone();
        let o = scenario_fed(toy(), &[0.0; 3], 0, true, &mut h, &mut rng, o);
        v.push((name, o));
    }
    let mut h = Histories::new();
    let o = out(24, 6.0, None, 6.0);
    let o = scenario_fed(with_setup(), &[0.0; 3], 0, true, &mut h, &mut rng, o);
    v.push(("vii, 6 comp + 6 yield", o));
    let o = out(14, 5.0, Some((90.0, 8.0)), 0.0);
    let jobs = backlog(&TWENTY, 1, 120.0);
    let o = scenario_fed(jobs, &[60.0], 0, true, &mut Histories::new(), &mut rng, o);
    v.push(("14: 5 -> 8 comp, 20x1", o));
    let o = out(14, 5.0, None, 0.0);
    let jobs = backlog(&TWENTY[..10], 6, 60.0);
    let o = scenario_fed(jobs, &[30.0], 0, true, &mut Histories::new(), &mut rng, o);
    v.push(("14: 5 comp, 10x6 queue", o));
    v
}

#[test]
fn sim_outside_load_costs_governed_work_only_under_contention() {
    let arms = [Arm::Share, Arm::Subtract, Arm::Gate];
    let runs: Vec<Vec<_>> = arms
        .iter()
        .map(|&arm| {
            (1..=SEEDS)
                .map(|seed| outside_scenarios(arm, seed))
                .collect()
        })
        .collect();
    println!(
        "--sched group --feedback       {:>7} {:>7} {:>7} {:>6} {:>8} {:>7}   (medians of {SEEDS} seeds)",
        "last s", "first s", "mean s", "pool", "starved", "resizes"
    );
    let col = |arm: usize, i: usize, f: &dyn Fn(&Outcome) -> f64| {
        median(
            runs[arm]
                .iter()
                .map(|b: &Vec<(&str, Outcome)>| f(&b[i].1))
                .collect(),
        )
    };
    let mean = |o: &Outcome| o.finish.iter().sum::<f64>() / o.finish.len() as f64;
    let (share, subtract, gate) = (0, 1, 2);
    for (i, (name, _)) in runs[0][0].iter().enumerate() {
        for (arm, label) in [(share, "v0.4.1"), (subtract, "subtr"), (gate, "gate")] {
            println!(
                "{name:<23} {label:<6} {:>7.1} {:>7.1} {:>7.1} {:>6.1} {:>8.0} {:>7.0}",
                col(arm, i, &|o| o.finish.iter().copied().fold(0.0, f64::max)),
                col(arm, i, &|o| o
                    .finish
                    .iter()
                    .copied()
                    .fold(f64::MAX, f64::min)),
                col(arm, i, &mean),
                col(arm, i, &|o| o.pool_mean),
                col(arm, i, &|o| o.starved),
                col(arm, i, &|o| o.resizes as f64),
            );
        }
    }
    // Yielding load costs governed work nothing: the pool stays the whole machine.
    assert_eq!(col(gate, 0, &|o| o.pool_mean), 24.0);
    assert!(col(gate, 0, &mean) < col(share, 0, &mean));
    for (i, (name, _)) in runs[0][0].iter().enumerate() {
        // Competing outside work gets as much CPU as when every competing core shrinks the pool
        // (within a CPU-second over a run), and governed runs finish no later than under v0.4.1.
        let starved = |arm| col(arm, i, &|o| o.starved);
        assert!(
            starved(gate) <= starved(subtract) + 1.0,
            "{name}: starved {} > {}",
            starved(gate),
            starved(subtract)
        );
        assert!(col(gate, i, &mean) <= col(share, i, &mean), "{name}");
    }
    // Under steady demand the pool settles: no more resizes than when competing load always counts.
    let resizes = |arm| col(arm, 6, &|o| o.resizes as f64);
    assert!(resizes(gate) <= resizes(subtract), "{}", resizes(gate));
}
