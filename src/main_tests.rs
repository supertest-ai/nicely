use super::*;
use crate::supervise::supervise_with_waiter;
use std::fs::File;
use std::os::unix::io::AsRawFd;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use crate::engine::EngineState;
use crate::engine::effect::{Effect, EventRecord, build_snapshot};
use crate::engine::schedule::{expected_ms, project_schedule};
use crate::engine::types::{ConnId, LeaseId, PriorityClass, RunId, TaskId};
use crate::engine::wire::{
    ClientFrame, LeaveOutcome, MachineSample, ReqObservation, ServerFrame, WantFrame, WireKind,
    WirePacket, parse_model,
};
use crate::engine::world::{Ctl, PendingOp, WorldDelta};
use crate::pool::Want;
use crate::runtime::{Door, LeaveAttempt, exit_cleanup, try_leave_atomic};

pub(crate) static ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Pure in-memory engine harness (zero sockets, zero host clocks).
struct Harness {
    state: EngineState,
    seq: u64,
    batch_id: u64,
    mono_ms: u64,
    wall_ms: u64,
    effects: Vec<Effect>,
    fifo_tokens: HashMap<LeaseId, usize>,
}

impl Harness {
    fn new(sched: SchedMode, pool: usize, reserve: usize, mem_budget_mb: usize) -> Self {
        let mut cfg = EngineConfig::new(pool, mem_budget_mb);
        cfg.sched = sched;
        cfg.reserve = reserve;
        cfg.feedback = false;
        cfg.initial_mem_avail_mb = 64_000;
        cfg.idle_exit_s = 0;
        let mut state = EngineState::new(cfg, 1_000_000);
        state.world.machine.mem_avail_mb = 64_000;
        Self {
            state,
            seq: 0,
            batch_id: 0,
            mono_ms: 0,
            wall_ms: 1_000_000,
            effects: Vec::new(),
            fifo_tokens: HashMap::new(),
        }
    }

    fn advance_ms(&mut self, dt_ms: u64) {
        self.mono_ms += dt_ms;
        self.wall_ms += dt_ms;
    }

    fn step(&mut self, kind: WireKind) -> Vec<Effect> {
        self.seq += 1;
        self.batch_id += 1;
        let pkt = WirePacket {
            seq: self.seq,
            batch_id: self.batch_id,
            mono_ms: self.mono_ms,
            wall_ms: self.wall_ms,
            kind,
        };
        let effs = engine::step(&mut self.state, &pkt);
        self.effects.extend(effs.clone());
        effs
    }

    fn step_and_settle_fifos(&mut self, kind: WireKind) -> Vec<Effect> {
        let mut collected = self.step(kind);
        let mut pending = collected.clone();
        let mut guard = 0;
        while !pending.is_empty() && guard < 32 {
            guard += 1;
            let mut next = Vec::new();
            for eff in pending {
                match eff {
                    Effect::MakeFifo { op, lease, .. } => {
                        self.fifo_tokens.insert(lease, 0);
                        next.extend(self.step(WireKind::FifoMade { op, lease }));
                    }
                    Effect::PutTokens { op, lease, n } => {
                        *self.fifo_tokens.entry(lease).or_default() += n;
                        next.extend(self.step(WireKind::TokensPut { op, lease, n }));
                    }
                    Effect::TakeTokens { op, lease, max } => {
                        let avail = self.fifo_tokens.get(&lease).copied().unwrap_or(0);
                        if avail > 0 {
                            let take = avail.min(max);
                            *self.fifo_tokens.entry(lease).or_default() -= take;
                            next.extend(self.step(WireKind::TokensTaken { op, lease, n: take }));
                        }
                    }
                    Effect::RemoveFifo { op, lease, .. } => {
                        self.fifo_tokens.remove(&lease);
                        next.extend(self.step(WireKind::FifoRemoved { op, lease }));
                    }
                    _ => {}
                }
            }
            collected.extend(next.clone());
            pending = next;
        }
        collected
    }

    fn add_task(
        &mut self,
        id: u64,
        class: PriorityClass,
        want: Want,
        est_s: u64,
        group: &str,
    ) -> Vec<Effect> {
        let conn = ConnId(id);
        self.step(WireKind::ConnOpened {
            conn,
            peer: None,
            user: None,
        });
        self.step(WireKind::Frame {
            conn,
            frame: ClientFrame::Want(Box::new(WantFrame {
                want,
                class,
                est_ms: est_s * 1000,
                group: group.into(),
                task: format!("t{id}"),
                run: group.into(),
                thread: None,
                task_id: None,
                tags: Default::default(),
                repo: None,
                pid: None,
                enforce: None,
                hist_mb: None,
                hist_cores: None,
                hist_cap: None,
                hist_peak_mc: None,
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
        })
    }

    fn end_task(&mut self, id: u64, clean: bool) -> Vec<Effect> {
        let conn = ConnId(id);
        let mut out = Vec::new();
        if clean {
            out.extend(self.step_and_settle_fifos(WireKind::Frame {
                conn,
                frame: ClientFrame::Done,
            }));
        }
        out.extend(self.step_and_settle_fifos(WireKind::ConnClosed { conn }));
        out
    }

    fn add_lease(&mut self, id: u64, class: PriorityClass, want: usize) -> Vec<Effect> {
        let conn = ConnId(id);
        self.step(WireKind::ConnOpened {
            conn,
            peer: None,
            user: None,
        });
        self.step_and_settle_fifos(WireKind::Frame {
            conn,
            frame: ClientFrame::Req(ReqObservation {
                want,
                class,
                peer: None,
                peer_pgid: None,
                ancestors: Vec::new(),
                pgrp_leader_parent: None,
                mem_fixed_mb: 0,
                mem_per_worker_mb: 0,
                task: String::new(),
            }),
        })
    }

    fn feed_sample(&mut self, busy: f64, ours: f64, yielding: f64) {
        self.advance_ms(1000);
        let effs = self.step(WireKind::Tick);
        let op = effs.into_iter().find_map(|e| match e {
            Effect::SampleMachine { op, .. } => Some(op),
            _ => None,
        });
        let op = op.unwrap_or_else(|| {
            let o = self.state.world.alloc_op();
            self.state
                .world
                .pending_ops
                .insert(o, PendingOp::SampleMachine { roots: Vec::new() });
            self.state.world.last_sample_op = Some(o);
            o
        });
        self.step(WireKind::Sampled {
            op,
            sample: Box::new(MachineSample {
                dt_ms: 1000,
                busy_mc: (busy * 1000.0).round() as u64,
                ours_mc: (ours * 1000.0).round() as u64,
                yielding_mc: (yielding * 1000.0).round() as u64,
                per_root: Vec::new(),
                mem_avail_mb: self.state.world.machine.mem_avail_mb,
                mem_ceiling_mb: None,
                container_vm_mem_mb: None,
                daemon_mem_mb: None,
                daemon_anon_mb: None,
                swap_used_bytes: None,
                swap_in_bytes_per_sec: None,
                swap_out_bytes_per_sec: None,
                mem_pressure: self.state.world.machine.mem_pressure,
                pressure_label: "normal".into(),
                load1: 0.0,
                psi_cpu_pct: None,
                run_liveness: Vec::new(),
                slice_mem_supported: false,
            }),
        });
    }

    fn snapshot(&self) -> snapshot::Snapshot {
        let plan = project_schedule(&self.state.world, &WorldDelta::default());
        build_snapshot(&self.state.world, &plan)
    }

    fn running(&self, id: u64) -> bool {
        self.state
            .world
            .tasks
            .get(&TaskId(id))
            .is_some_and(|t| t.grant.is_some())
    }

    fn task_grant(&self, id: u64) -> Option<pool::Grant> {
        self.state
            .world
            .tasks
            .get(&TaskId(id))
            .and_then(|t| t.grant)
    }

    fn resize(&mut self, pool: usize) {
        self.state.world.pool_cpus = pool;
        self.state.world.sync_debt_after_involuntary();
        self.step(WireKind::Tick);
    }
}

fn rigid(cpus: usize, mem: usize) -> Want {
    Want {
        cpu_min: cpus,
        cpu_max: cpus,
        mem_per_worker: 0,
        mem_fixed: mem,
        mem_cap: None,
    }
}

fn why(snap: &snapshot::Snapshot, id: u64) -> (String, String) {
    let t = snap.queue.iter().find(|t| t.id == id).expect("queued");
    (
        t.blocked.clone().unwrap_or_default(),
        t.why.clone().unwrap_or_default(),
    )
}

// ---------------- Controller & Feedback tests ----------------

fn drive(c: &mut Ctl, pool: &mut usize, ambient: f64, n: usize) -> Vec<(usize, usize)> {
    let mut changes = vec![];
    for i in 0..n {
        if let Some(p) = c.step(ambient, *pool) {
            changes.push((i, p));
            *pool = p;
        }
    }
    changes
}

#[test]
fn outside_load_shrinks_the_pool_to_an_equal_share_and_no_further_then_it_grows_back() {
    let cfg = EngineConfig::new(14, 16_000);
    let mut c = Ctl::from_config(&cfg);
    let mut pool = 14;
    let ch = drive(&mut c, &mut pool, 5.0, 120);
    assert!(ch[0].0 + 1 >= cfg.shrink_dwell as usize, "{ch:?}");
    assert_eq!(pool, 9);
    drive(&mut c, &mut pool, 10.0, 120);
    assert_eq!(pool, 7);
    assert!(drive(&mut c, &mut pool, 20.0, 60).is_empty());
    assert_eq!(pool, 7);
    let ch = drive(&mut c, &mut pool, 0.0, 300);
    assert_eq!(pool, 14);
    assert!(ch[0].0 + 1 >= cfg.grow_dwell as usize, "{ch:?}");
}

#[test]
fn without_outside_load_the_pool_is_the_whole_machine() {
    let cfg = EngineConfig::new(24, 16_000);
    let mut c = Ctl::from_config(&cfg);
    let mut pool = 24;
    assert!(drive(&mut c, &mut pool, 0.0, 300).is_empty());
    assert_eq!((pool, c.target()), (24, 24));
}

#[test]
fn feedback_settles_under_noise() {
    let cfg = EngineConfig::new(14, 16_000);
    let mut c = Ctl::from_config(&cfg);
    let (mut pool, mut x) = (14, 1u32);
    let mut changes = vec![];
    for i in 0..2000 {
        x = x.wrapping_mul(1103515245).wrapping_add(12345);
        let noise = ((x >> 16) % 31) as f64 / 10.0 - 1.5;
        if let Some(p) = c.step(3.0 + noise, pool) {
            changes.push((i, p));
            pool = p;
        }
    }
    assert!(
        changes.len() <= 3 && changes.windows(2).all(|w| w[1].1 < w[0].1),
        "{changes:?}"
    );
    assert!((10..=12).contains(&pool), "{pool}");
}

#[test]
fn short_bursts_are_not_pressure() {
    let cfg = EngineConfig::new(14, 16_000);
    let mut c = Ctl::from_config(&cfg);
    let pool = 14;
    for i in 0..600 {
        let a = if i % 6 == 0 || i % 12 == 1 {
            100.0
        } else {
            1.0
        };
        assert_eq!(c.step(a, pool), None, "sample {i}");
    }
    assert_eq!(pool, 14);
}

#[test]
fn baseline_is_not_pressure() {
    let mut cfg = EngineConfig::new(14, 16_000);
    cfg.baseline = 2.5;
    let mut c = Ctl::from_config(&cfg);
    let mut pool = 14;
    assert!(drive(&mut c, &mut pool, 2.5, 120).is_empty());
}

#[test]
fn outside_work_that_yields_never_shrinks_the_pool() {
    for (yielding, want) in [(6.0, 14), (2.0, 10), (0.0, 8)] {
        let mut h = Harness::new(SchedMode::Group, 14, 0, 16_000);
        h.state.world.config.feedback = true;
        // 7 cores of governed work keep non-yielding utilization saturated whenever competing work
        // is present (7 + 4 = 11 >= 75% of 14), while 6 cores of pure yielding work never shrink.
        for _ in 0..120 {
            h.feed_sample(13.0, 7.0, yielding);
        }
        let band = h.state.world.config.band;
        assert!(
            (want..want + band).contains(&h.state.world.pool_cpus),
            "{yielding} yielding: {}",
            h.state.world.pool_cpus
        );
    }
}

#[test]
fn yielding_is_each_processs_background_cpu_over_the_interval() {
    let y = |v: &[(i32, u64, f64)]| -> Yields { v.iter().map(|&(p, s, c)| ((p, s), c)).collect() };
    let prev = y(&[(7, 100, 50.0), (8, 100, 10.0)]);
    let cur = y(&[(7, 100, 51.5), (8, 100, 10.0)]);
    assert_eq!(yielding_rate(&prev, &cur, 2.0), 0.75);
    let cur = y(&[(7, 100, 50.0), (8, 200, 100.0)]);
    assert_eq!(yielding_rate(&prev, &cur, 1.0), 0.0);
    let cur = y(&[(7, 100, 49.0)]);
    assert_eq!(yielding_rate(&prev, &cur, 1.0), 0.0);
}

#[test]
fn a_process_s_first_background_cpu_counts_from_a_zero_read() {
    let prev = yields_of([((7, 100), 0)], 0.25);
    let cur = yields_of([((7, 100), 4)], 0.25);
    assert_eq!(yielding_rate(&prev, &cur, 1.0), 1.0);
}

#[cfg(target_os = "macos")]
#[test]
#[ignore = "checks the host's scheduler; run with --ignored (CI does, on macOS)"]
fn a_background_qos_process_counts_as_yielding() {
    struct Reap(std::process::Child);
    impl Drop for Reap {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let burn = r#"1 while (times)[0] < 0.2; kill "STOP", $$"#;
    let child = Reap(
        Command::new("/usr/sbin/taskpolicy")
            .args(["-b", "/usr/bin/perl", "-e", burn])
            .spawn()
            .unwrap(),
    );
    let pid = child.0.id() as i32;
    let start = Instant::now();
    let mut st = 0;
    loop {
        let r = unsafe { libc::waitpid(pid, &mut st, libc::WUNTRACED | libc::WNOHANG) };
        if r == pid {
            assert!(libc::WIFSTOPPED(st), "it ended instead of stopping");
            break;
        }
        assert_eq!(r, 0, "waitpid");
        if start.elapsed() > Duration::from_secs(10) {
            println!(
                "::warning::background QoS probe inconclusive: the process didn't get 0.2 s of CPU in 10 s"
            );
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let table = proc_table();
    let yields: f64 = yield_counters(&table, &Default::default())
        .iter()
        .filter(|(k, _)| k.0 == pid)
        .map(|(_, c)| c)
        .sum();
    let cpu = table[&pid].1;
    assert!(
        cpu >= 0.2 && yields >= 0.9 * cpu,
        "cpu {cpu} yielding {yields}"
    );
}

// ---------------- Lease & Unified Queue tests ----------------

#[test]
fn issue_34_younger_lease_never_overtakes_queued_four_cpu_head_in_easy_and_group() {
    // Exact reproduction of issue #34 in BOTH --sched easy AND --sched group:
    // fixed 4-CPU pool, reserve 0, 4-CPU task running, 4-CPU task queued as head,
    // later background lease (want 1) arrives -> must NOT start before release,
    // and after holder exits, the 4-CPU head MUST start ahead of the lease!
    for sched in [SchedMode::Easy, SchedMode::Group] {
        let mut h = Harness::new(sched, 4, 0, 16_000);
        h.add_task(1, PriorityClass::Gate, rigid(4, 0), 30, "run-a");
        assert!(h.running(1), "{sched:?}: holder must run");
        h.add_task(2, PriorityClass::Gate, rigid(4, 0), 30, "run-b");
        assert!(!h.running(2), "{sched:?}: 4-CPU head waits");
        h.add_lease(3, PriorityClass::Background, 1);
        let lid = *h.state.world.leases.keys().next().unwrap();
        assert!(
            !h.state.world.leases[&lid].is_active(),
            "{sched:?}: younger background lease must NOT start while 4-CPU head waits"
        );
        h.end_task(1, true);
        assert!(
            h.running(2),
            "{sched:?}: 4-CPU head must start ahead of younger lease when holder exits"
        );
        assert!(
            !h.state.world.leases[&lid].is_active(),
            "{sched:?}: lease must wait until 4-CPU head frees capacity"
        );
        h.end_task(2, true);
        // Settle FIFO creation for the now-admitted lease.
        let _ = h.step_and_settle_fifos(WireKind::Tick);
        assert!(
            h.state.world.leases[&lid].is_active(),
            "{sched:?}: lease starts once 4-CPU head finishes"
        );
    }
}

#[test]
fn interactive_borrows_within_reserve_and_releases_repay_first() {
    for reserve in [0, 1, 2] {
        let mut h = Harness::new(SchedMode::Fifo, 4, reserve, 16_000);
        h.add_lease(1, PriorityClass::Background, 4);
        assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 4000);
        assert_eq!(h.state.world.free_mc(), 0);
        // Client workers acquire all 3 explicit tokens from lease 1's FIFO.
        *h.fifo_tokens.get_mut(&LeaseId(1)).unwrap() = 0;

        h.add_lease(2, PriorityClass::Interactive, 2);
        h.add_lease(3, PriorityClass::Interactive, 2);
        if reserve == 0 {
            assert!(!h.state.world.leases[&LeaseId(2)].is_active());
            assert!(!h.state.world.leases[&LeaseId(3)].is_active());
            continue;
        }
        assert!(h.state.world.leases[&LeaseId(2)].is_active());
        assert!(!h.state.world.leases[&LeaseId(3)].is_active());
        assert_eq!(
            h.state.world.leases[&LeaseId(2)].root_charge_mc,
            (reserve as u64) * 1000
        );
        assert_eq!(h.state.world.free_mc(), -((reserve as i64) * 1000));

        // Lease 1 returns 1 token to its FIFO; armed taker collects it -> repays debt, then
        // lease 3 can borrow within reserve!
        let armed_op = h.state.world.leases[&LeaseId(1)].taker_armed.unwrap();
        h.step_and_settle_fifos(WireKind::TokensTaken {
            op: armed_op,
            lease: LeaseId(1),
            n: 1,
        });
        assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 3000);
        assert!(h.state.world.leases[&LeaseId(3)].is_active());
        assert_eq!(h.state.world.free_mc(), -((reserve as i64) * 1000));
    }
}

#[test]
fn shrinking_takes_back_only_free_tokens_and_counts_the_rest_as_debt() {
    let mut h = Harness::new(SchedMode::Fifo, 8, 0, 16_000);
    h.add_lease(1, PriorityClass::Gate, 8);
    assert_eq!(h.fifo_tokens[&LeaseId(1)], 7);
    // 5 explicit tokens busy with workers, 2 free in FIFO.
    *h.fifo_tokens.get_mut(&LeaseId(1)).unwrap() = 2;
    h.state.world.pool_cpus = 4;
    h.state.world.sync_debt_after_involuntary();
    h.step_and_settle_fifos(WireKind::Tick);
    assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 6000);
    assert_eq!(h.state.world.free_mc(), -2000);
    // 2 more tokens released back into FIFO -> armed taker reclaims them -> debt 0.
    let op = h.state.world.leases[&LeaseId(1)].taker_armed.unwrap();
    h.step_and_settle_fifos(WireKind::TokensTaken {
        op,
        lease: LeaseId(1),
        n: 2,
    });
    assert_eq!(h.state.world.leases[&LeaseId(1)].root_charge_mc, 4000);
    assert_eq!(h.state.world.free_mc(), 0);
}

// ---------------- Memory pressure & Policy tests ----------------

#[test]
fn under_memory_pressure_new_grants_get_no_memory() {
    let mut h = Harness::new(SchedMode::Fifo, 8, 0, 4000);
    h.add_task(1, PriorityClass::Gate, rigid(1, 500), 10, "");
    assert!(h.running(1));
    h.state.world.machine.mem_pressure = true;
    h.add_task(2, PriorityClass::Gate, rigid(1, 500), 10, "");
    h.add_task(3, PriorityClass::Gate, rigid(1, 0), 10, "");
    assert!(!h.running(2));
    h.end_task(2, true);
    assert!(h.running(3));
}

#[test]
fn easy_lets_any_task_use_what_the_head_will_not_need() {
    let mut h = Harness::new(SchedMode::Easy, 6, 0, 10_000);
    h.add_task(1, PriorityClass::Gate, rigid(4, 0), 10, "");
    h.add_task(2, PriorityClass::Gate, rigid(3, 0), 30, "");
    h.add_task(3, PriorityClass::Gate, rigid(2, 0), 0, "");
    assert!(!h.running(2) && h.running(3));
}

#[test]
fn easy_counts_memory_in_the_reservation() {
    let mut h = Harness::new(SchedMode::Easy, 8, 0, 1000);
    h.add_task(1, PriorityClass::Gate, rigid(1, 800), 10, "");
    h.add_task(2, PriorityClass::Gate, rigid(1, 500), 30, "");
    h.add_task(3, PriorityClass::Gate, rigid(1, 100), 0, "");
    h.add_task(4, PriorityClass::Gate, rigid(1, 200), 60, "");
    assert!(!h.running(2) && h.running(3) && !h.running(4));
}

#[test]
fn easy_does_not_starve_a_whole_machine_task_under_a_stream_of_small_ones() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 10_000);
    h.add_task(1, PriorityClass::Gate, rigid(1, 0), 3, "");
    h.add_task(2, PriorityClass::Gate, rigid(4, 0), 30, "");
    for id in 3..13 {
        h.add_task(id, PriorityClass::Gate, rigid(1, 0), 10, "");
    }
    assert!((2..13).all(|id| !h.running(id)));
    h.end_task(1, true);
    assert!(h.running(2) && (3..13).all(|id| !h.running(id)));
}

#[test]
fn easy_respects_priority_classes() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 10_000);
    // Submit in same batch so interactive wins over background!
    h.step(WireKind::ConnOpened {
        conn: ConnId(1),
        peer: None,
        user: None,
    });
    h.step(WireKind::ConnOpened {
        conn: ConnId(2),
        peer: None,
        user: None,
    });
    h.batch_id += 1;
    let b = vec![
        WirePacket {
            seq: 3,
            batch_id: h.batch_id,
            mono_ms: 0,
            wall_ms: h.wall_ms,
            kind: WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Want(Box::new(WantFrame {
                    want: rigid(4, 0),
                    class: PriorityClass::Background,
                    est_ms: 30_000,
                    group: String::new(),
                    task: "bg".into(),
                    run: String::new(),
                    thread: None,
                    task_id: None,
                    tags: Default::default(),
                    repo: None,
                    pid: None,
                    enforce: None,
                    hist_mb: None,
                    hist_cores: None,
                    hist_cap: None,
                    hist_peak_mc: None,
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
        WirePacket {
            seq: 4,
            batch_id: h.batch_id,
            mono_ms: 0,
            wall_ms: h.wall_ms,
            kind: WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::Want(Box::new(WantFrame {
                    want: rigid(2, 0),
                    class: PriorityClass::Interactive,
                    est_ms: 30_000,
                    group: String::new(),
                    task: "int".into(),
                    run: String::new(),
                    thread: None,
                    task_id: None,
                    tags: Default::default(),
                    repo: None,
                    pid: None,
                    enforce: None,
                    hist_mb: None,
                    hist_cores: None,
                    hist_cap: None,
                    hist_peak_mc: None,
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
    ];
    engine::step_batch(&mut h.state, &b);
    assert!(h.running(2) && !h.running(1));
}

#[test]
fn easy_clamps_an_oversized_request_so_it_can_run_alone() {
    let mut h = Harness::new(SchedMode::Easy, 8, 0, 1000);
    h.add_task(1, PriorityClass::Gate, rigid(64, 5000), 30, "");
    assert_eq!(h.task_grant(1), Some(pool::Grant { cpus: 8, mem: 1000 }));
}

#[test]
fn fifo_clamps_minimums_and_interactive_reserve() {
    // Wider than pool waits until machine empty, then clamps to pool.
    let mut h = Harness::new(SchedMode::Fifo, 4, 0, 16_000);
    h.add_task(1, PriorityClass::Gate, rigid(1, 0), 30, "");
    h.add_task(
        2,
        PriorityClass::Gate,
        Want {
            cpu_min: 6,
            cpu_max: 8,
            mem_per_worker: 0,
            mem_fixed: 0,
            mem_cap: None,
        },
        30,
        "",
    );
    assert!(!h.running(2));
    h.end_task(1, true);
    assert_eq!(h.task_grant(2), Some(pool::Grant { cpus: 4, mem: 0 }));

    // Memory clamp to budget.
    let mut h = Harness::new(SchedMode::Fifo, 8, 0, 1000);
    h.add_task(
        1,
        PriorityClass::Gate,
        Want {
            cpu_min: 2,
            cpu_max: 4,
            mem_per_worker: 600,
            mem_fixed: 0,
            mem_cap: None,
        },
        30,
        "",
    );
    assert_eq!(h.task_grant(1), Some(pool::Grant { cpus: 2, mem: 1000 }));

    // Interactive reserve used before clamping.
    let mut h = Harness::new(SchedMode::Fifo, 8, 2, 16_000);
    h.add_task(
        1,
        PriorityClass::Interactive,
        Want {
            cpu_min: 9,
            cpu_max: 9,
            mem_per_worker: 100,
            mem_fixed: 0,
            mem_cap: None,
        },
        30,
        "",
    );
    assert_eq!(h.task_grant(1), Some(pool::Grant { cpus: 9, mem: 900 }));
    h.end_task(1, true);
    h.add_task(
        2,
        PriorityClass::Interactive,
        Want {
            cpu_min: 12,
            cpu_max: 12,
            mem_per_worker: 100,
            mem_fixed: 0,
            mem_cap: None,
        },
        30,
        "",
    );
    assert_eq!(
        h.task_grant(2),
        Some(pool::Grant {
            cpus: 10,
            mem: 1000
        })
    );
}

#[test]
fn group_ordering_and_backfill_protect_oldest_run() {
    let mut h = Harness::new(SchedMode::Group, 8, 0, 10_000);
    h.add_task(1, PriorityClass::Gate, rigid(4, 0), 10, "A"); // TaskId(1)
    h.add_task(2, PriorityClass::Gate, rigid(8, 0), 60, "A"); // TaskId(2): A's big task
    for id in 3..7 {
        h.add_task(id, PriorityClass::Gate, rigid(1, 0), 30, "B"); // TaskId(3..7)
    }
    assert!((2..7).all(|id| !h.running(id)));
    h.end_task(1, true);
    assert!(h.running(2) && (3..7).all(|id| !h.running(id)));
}

#[test]
fn under_sustained_outside_load_the_oldest_runs_big_task_starts_at_half_the_cores() {
    let mut h = Harness::new(SchedMode::Group, 14, 0, 16_000);
    h.state.world.config.feedback = true;
    for _ in 0..120 {
        h.feed_sample(20.0, 0.0, 0.0);
    }
    assert_eq!(h.state.world.pool_cpus, 7);
    h.add_task(1, PriorityClass::Gate, rigid(12, 0), 60, "A");
    for id in 2..5 {
        h.add_task(id, PriorityClass::Gate, rigid(2, 0), 30, "B");
    }
    assert_eq!(h.task_grant(1).map(|g| g.cpus), Some(7));
    assert!((2..5).all(|id| !h.running(id)));
    for _ in 0..300 {
        h.feed_sample(0.0, 0.0, 0.0);
    }
    assert_eq!(h.state.world.pool_cpus, 14);
    assert!((2..5).all(|id| h.running(id)));
}

#[test]
fn the_snapshot_reports_outside_load_and_the_governed_share() {
    let mut h = Harness::new(SchedMode::Group, 14, 0, 16_000);
    h.state.world.config.feedback = true;
    for _ in 0..120 {
        h.feed_sample(14.0, 0.0, 3.0);
    }
    let snap = h.snapshot();
    assert_eq!(snap.pool, 7);
    assert!((snap.outside - 14.0).abs() < 0.5, "{}", snap.outside);
    assert!(
        (snap.competing() - 11.0).abs() < 0.5,
        "{}",
        snap.competing()
    );
    let b = snapshot::brief(&snap);
    assert!(
        b.contains("competing load 11 cores, governed share 7"),
        "{b}"
    );
}

#[test]
fn the_brief_status_lists_each_users_tasks_under_their_own_run_of_a_shared_group() {
    let run = |uid, label: &str| snapshot::RunView {
        group: "g".into(),
        uid,
        label: label.into(),
        running: 1,
        ..Default::default()
    };
    let task = |uid, name: &str| snapshot::TaskView {
        group: "g".into(),
        uid,
        task: name.into(),
        ..Default::default()
    };
    let snap = snapshot::Snapshot {
        runs: vec![run(Some(1001), "alice-run"), run(Some(1002), "bob-run")],
        running: vec![task(Some(1001), "alice-task"), task(Some(1002), "bob-task")],
        ..Default::default()
    };
    let b = snapshot::brief(&snap);
    let (alice, bob) = b.split_once("run bob-run").expect(&b);
    assert!(
        alice.contains("alice-task") && !alice.contains("bob-task"),
        "{b}"
    );
    assert!(
        bob.contains("bob-task") && !bob.contains("alice-task"),
        "{b}"
    );
}

#[test]
fn the_snapshot_says_why_each_task_waits_and_when_the_head_is_reserved() {
    let mut h = Harness::new(SchedMode::Easy, 5, 0, 10_000);
    h.add_task(1, PriorityClass::Gate, rigid(3, 0), 10, "");
    h.add_task(2, PriorityClass::Gate, rigid(5, 0), 30, "");
    h.add_task(3, PriorityClass::Gate, rigid(1, 0), 5, "");
    h.add_task(4, PriorityClass::Gate, rigid(1, 0), 20, "");
    h.add_task(5, PriorityClass::Gate, rigid(1, 0), 0, "");
    let snap = h.snapshot();
    assert_eq!(snap.sched, "easy");
    assert_eq!((snap.nominal, snap.pool, snap.used), (5, 5, 4));
    let head = snap.head.clone().expect("a head");
    assert_eq!(head.id, 2);
    let r = head.reservation_in_s.expect("a reservation time");
    assert!((9.0..=10.5).contains(&r), "reservation in {r}");
    assert_eq!(why(&snap, 2).0, "cpu");
    assert_eq!(why(&snap, 4).0, "reservation");
    assert_eq!(why(&snap, 5).0, "reservation");
}

#[test]
fn waits_caused_by_the_backstops_say_so() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 10_000);
    h.add_task(1, PriorityClass::Gate, rigid(1, 0), 10, "");
    h.resize(2);
    h.add_task(2, PriorityClass::Gate, rigid(2, 0), 10, "");
    let snap = h.snapshot();
    assert_eq!((snap.nominal, snap.pool), (4, 2));
    let (b, w) = why(&snap, 2);
    assert_eq!(b, "cpu_feedback");
    assert!(w.contains("CPU feedback"), "{w}");

    let mut h = Harness::new(SchedMode::Easy, 8, 0, 10_000);
    h.add_task(1, PriorityClass::Gate, rigid(1, 500), 10, "");
    h.state.world.machine.mem_pressure = true;
    h.add_task(2, PriorityClass::Gate, rigid(1, 500), 10, "");
    let snap = h.snapshot();
    assert!(snap.mem_backstop);
    let (b, w) = why(&snap, 2);
    assert_eq!(b, "backstop");
    assert!(w.contains("memory pressure"), "{w}");
}

#[test]
fn a_task_is_expected_to_take_its_serial_time_plus_its_work_over_its_width() {
    let mut h = Harness::new(SchedMode::Group, 8, 0, 10_000);
    h.add_task(
        1,
        PriorityClass::Gate,
        Want {
            cpu_min: 2,
            cpu_max: 8,
            mem_per_worker: 100,
            mem_fixed: 0,
            mem_cap: None,
        },
        11,
        "A",
    );
    let t = h.state.world.tasks.get_mut(&TaskId(1)).unwrap();
    t.want.model = vec![(10_000, 8_000, f64::INFINITY)];
    assert_eq!(expected_ms(t, 8), Some(11_000));
    assert_eq!(expected_ms(t, 2), Some(14_000));
    t.want.hist_cap = Some(5.0);
    assert_eq!(expected_ms(t, 8), Some(12_000));
    t.want.model = vec![(10_000, 8_000, 2.0)];
    t.want.hist_cap = None;
    assert_eq!(expected_ms(t, 8), Some(14_000));
}

#[test]
fn the_machine_is_sampled_into_the_record_every_ten_seconds() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    let mut sample_ts = Vec::new();
    for t in [0u64, 5_000, 9_999, 10_000, 19_000, 20_500] {
        h.mono_ms = t;
        h.wall_ms = t;
        let op = h.state.world.alloc_op();
        h.state
            .world
            .pending_ops
            .insert(op, PendingOp::SampleMachine { roots: Vec::new() });
        h.state.world.last_sample_op = Some(op);
        let effs = h.step(WireKind::Sampled {
            op,
            sample: Box::new(MachineSample {
                dt_ms: 1000,
                busy_mc: 0,
                ours_mc: 0,
                yielding_mc: 0,
                per_root: Vec::new(),
                mem_avail_mb: 1000,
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
                run_liveness: Vec::new(),
                slice_mem_supported: false,
            }),
        });
        for e in effs {
            if let Effect::Record { record } = e
                && let EventRecord::Sample(sr) = record.as_ref()
            {
                sample_ts.push(sr.t);
            }
        }
    }
    assert_eq!(sample_ts, [0, 10_000, 20_500]);
}

#[test]
fn runs_are_recorded_when_they_start_and_when_they_finish() {
    let mut h = Harness::new(SchedMode::Easy, 8, 0, 4000);
    let effs1 = h.add_task(1, PriorityClass::Gate, rigid(1, 10), 1, "4242");
    assert!(effs1.iter().any(|e| matches!(
        e,
        Effect::Record { record } if matches!(record.as_ref(), EventRecord::RunStart(r) if r.group == "4242")
    )));
    h.end_task(1, true);
    // Report PID 4242 dead in sample liveness -> run finishes!
    h.advance_ms(1000);
    let op = h.state.world.alloc_op();
    h.state
        .world
        .pending_ops
        .insert(op, PendingOp::SampleMachine { roots: Vec::new() });
    h.state.world.last_sample_op = Some(op);
    let effs2 = h.step(WireKind::Sampled {
        op,
        sample: Box::new(MachineSample {
            dt_ms: 1000,
            busy_mc: 0,
            ours_mc: 0,
            yielding_mc: 0,
            per_root: Vec::new(),
            mem_avail_mb: 4000,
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
            run_liveness: vec![(RunId::for_task(None, "4242", TaskId(0)), false)],
            slice_mem_supported: false,
        }),
    });
    assert!(effs2.iter().any(|e| matches!(
        e,
        Effect::Record { record } if matches!(record.as_ref(), EventRecord::RunFinish(r) if r.group == "4242" && r.tasks == 1)
    )));
}

#[test]
fn an_idle_server_expires_after_its_idle_time_and_any_task_resets_it() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    h.state.world.config.idle_exit_s = 600;
    let eff0 = h.step(WireKind::Tick);
    assert!(!eff0.iter().any(|e| matches!(e, Effect::Leave { .. })));
    h.advance_ms(599_000);
    let eff1 = h.step(WireKind::Tick);
    assert!(!eff1.iter().any(|e| matches!(e, Effect::Leave { .. })));
    h.advance_ms(1_000);
    let eff2 = h.step(WireKind::Tick);
    assert!(eff2.iter().any(|e| matches!(e, Effect::Leave { .. })));
}

#[test]
fn a_supervised_server_never_idle_exits_whatever_its_idle_time() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    h.state.world.config.idle_exit_s = 600;
    h.state.world.config.supervised = true;
    for _ in 0..10 {
        let effs = h.step(WireKind::Tick);
        assert!(!effs.iter().any(|e| matches!(e, Effect::Leave { .. })));
        h.advance_ms(600_000);
    }
}

/// Asks an idle server to shut down: what it sends back, and whether it starts to leave.
fn ask_to_shut_down(h: &mut Harness) -> (Vec<ServerFrame>, bool) {
    let conn = ConnId(77);
    h.step(WireKind::ConnOpened {
        conn,
        peer: None,
        user: None,
    });
    let effs = h.step(WireKind::Frame {
        conn,
        frame: ClientFrame::ShutdownIfIdle,
    });
    let replies = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Send { conn: c, frame } if *c == conn => Some(frame.clone()),
            _ => None,
        })
        .collect();
    let leaves = effs.iter().any(|e| matches!(e, Effect::Leave { .. }));
    (replies, leaves)
}

#[test]
fn an_idle_supervised_server_refuses_shutdown_if_idle_without_saying_bye() {
    let mut unsupervised = Harness::new(SchedMode::Easy, 4, 0, 1000);
    assert!(
        ask_to_shut_down(&mut unsupervised).1,
        "an idle unsupervised server leaves"
    );

    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    h.state.world.config.supervised = true;
    let (replies, leaves) = ask_to_shut_down(&mut h);
    assert!(!leaves, "a supervised server started to leave");
    assert_eq!(replies.len(), 1, "one reply: {replies:?}");
    assert_ne!(replies[0], ServerFrame::Bye);
    assert_ne!(
        replies[0],
        ServerFrame::Busy,
        "an idle server isn't busy: the requester must be able to tell why it stays"
    );
    // It still serves.
    h.add_task(1, PriorityClass::Background, rigid(1, 0), 10, "g");
    assert!(h.running(1));
}

#[test]
fn a_supervised_server_says_so_in_its_status() {
    for supervised in [false, true] {
        let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
        h.state.world.config.supervised = supervised;
        let effs = h.step(WireKind::Tick);
        let recorded = effs.iter().find_map(|e| match e {
            Effect::Record { record } => match record.as_ref() {
                EventRecord::ServerStart(r) => Some(r.supervised.unwrap_or(false)),
                _ => None,
            },
            _ => None,
        });
        assert_eq!(recorded, Some(supervised), "server_start record");
        assert_eq!(h.snapshot().supervised, supervised);
        let http = crate::engine::effect::build_http_status(&h.state.world, "host");
        assert_eq!(http.supervised, supervised);
        let text = crate::engine::effect::format_status_text(&h.state.world);
        assert_eq!(text.contains("supervised"), supervised, "{text}");
    }
}

/// Asks the server to retire when idle on its own connection: its replies, and whether it leaves.
fn ask_to_retire(h: &mut Harness) -> (Vec<ServerFrame>, bool) {
    let conn = ConnId(78);
    h.step(WireKind::ConnOpened {
        conn,
        peer: None,
        user: None,
    });
    let effs = h.step(WireKind::Frame {
        conn,
        frame: ClientFrame::RetireWhenIdle,
    });
    let replies = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Send { conn: c, frame } if *c == conn => Some(frame.clone()),
            _ => None,
        })
        .collect();
    (replies, leaves(&effs))
}

fn leaves(effs: &[Effect]) -> bool {
    effs.iter().any(|e| matches!(e, Effect::Leave { .. }))
}

#[test]
fn a_supervised_server_asked_to_retire_leaves_exactly_when_its_work_drains() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    h.state.world.config.supervised = true;
    h.add_task(1, PriorityClass::Background, rigid(4, 0), 60, "a");
    h.add_task(2, PriorityClass::Background, rigid(4, 0), 60, "b");
    assert!(h.running(1) && !h.running(2), "task 2 waits behind task 1");

    let (replies, left) = ask_to_retire(&mut h);
    assert_eq!(replies, vec![ServerFrame::Retiring], "answered at once");
    assert!(!left, "left with work granted and waiting");
    assert!(h.snapshot().retire_requested_ms.is_some());
    assert!(
        crate::engine::effect::format_status_text(&h.state.world).contains("retire_requested_ms="),
        "status says a retire is pending"
    );

    // The server keeps governing: the waiter runs, and work arriving meanwhile is admitted.
    for _ in 0..3 {
        h.advance_ms(10_000);
        assert!(!leaves(&h.step(WireKind::Tick)), "left on a timer");
    }
    assert!(!leaves(&h.end_task(1, true)), "left with task 2 waiting");
    assert!(h.running(2), "the waiter was granted, not dropped");
    assert!(!leaves(&h.add_task(
        3,
        PriorityClass::Background,
        rigid(1, 0),
        60,
        "c"
    )));
    assert!(!leaves(&h.end_task(2, true)), "left with task 3 granted");
    assert!(
        h.running(3),
        "work arriving while a retire is pending still runs"
    );

    // A client that connected but hasn't asked yet would be dropped: wait for it too.
    let arriving = ConnId(90);
    h.step(WireKind::ConnOpened {
        conn: arriving,
        peer: None,
        user: None,
    });
    assert!(!leaves(&h.end_task(3, true)), "left with a client arriving");

    // The last client gone: the server leaves in that very step.
    assert!(
        leaves(&h.step(WireKind::ConnClosed { conn: arriving })),
        "stayed once idle"
    );
}

#[test]
fn an_idle_server_asked_to_retire_answers_then_leaves_at_once() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    h.state.world.config.supervised = true;
    let (replies, left) = ask_to_retire(&mut h);
    assert_eq!(replies, vec![ServerFrame::Retiring]);
    assert!(left, "an idle server stayed");
}

#[test]
fn a_retire_that_finds_a_client_arriving_tries_again_on_the_next_fact_not_in_a_loop() {
    let mut h = Harness::new(SchedMode::Easy, 4, 0, 1000);
    h.state.world.config.supervised = true;
    let effs = ask_to_retire(&mut h);
    assert!(effs.1);
    let op = h.state.world.leave_in_flight.expect("a leave in flight");
    let effs = h.step(WireKind::LeaveResult {
        op,
        outcome: LeaveOutcome::Busy,
    });
    assert!(!leaves(&effs), "retried on its own busy answer");
    h.advance_ms(1000);
    assert!(leaves(&h.step(WireKind::Tick)), "never tried again");
}

// ---------------- Signal & Wire Model tests ----------------

static SIGNALS: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn a_signal_as_the_command_starts_is_passed_on() {
    let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
    let t = Instant::now();
    let res = supervise(
        {
            let mut c = Command::new("sleep");
            c.arg("30");
            c
        },
        |_, _| {
            unsafe { libc::raise(libc::SIGTERM) };
        },
        |_| {},
    );
    let res = res.expect("CMD starts");
    assert_eq!((res.rc, res.cancelled), (128 + libc::SIGTERM, true));
    assert!(t.elapsed() < Duration::from_secs(20));
}

#[test]
fn a_signal_after_the_command_exits_does_not_mark_it_stopped() {
    let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
    let res = supervise(
        Command::new("true"),
        |_, _| {},
        |line| {
            if line == "DONE" {
                unsafe { libc::raise(libc::SIGTERM) };
                thread::sleep(Duration::from_millis(200));
            }
        },
    );
    let res = res.expect("CMD starts");
    assert_eq!((res.rc, res.cancelled), (0, false));
}

#[test]
fn the_server_reads_the_model_the_wrapper_sends() {
    let run = |workers, dur_ms, cpu_ms, peak_mc| wrapper::history::Run {
        workers,
        mb: 100,
        killed: false,
        failed: false,
        unmeasured: false,
        client_only: false,
        dur_ms,
        cpu_ms,
        peak_mc,
        ..Default::default()
    };
    let m = wrapper::history::model(&[
        run(8, 10_000, Some(40_000), Some(4000)),
        run(1, 3000, Some(2900), None),
        run(4, 7000, None, None),
    ]);
    assert_eq!(m.len(), 3);
    let line = format!("WANT 1 4 100 0{}", wrapper::model_key(&m));
    let v = line
        .split_whitespace()
        .find_map(|f| f.strip_prefix("model="));
    assert_eq!(parse_model(v.unwrap()), m);
}

#[test]
fn a_model_line_is_read_strictly() {
    assert_eq!(
        parse_model("10:20:2.5,0:5:1"),
        vec![(10, 20, 2.5), (0, 5, 1.0)]
    );
    assert_eq!(parse_model("0:0:0:extra"), vec![]);
    assert_eq!(parse_model("1:2:3:extra"), vec![]);
    assert_eq!(parse_model("0:0:4"), vec![]);
    assert_eq!(parse_model("1:2:NaN,1:2:inf,x:1:1,"), vec![]);
    let max = u64::MAX;
    assert_eq!(
        parse_model(&format!("{max}:{max}:2")),
        vec![(max, max, 2.0)]
    );
}

// ---------------- Runtime Door / Leave tests ----------------

fn door_dir(tag: &str) -> PathBuf {
    let d = PathBuf::from("/tmp").join(format!("nd-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn the_door_sees_a_client_whether_accepted_or_still_in_the_backlog() {
    let d = door_dir("sees");
    let door = Door::bind(&d.join("s")).unwrap();
    assert!(door.quiet());
    let c = UnixStream::connect(d.join("s")).unwrap();
    assert!(!door.quiet(), "a client in the backlog");
    let (stream, live) = door.accept().unwrap();
    assert!(!door.quiet(), "an accepted client");
    drop(live);
    assert!(door.quiet(), "its connection handled and closed");
    drop((c, stream));
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn leaving_keeps_the_socket_for_a_late_client_and_otherwise_holds_off_new_servers() {
    let d = door_dir("leave");
    let sock = d.join("s");
    let door = Door::bind(&sock).unwrap();
    let starting = File::create(sock.with_extension("start")).unwrap();
    assert_eq!(
        unsafe { libc::flock(starting.as_raw_fd(), libc::LOCK_EX) },
        0
    );
    assert!(matches!(try_leave_atomic(&sock, &door), LeaveAttempt::Busy));
    let lock_free = || {
        let t = Instant::now();
        while unsafe {
            libc::flock(
                File::create(sock.with_extension("start"))
                    .unwrap()
                    .as_raw_fd(),
                libc::LOCK_EX | libc::LOCK_NB,
            )
        } != 0
        {
            assert!(t.elapsed() < Duration::from_secs(30));
            thread::sleep(Duration::from_millis(10));
        }
    };
    drop(starting);
    lock_free();
    let c = UnixStream::connect(&sock).unwrap();
    assert!(matches!(try_leave_atomic(&sock, &door), LeaveAttempt::Busy));
    assert!(UnixStream::connect(&sock).is_ok(), "the socket is back");
    let (a, la) = door.accept().unwrap();
    let (b, lb) = door.accept().unwrap();
    drop((c, a, b, la, lb));
    let t = Instant::now();
    let held = loop {
        if let LeaveAttempt::Left(held) = try_leave_atomic(&sock, &door) {
            break held;
        }
        assert!(t.elapsed() < Duration::from_secs(30));
        thread::sleep(Duration::from_millis(10));
    };
    assert!(!sock.exists(), "socket left behind");
    let other = File::create(sock.with_extension("start")).unwrap();
    assert_ne!(
        unsafe { libc::flock(other.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0,
        "the start lock is free while the server is still leaving"
    );
    drop(held);
    let _ = std::fs::remove_dir_all(&d);
}

/// #259: a wrapper that gets `<sock>.start` and finds no socket starts a replacement, which
/// exits 75 if the old server still holds `<sock>.lock`; nothing then starts another.
#[test]
fn a_starter_that_gets_the_start_lock_never_finds_the_socket_gone_and_the_server_lock_held() {
    let d = door_dir("exit");
    let sock = d.join("s");
    let locked = |ext: &str, how: i32| {
        let f = File::create(sock.with_extension(ext)).unwrap();
        (unsafe { libc::flock(f.as_raw_fd(), how) } == 0).then_some(f)
    };
    let exit = |gone: bool| {
        let door = Door::bind(&sock).unwrap();
        if gone {
            std::fs::remove_file(&sock).unwrap();
        }
        let lock = locked("lock", libc::LOCK_EX).unwrap();
        let s = sock.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let t = thread::spawn(move || {
            exit_cleanup(&s, lock, None, false);
            drop(door);
            let _ = tx.send(());
        });
        (t, rx)
    };

    // Stopped by a signal: a starter already holds the start lock.
    let starter = locked("start", libc::LOCK_EX).unwrap();
    let (t, done) = exit(false);
    assert!(
        done.recv_timeout(Duration::from_millis(500)).is_err(),
        "the server gave up its socket while a starter held the start lock"
    );
    assert!(sock.exists());
    drop(starter);
    t.join().unwrap();

    // Its socket already gone: a starter holding the start lock may be waiting on this server.
    let starter = locked("start", libc::LOCK_EX).unwrap();
    let (t, done) = exit(true);
    assert!(
        done.recv_timeout(Duration::from_secs(30)).is_ok(),
        "a server without a socket waited on the start lock"
    );
    drop(starter);
    t.join().unwrap();

    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn water_fill_matches_fair_shares() {
    let check = |pool: usize, leases: &[(PriorityClass, usize)]| -> Vec<usize> {
        let mut h = Harness::new(SchedMode::Fifo, pool, 0, 16_000);
        for (i, &(cls, want)) in leases.iter().enumerate() {
            h.add_lease((i + 1) as u64, cls, want);
        }
        let targets = crate::engine::schedule::compute_lease_targets(&h.state.world, &[]);
        (1..=leases.len())
            .map(|i| targets.get(&LeaseId(i as u64)).copied().unwrap_or(0))
            .collect()
    };
    assert_eq!(
        check(14, &[(PriorityClass::Gate, 14), (PriorityClass::Gate, 14)]),
        vec![7, 7]
    );
    assert_eq!(
        check(14, &[(PriorityClass::Gate, 2), (PriorityClass::Gate, 14)]),
        vec![2, 12]
    );
    assert_eq!(
        check(
            10,
            &[
                (PriorityClass::Background, 10),
                (PriorityClass::Interactive, 10),
            ]
        ),
        vec![2, 8]
    );
    let t = check(
        14,
        &[
            (PriorityClass::Gate, 14),
            (PriorityClass::Gate, 14),
            (PriorityClass::Gate, 14),
        ],
    );
    assert_eq!(t.iter().sum::<usize>(), 14);
}

// ---------------- #41 client unit tests ----------------

#[test]
fn a_lease_grant_is_its_tokens_alone() {
    assert_eq!(parse_grant_line("GRANT 4\n"), Some(4));
    assert_eq!(parse_grant_line("GRANT x\n"), None);
    assert_eq!(parse_grant_line("GRANT 0\n"), None);
    assert_eq!(parse_grant_line("ERR bad request\n"), None);
}

#[test]
fn a_jobserver_is_published_as_inherited_descriptors_and_as_its_fifo_when_it_can_be() {
    let normal = Path::new("/tmp/nicely-1/l1.fifo");
    assert_eq!(
        jobserver_flags(3, 4, normal),
        "-j --jobserver-fds=3,4 --jobserver-auth=fifo:/tmp/nicely-1/l1.fifo"
    );
    let spaced = Path::new("/tmp/my dir/l1.fifo");
    assert_eq!(
        jobserver_flags(3, 4, spaced),
        "-j --jobserver-fds=3,4 --jobserver-auth=3,4"
    );
}

#[test]
fn a_token_fifo_that_cannot_be_filled_is_removed() {
    let p = std::env::temp_dir().join(format!("nicely-huge-fifo-{}.fifo", std::process::id()));
    let res = token_fifo(&p, 1 << 20);
    assert!(
        res.is_err(),
        "1 MiB of tokens must overflow nonblocking pipe"
    );
    assert!(!p.exists(), "unfillable fifo must be unlinked");
}

#[test]
fn a_task_is_served_only_while_its_wrapper_is_an_ancestor() {
    // pid -> (ppid, pgid)
    let table: HashMap<i32, (i32, i32)> = [
        (1, (0, 1)),
        (10, (1, 10)),  // grandparent wrapper
        (20, (10, 20)), // parent / pgrp leader
        (30, (20, 20)), // caller inside tree
        (40, (1, 20)),  // double-forked orphan reparented to 1, still in pgrp 20
        (50, (1, 50)),  // unrelated process
        (99, (99, 99)), // cycle
    ]
    .into();
    assert!(is_served_by_parent(30, 20, &table));
    assert!(is_served_by_parent(30, 10, &table));
    assert!(is_served_by_parent(30, 1, &table));
    assert!(is_served_by_parent(40, 10, &table)); // via pgrp leader 20 whose ppid is 10
    assert!(!is_served_by_parent(30, 30, &table)); // self
    assert!(!is_served_by_parent(30, 50, &table)); // unrelated
    assert!(!is_served_by_parent(99, 10, &table)); // cycle terminates
    assert_eq!(parent_socket_pid(Path::new("/tmp/n42.sock")), Some(42));
    assert_eq!(parent_socket_pid(Path::new("/tmp/not-a-pid.sock")), None);
}

#[test]
fn done_is_said_only_once_the_command_has_really_exited() {
    let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
    let mut calls = 0;
    let mut saw_done = false;
    let res = supervise_with_waiter(
        {
            let mut c = Command::new("sh");
            c.args(["-c", "sleep 0.05; exit 7"]);
            c
        },
        |_, _| {},
        |line| {
            if line == "DONE" {
                saw_done = true;
            }
        },
        |_pid| {
            calls += 1;
            if calls == 1 {
                Err(libc::EINTR) // retried
            } else {
                Err(libc::EINVAL) // falls back to child.wait() before DONE
            }
        },
    );
    assert_eq!(calls, 2);
    assert!(saw_done);
    let res = res.expect("CMD starts");
    assert_eq!((res.rc, res.cancelled), (7, false));
}

#[test]
fn a_cancelled_commands_group_is_signalled_before_its_leader_is_reaped() {
    let _one = SIGNALS.lock().unwrap_or_else(|e| e.into_inner());
    let flag = std::env::temp_dir().join(format!("nicely-cancel-{}", std::process::id()));
    let _ = std::fs::remove_file(&flag);
    // Leader spawns a background sleeper in the same pgrp, touches flag, then sleeps until SIGKILL.
    let script = format!("sleep 30 & touch {}; sleep 30", flag.display());
    let flag_for_thread = flag.clone();
    let leader_pid = Arc::new(AtomicI32::new(0));
    let leader_pid_spawn = leader_pid.clone();
    let mut alive_at_done = false;
    let res = supervise(
        {
            let mut c = Command::new("sh");
            c.args(["-c", &script]);
            c
        },
        |pid, _| {
            leader_pid_spawn.store(pid, Ordering::Relaxed);
            let f = flag_for_thread.clone();
            thread::spawn(move || {
                let t = Instant::now();
                while !f.exists() && t.elapsed() < Duration::from_secs(10) {
                    thread::sleep(Duration::from_millis(10));
                }
                unsafe { libc::kill(pid, libc::SIGKILL) };
            });
        },
        |line| {
            let lp = leader_pid.load(Ordering::Relaxed);
            if line == "DONE" && lp > 0 {
                // Leader must still exist as an unreaped zombie when DONE is sent!
                alive_at_done = unsafe { libc::kill(lp, 0) } == 0;
            }
        },
    );
    let _ = std::fs::remove_file(&flag);
    let res = res.expect("CMD starts");
    assert_eq!(res.rc, 128 + libc::SIGKILL);
    assert!(res.cancelled);
    assert!(
        alive_at_done,
        "leader must still be unreaped zombie at DONE"
    );
}

#[test]
fn top_handoff_stays_in_newer_binary_on_same_protocol() {
    let server = |version: &str, protocol: u32| identity::Identity {
        pid: 123,
        version: version.into(),
        protocol,
        exe: "/opt/nicely".into(),
        sock: "/tmp/nicely.sock".into(),
        exe_dev: None,
        exe_ino: None,
        supervised: false,
        state: None,
    };
    assert!(!should_handoff_top(
        "0.8.2",
        &server("0.7.0", identity::PROTOCOL)
    ));
    assert!(!should_handoff_top(
        "0.8.2",
        &server("0.8.2", identity::PROTOCOL)
    ));
    assert!(should_handoff_top(
        "0.8.2",
        &server("0.9.0", identity::PROTOCOL)
    ));
    assert!(should_handoff_top(
        "0.8.2",
        &server("0.7.0", identity::PROTOCOL + 1)
    ));

    // Interactive `top` matches `should_handoff_top`.
    assert_eq!(
        top_handoff("0.9.3", &server("0.7.0", identity::PROTOCOL), false),
        TopHandoff::Stay
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.9.3", identity::PROTOCOL), false),
        TopHandoff::Stay
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.10.0", identity::PROTOCOL), false),
        TopHandoff::Handoff
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.7.0", identity::PROTOCOL + 1), false),
        TopHandoff::Handoff
    );

    // `--once` stays in this binary whenever the protocol matches, and flags a mismatch otherwise.
    assert_eq!(
        top_handoff("0.9.3", &server("0.7.0", identity::PROTOCOL), true),
        TopHandoff::Stay
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.9.3", identity::PROTOCOL), true),
        TopHandoff::Stay
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.10.0", identity::PROTOCOL), true),
        TopHandoff::Stay
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.7.0", identity::PROTOCOL + 1), true),
        TopHandoff::ProtocolMismatch
    );
    assert_eq!(
        top_handoff("0.9.3", &server("0.10.0", identity::PROTOCOL + 1), true),
        TopHandoff::ProtocolMismatch
    );
}

#[test]
fn top_options_parse_once_and_reject_unknown_args() {
    let parse = |args: &[&str]| cli::TopOptions::try_parse_from(args);
    assert_eq!(parse(&[]).unwrap().once, None);
    assert_eq!(parse(&["--once"]).unwrap().once, Some(None));
    assert_eq!(
        parse(&["--once", "80x24"]).unwrap().once,
        Some(Some("80x24".into()))
    );
    assert_eq!(
        parse(&["--once=80x24"]).unwrap().once,
        Some(Some("80x24".into()))
    );
    assert_eq!(parse(&["--once="]).unwrap().once, Some(Some(String::new())));
    assert!(parse(&["--bogus"]).is_err());
    assert!(parse(&["extra"]).is_err());
    assert!(parse(&["--once", "80x24", "extra"]).is_err());
    assert!(parse(&["--help"]).is_err());
}

#[test]
fn serve_takes_each_share_as_name_memory_and_members_and_refuses_a_malformed_one() {
    let parse = |args: &[&str]| cli::ServeOptions::try_parse_from(args).map(|o| o.share);
    let shares = parse(&["--share", "docker-build:16G:2", "--share", "lint.x_1:512:1"]).unwrap();
    let got: Vec<_> = (shares.iter())
        .map(|s| (s.name.as_str(), s.mem_mb, s.max_running))
        .collect();
    assert_eq!(got, [("docker-build", 16_384, 2), ("lint.x_1", 512, 1)]);
    for bad in [
        "docker-build:16G",
        "docker-build:16G:2:3",
        ":16G:2",
        "a b:16G:2",
        "docker-build:0:2",
        "docker-build:lots:2",
        "docker-build:16G:0",
    ] {
        assert!(parse(&["--share", bad]).is_err(), "{bad}");
    }
}
