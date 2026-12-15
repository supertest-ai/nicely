use super::slice::{pid_reused, reap_slice_if, stale_slices};
use super::*;

#[test]
fn the_reaped_peak_covers_a_child_too_quick_for_the_sampler() {
    // A child that touches 600 MB and exits at once: a 200 ms sampler may or may not see it,
    // the kernel's high-water mark for reaped children always does. (The mark is this whole
    // test process's: 600 MB is more than any other test here has a child use.)
    let before = reaped_peak_mb();
    assert!(before < 600, "a child already peaked at {before} MB");
    let ok = Command::new("python3")
        .args([
            "-c",
            "b = bytearray(600 << 20); b[::4096] = b'x' * len(b[::4096])",
        ])
        .status()
        .unwrap()
        .success();
    assert!(ok);
    let after = reaped_peak_mb();
    assert!(after >= 600, "{after} MB");
}

#[cfg(target_os = "macos")]
#[test]
fn a_processs_own_peak_outlasts_the_memory_it_freed() {
    // A child touches 300 MB, frees it, says so and waits: its footprint now is small, but its
    // own high-water mark, which the sampler reads, still has the 300 MB.
    let d = std::env::temp_dir().join(format!("nicely-own-peak-{}", std::process::id()));
    let _ = std::fs::remove_file(&d);
    let mut child = Command::new("python3")
        .args([
            "-c",
            "import mmap, os, sys, time\nm = mmap.mmap(-1, 300 << 20); m[::4096] = b'x' * len(m[::4096]); m.close()\nopen(sys.argv[1], 'w').close()\nwhile os.path.exists(sys.argv[1]): time.sleep(0.02)",
            &d.display().to_string(),
        ])
        .spawn()
        .unwrap();
    let t = std::time::Instant::now();
    while !d.exists() {
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "hang guard: never freed"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let pid = child.id() as i32;
    let (now_kb, _, _) = task_usage(pid, true);
    let own = crate::runtime::sampler::largest_peak_kb(&[pid]);
    let _ = std::fs::remove_file(&d);
    child.wait().unwrap();
    assert!(now_kb >> 10 < 100, "footprint now {} MB", now_kb >> 10);
    assert!(own >> 10 >= 300, "own peak {} MB", own >> 10);
}

#[test]
fn history_estimate_is_the_highest_clean_peak_plus_a_quarter() {
    let run = |workers, mb, killed| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        cpu_ms: None,
        peak_mc: None,
        workers,
        mb,
        killed,
        dur_ms: 0,
        ..Default::default()
    };
    assert_eq!(history::estimate(&[], 0, 1, 1, false), None);
    assert_eq!(
        history::estimate(&[run(4, 800, false)], 0, 1, 1, false),
        Some(250)
    );
    assert_eq!(
        history::estimate(&[run(1, 800, false)], 0, 0, 1, false),
        Some(1000)
    );
    // One spike among ten runs still counts.
    let h: Vec<_> = (0..9)
        .map(|_| run(1, 100, false))
        .chain([run(1, 400, false)])
        .collect();
    assert_eq!(history::estimate(&h, 0, 0, 1, false), Some(500));
    // A killed run's guess counts only until a run finishes.
    assert_eq!(
        history::estimate(&[run(1, 300, true)], 0, 0, 1, false),
        Some(375)
    );
    assert_eq!(
        history::estimate(&[run(1, 300, true), run(1, 200, false)], 0, 0, 1, false),
        Some(250)
    );
}

#[test]
fn history_raises_a_declaration_but_never_lowers_it() {
    let run = |mb| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        cpu_ms: None,
        peak_mc: None,
        workers: 1,
        mb,
        killed: false,
        dur_ms: 0,
        ..Default::default()
    };
    let declared = |mem_fixed, mem_per_worker| Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker,
        mem_fixed,
        mem_cap: None,
    };
    // Over-declared: it measured less than it declared, and still asks for all of it.
    for want in [declared(0, 1024), declared(2048, 0), declared(2048, 1024)] {
        assert_eq!(sized(want, &[run(200)], false).0, want, "{want:?}");
    }
    // Under-declared: raised to what history says it needs.
    let h = [run(600)];
    for want in [declared(0, 50), declared(50, 0)] {
        let (got, est) = sized(want, &h, false);
        let asked = got.mem_per_worker.max(got.mem_fixed);
        assert_eq!(Some(asked), est, "{want:?}");
        assert!(asked >= 600, "{got:?}");
    }
    // Declared nothing (0): sized from history all the same, so it's charged for what it uses.
    let (got, est) = sized(declared(0, 0), &h, false);
    assert_eq!((Some(got.mem_fixed), got.mem_per_worker), (est, 0));
    assert!(got.mem_fixed >= 600, "{got:?}");
    // No history: the declaration as it is.
    assert_eq!(
        sized(declared(0, 1024), &[], false),
        (declared(0, 1024), None)
    );
}

#[test]
fn a_tasks_fixed_memory_is_not_counted_again_per_worker() {
    let run = |workers, mb, failed| history::Run {
        failed,
        unmeasured: false,
        client_only: false,
        cpu_ms: None,
        peak_mc: None,
        workers,
        mb,
        killed: false,
        dur_ms: 0,
        ..Default::default()
    };
    // `--mem 3000M --mem-per-worker 100M`: a 3500 MB peak at 2 workers is 250 MB each beyond
    // the 3000 fixed, so 313 with the quarter, not 1750 each on top of the 3000 again.
    assert_eq!(
        history::estimate(&[run(2, 3500, false)], 3000, 100, 2, false),
        Some(313)
    );
    // A failed run within its declaration at its width (3200 MB at 2) raises nothing.
    assert_eq!(
        history::estimate(&[run(2, 2500, true)], 3000, 100, 2, false),
        None
    );
    // Its fixed part may be less than declared: 1500 MB at 2 may all be its workers', so at
    // its widest (16) it may need 750 each, not 0. What's safe at every width it may get:
    // 1500/2 less the declared 3000 spread over 16 (562.5), plus the quarter.
    assert_eq!(
        history::estimate(&[run(2, 1500, false)], 3000, 250, 16, false),
        Some(704)
    );
    // Measured wider than it may now run (its range cut to 2..4): at 4, its fixed part may be
    // all 3000 declared, so each worker may need 12000/16 less 3000/16, not less 3000/4.
    assert_eq!(
        history::estimate(&[run(16, 12000, false)], 3000, 250, 4, false),
        Some(704)
    );
}

#[test]
fn a_kill_counts_until_a_run_finishes_after_it_at_no_more_workers() {
    let run = |workers, mb, killed| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        cpu_ms: None,
        peak_mc: None,
        workers,
        mb,
        killed,
        dur_ms: 0,
        ..Default::default()
    };
    // 3000 MB at 8 workers, then killed at 2 (its guess: twice the 1407 MB cap). Per worker,
    // the run at 8 says nothing about 2: its footprint needn't shrink with its workers.
    let h = [run(8, 3000, false), run(2, 2814, true)];
    assert_eq!(history::estimate(&h, 0, 1, 1, false), Some(1759));
    // A run that finished at 2 afterwards settles it.
    let h = [run(8, 3000, false), run(2, 2814, true), run(2, 1000, false)];
    assert_eq!(history::estimate(&h, 0, 1, 1, false), Some(625)); // 500 per worker at 2
    // A run that finished at 8 afterwards doesn't: 8 says nothing per worker about 2.
    let h = [run(2, 2814, true), run(8, 3000, false)];
    assert_eq!(history::estimate(&h, 0, 1, 1, false), Some(1759));
    // Failed runs alone never lower its declaration (they may have stopped early)...
    let mut early = run(1, 46, false);
    early.failed = true;
    assert_eq!(history::estimate(&[early], 500, 0, 1, false), None);
    // ...but what they used is a floor: ten red runs at 2000 MB still need 2000 MB.
    let mut red = run(1, 2000, false);
    red.failed = true;
    assert_eq!(
        history::estimate(&[red, early], 500, 0, 1, false),
        Some(2500)
    );
    // Nor does one that failed or was stopped at 2: it never showed the task fits.
    let mut stopped = run(2, 98, false);
    stopped.failed = true;
    assert_eq!(
        history::estimate(&[run(2, 2814, true), stopped], 0, 1, 1, false),
        Some(1759)
    );
    // A kill after a finished run: it grew. Not ignored until the finished run ages out.
    let h = [run(1, 200, false), run(1, 600, true)];
    assert_eq!(history::estimate(&h, 0, 0, 1, false), Some(750));
}

#[test]
fn expected_duration_is_the_longest_recent_clean_run() {
    let run = |dur_ms, killed| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        cpu_ms: None,
        peak_mc: None,
        workers: 1,
        mb: 1,
        killed,
        dur_ms,
        ..Default::default()
    };
    assert_eq!(history::duration(&[]), 0); // unknown
    assert_eq!(history::duration(&[run(0, false)]), 0); // recorded before durations were
    assert_eq!(
        history::duration(&[run(5000, false), run(9000, false), run(7000, false)]),
        9000
    );
    assert_eq!(
        history::duration(&[run(2000, true), run(4000, false)]),
        4000
    ); // a killed run's time says little
    // Older lines ("workers mb [killed]") still load.
    assert_eq!(
        history::parse("2 300 killed").map(|r| (r.workers, r.mb, r.killed, r.dur_ms)),
        Some((2, 300, true, 0))
    );
    assert_eq!(
        history::parse("2 300 4500").map(|r| (r.dur_ms, r.killed)),
        Some((4500, false))
    );
}

#[test]
fn history_learns_average_cores_as_cpu_time_over_wall_time_plus_a_quarter() {
    let run = |dur_ms, cpu_ms, killed| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        workers: 7,
        mb: 100,
        killed,
        dur_ms,
        cpu_ms,
        peak_mc: None,
        ..Default::default()
    };
    assert_eq!(history::cores(&[]), None);
    // Recorded before CPU time was, or too short to say.
    assert_eq!(history::cores(&[run(10_000, None, false)]), None);
    assert_eq!(history::cores(&[run(0, Some(5), false)]), None);
    // 2 and 1.6 cores on average: the highest, plus a quarter.
    let h = [
        run(10_000, Some(20_000), false),
        run(10_000, Some(16_000), false),
    ];
    assert_eq!(history::cores(&h), Some(2.5));
    // A killed run's CPU time counts only without a clean one.
    let h = [
        run(10_000, Some(70_000), true),
        run(10_000, Some(8_000), false),
    ];
    assert_eq!(history::cores(&h), Some(1.0));
    assert_eq!(history::cores(&[run(10_000, Some(8_000), true)]), Some(1.0));
    // A failed run's never counts: it may have stopped before using what it could.
    let mut failed = run(10_000, Some(70_000), false);
    failed.failed = true;
    assert_eq!(
        history::cores(&[failed, run(10_000, Some(8_000), false)]),
        Some(1.0)
    );
    assert_eq!(history::cores(&[failed]), None);
}

/// A 10 s run on `workers` that kept at most `peak_mc` milli-cores busy at once.
fn peaked(workers: usize, peak_mc: u64) -> history::Run {
    history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        workers,
        mb: 100,
        killed: false,
        dur_ms: 10_000,
        cpu_ms: Some(peak_mc * 5),
        peak_mc: Some(peak_mc),
        ..Default::default()
    }
}

#[test]
fn a_run_that_kept_every_worker_busy_at_once_sets_no_cap() {
    assert_eq!(history::cap(&[]), None);
    // Started narrow, a suite with serial phases still peaks at its width: no limit known.
    assert_eq!(history::cap(&[peaked(2, 2000)]), None);
    assert_eq!(history::cap(&[peaked(2, 1600)]), None); // 1.6 + a quarter reaches 2
    // Recorded before peaks were.
    let mut old = peaked(8, 1000);
    old.peak_mc = None;
    assert_eq!(history::cap(&[old]), None);
}

#[test]
fn a_wider_run_that_stopped_short_of_its_width_sets_the_cap() {
    assert_eq!(history::cap(&[peaked(8, 4000)]), Some(5.0));
    assert_eq!(history::cap(&[peaked(2, 2000), peaked(8, 4000)]), Some(5.0));
    assert_eq!(history::cap(&[peaked(8, 4000), peaked(8, 2000)]), Some(5.0)); // the highest
}

#[test]
fn a_run_capped_at_its_limit_keeps_the_cap() {
    // Peaked at 4 of 8, so capped at 5; at 5 it peaks at 4 again (busy within the quarter) and
    // the cap stays. Run after run: not just once in every ten.
    assert_eq!(history::cap(&[peaked(8, 4000), peaked(5, 4000)]), Some(5.0));
    let h = [
        peaked(8, 4000),
        peaked(5, 4000),
        peaked(5, 3900),
        peaked(5, 4000),
    ];
    assert_eq!(history::cap(&h), Some(5.0));
    // Past the most the wider run kept busy: it may use more, so no limit is known.
    assert_eq!(history::cap(&[peaked(8, 4000), peaked(5, 4800)]), None);
}

#[test]
fn an_idle_or_no_op_run_never_caps_a_busy_one() {
    // A no-op build at 8 never got past one core: it says nothing about a full build at 2.
    assert_eq!(history::cap(&[peaked(2, 2000), peaked(8, 800)]), None);
}

#[test]
fn history_lines_carry_the_peak_after_the_cpu_time() {
    let r = history::parse("7 900 10000 20000 3500").unwrap();
    assert_eq!(
        (r.cpu_ms, r.peak_mc, r.killed),
        (Some(20_000), Some(3500), false)
    );
    let r = history::parse("7 900 10000 20000 3500 killed").unwrap();
    assert_eq!((r.peak_mc, r.killed), (Some(3500), true));
    assert_eq!(history::parse("7 900 10000 20000").unwrap().peak_mc, None);
    assert_eq!(
        history::parse("7 900 10000 20000 killed").unwrap().peak_mc,
        None
    );
}

#[test]
fn history_splits_each_run_into_serial_time_parallel_work_and_spread() {
    let run = |workers, dur_ms, cpu_ms, peak_mc| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        workers,
        mb: 100,
        killed: false,
        dur_ms,
        cpu_ms: Some(cpu_ms),
        peak_mc: Some(peak_mc),
        ..Default::default()
    };
    let m = |h: &[history::Run]| history::model(h);
    assert_eq!(m(&[]), vec![]);
    // 18 CPU-s in 11 s at 8: at most 18 CPU-s of it spreads over workers, and the rest of the
    // wall time doesn't. At fewer workers that takes longer than any other split would say.
    assert_eq!(
        m(&[run(8, 11_000, 18_000, 8000)]),
        vec![(8750, 18_000, 8.0)]
    );
    // At 8 workers it kept 4 busy: its work spread over 4, and never wider.
    assert_eq!(m(&[run(8, 4000, 10_000, 4000)]), vec![(1500, 10_000, 4.0)]);
    // 8 s waiting, then 8 CPU-s on 4 cores: at 2 it takes 8 + 4 = 12 s, not the 10 it took.
    assert_eq!(m(&[run(8, 10_000, 8000, 4000)]), vec![(8000, 8000, 4.0)]);
    // Its peak only as high as its average (a short run, or workers the sampler missed), or its
    // wall time rounded down: its work spread over its 8 the whole time, none of it serial.
    // Its work is at most what spread over them in its time: at its own width, its own time.
    assert_eq!(m(&[run(8, 10_007, 80_000, 7994)]), vec![(0, 79_996, 7.994)]);
    assert_eq!(m(&[run(8, 1000, 8001, 8000)]), vec![(0, 8000, 8.0)]);
    // Busier than its 2 workers, within the quarter: still 10 s at 2, not 12.
    assert_eq!(m(&[run(2, 10_000, 24_000, 2400)]), vec![(0, 20_000, 2.0)]);
    // Busier than its workers, past the quarter (its own threads, whatever its width), on
    // one core, or mostly waiting: all of it serial.
    assert_eq!(m(&[run(2, 10_000, 60_000, 8000)]), vec![(10_000, 0, 1.0)]);
    assert_eq!(m(&[run(2, 5000, 100, 50)]), vec![(5000, 0, 1.0)]);
    assert_eq!(m(&[run(1, 5000, 4000, 1000)]), vec![(5000, 0, 1.0)]);
    // Each run on its own: the server takes the longest of them at the width it grants.
    let h = [run(4, 10_000, 20_000, 2000), run(4, 5000, 20_000, 4000)];
    assert_eq!(m(&h), vec![(0, 20_000, 2.0), (0, 20_000, 4.0)]);
    // A killed or failed run says nothing about how long it takes, nor does one with no
    // duration (a line from before durations were recorded); one without CPU time is serial.
    let mut killed = run(8, 60_000, 90_000, 8000);
    killed.killed = true;
    let mut failed = run(8, 1000, 8000, 8000);
    failed.failed = true;
    assert_eq!(
        m(&[killed, failed, history::parse("1 500").unwrap()]),
        vec![]
    );
    assert_eq!(history::duration(&[failed]), 0);
    let mut legacy = run(8, 30_000, 0, 0);
    (legacy.cpu_ms, legacy.peak_mc) = (None, None);
    assert_eq!(m(&[legacy]), vec![(30_000, 0, 1.0)]);
}

#[test]
fn an_unmeasured_run_is_recorded_as_such() {
    // Last on the line, so an older binary reads the fields it knows.
    let r = history::parse("8 900 5000 4000 3000 unmeasured").unwrap();
    assert!(r.unmeasured && !r.killed && !r.failed);
    assert_eq!((r.workers, r.mb, r.peak_mc), (8, 900, Some(3000)));
    assert!(!history::parse("8 900 5000 4000 3000").unwrap().unmeasured);
}

#[test]
fn a_run_that_failed_is_recorded_as_such() {
    // It leads the line, so an older binary, which reads its fields by position, skips it
    // rather than read it as a run that finished.
    let r = history::parse("failed 8 100 5000 4000 3000").unwrap();
    assert!(r.failed && !r.killed);
    assert_eq!(
        (r.workers, r.mb, r.dur_ms, r.peak_mc),
        (8, 100, 5000, Some(3000))
    );
    assert!(!history::parse("8 100 5000 4000 3000").unwrap().failed);
    // Nor does it cap: it may have stopped before using what it could.
    let mut f = peaked(8, 1000);
    f.failed = true;
    assert_eq!(history::cap(&[f]), None);
}

#[test]
fn a_peak_window_counts_from_the_start() {
    let t0 = std::time::Instant::now();
    let ms = |m| t0 + Duration::from_millis(m);
    let mut w = PeakWindow::new(t0);
    // Two cores busy from the start; first seen at 300 ms.
    assert_eq!(w.observe(ms(300), 600), None);
    assert_eq!(w.observe(ms(1000), 2000), Some(2000));
    assert_eq!(w.observe(ms(1200), 2000), Some(1666)); // idle since 1 s
}

#[test]
fn duration_is_the_longest_run_that_finished() {
    let run = |dur_ms, killed| history::Run {
        failed: false,
        unmeasured: false,
        client_only: false,
        workers: 2,
        mb: 100,
        killed,
        dur_ms,
        cpu_ms: Some(dur_ms),
        peak_mc: None,
        ..Default::default()
    };
    assert_eq!(history::duration(&[]), 0);
    assert_eq!(
        history::duration(&[run(24_600, false), run(13_900, false)]),
        24_600
    );
    assert_eq!(
        history::duration(&[run(30_000, true), run(13_900, false)]),
        13_900
    );
    assert_eq!(history::duration(&[run(30_000, true)]), 0); // unknown, as before
}

#[test]
fn a_scopes_cpu_time_is_its_usage() {
    let stat = "usage_usec 2534000\nuser_usec 2000000\nsystem_usec 534000\nnr_periods 0\nthrottled_usec 420000\n";
    assert_eq!(cpu_stat_ms(stat), Some(2534));
    assert_eq!(cpu_stat_throttled_usec(stat), Some(420_000));
    assert_eq!(cpu_stat_ms("nr_periods 0\n"), None);
    assert_eq!(cpu_stat_throttled_usec("nr_periods 0\n"), None);
}

#[test]
fn history_lines_carry_cpu_time_and_older_lines_still_parse() {
    let r = history::parse("7 900 10000 20000").unwrap();
    assert_eq!(
        (r.dur_ms, r.cpu_ms, r.killed),
        (10_000, Some(20_000), false)
    );
    let r = history::parse("7 900 10000 20000 killed").unwrap();
    assert_eq!((r.cpu_ms, r.killed), (Some(20_000), true));
    let r = history::parse("2 300 4500 killed").unwrap();
    assert_eq!((r.dur_ms, r.cpu_ms, r.killed), (4_500, None, true));
    assert_eq!(history::parse("2 300 4500").unwrap().cpu_ms, None);
}

#[test]
fn task_label_is_moon_target_else_key_else_the_commands_basename() {
    use labels::task_label;
    let cmd = ["/usr/local/bin/vitest".to_string(), "run".into()];
    assert_eq!(task_label(Some("web:e2e"), Some("k"), &cmd), "web:e2e");
    assert_eq!(task_label(None, Some("k"), &cmd), "k");
    assert_eq!(task_label(Some(""), None, &cmd), "vitest");
}

#[test]
fn run_label_is_nicely_label_else_branch_else_the_worktrees_name() {
    use labels::run_label;
    let d = std::env::temp_dir().join(format!("nicely-labels-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    // A checkout on a branch, asked from a subdirectory.
    let repo = d.join("myrepo");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(repo.join("apps/web")).unwrap();
    std::fs::write(
        repo.join(".git/HEAD"),
        "ref: refs/heads/me/fix-login-redirect\n",
    )
    .unwrap();
    assert_eq!(
        run_label(None, &repo.join("apps/web")),
        "me/fix-login-redirect"
    );
    // A worktree: .git is a file pointing at its git dir.
    let gd = repo.join(".git/worktrees/w2");
    std::fs::create_dir_all(&gd).unwrap();
    std::fs::write(gd.join("HEAD"), "ref: refs/heads/feat-x\n").unwrap();
    let wt = d.join("wt/w2");
    std::fs::create_dir_all(&wt).unwrap();
    std::fs::write(wt.join(".git"), format!("gitdir: {}\n", gd.display())).unwrap();
    assert_eq!(run_label(None, &wt), "feat-x");
    // Detached HEAD: the worktree's name.
    std::fs::write(
        gd.join("HEAD"),
        "0123456789abcdef0123456789abcdef01234567\n",
    )
    .unwrap();
    assert_eq!(run_label(None, &wt), "w2");
    // Not in git: the directory's name. NICELY_LABEL beats everything.
    let plain = d.join("scratch-dir");
    std::fs::create_dir_all(&plain).unwrap();
    assert_eq!(run_label(None, &plain), "scratch-dir");
    assert_eq!(
        run_label(Some("adhoc perf check"), &repo),
        "adhoc perf check"
    );
    assert_eq!(run_label(Some(""), &plain), "scratch-dir");
    let _ = std::fs::remove_dir_all(&d);
}

/// A checkout at `d/name` whose `.git/config` is `config`.
fn checkout(d: &std::path::Path, name: &str, config: &str) -> std::path::PathBuf {
    let repo = d.join(name);
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(repo.join("apps/web")).unwrap();
    std::fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(repo.join(".git/config"), config).unwrap();
    repo
}

fn config_with_origin(url: &str) -> String {
    format!(
        "[core]\n\tbare = false\n[remote \"origin\"]\n\turl = {url}\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n[branch \"main\"]\n\tremote = origin\n"
    )
}

#[test]
fn repo_is_the_origin_remotes_owner_and_name_lowercased_and_never_the_url() {
    use labels::repo;
    let d = std::env::temp_dir().join(format!("nicely-repo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    // Every way a remote names Supertest-AI/Supertest, credentials, host and port included.
    for (i, url) in [
        "https://github.com/Supertest-AI/Supertest.git",
        "https://x-access-token:ghs_SECRET@github.com/Supertest-AI/Supertest",
        "ssh://git@github.com:22/Supertest-AI/Supertest.git",
        "git@github.com:Supertest-AI/Supertest.git",
        "https://github.com/Supertest-AI/Supertest.GIT",
        "git@git.internal.example:Supertest-AI/Supertest/",
    ]
    .iter()
    .enumerate()
    {
        let r = checkout(&d, &format!("r{i}"), &config_with_origin(url));
        assert_eq!(
            repo(&r.join("apps/web")).as_deref(),
            Some("supertest-ai/supertest"),
            "{url}"
        );
    }
    // Anything that isn't exactly owner/name records nothing.
    for (i, url) in [
        "https://gitlab.com/group/sub/name.git",
        "/srv/git/name.git",
        "file:///srv/git/owner/name.git",
        "https://github.com/owner",
        "https://github.com/own er/name",
        "https://github.com/../name",
        // A remote that names no host is a local path: never record it, whatever its shape.
        "file:///home/alice",
        "FILE:///home/alice.git",
        "file:/home/alice",
        "file:home/alice",
        "ssh:///home/alice",
        ":home/alice",
        "./home/alice",
        "home/alice",
    ]
    .iter()
    .enumerate()
    {
        let r = checkout(&d, &format!("bad{i}"), &config_with_origin(url));
        assert_eq!(repo(&r), None, "{url}");
    }
    // No origin: the only remote, else nothing.
    let one = checkout(
        &d,
        "one",
        "[remote \"upstream\"]\n\turl = https://github.com/acme/tool.git\n",
    );
    assert_eq!(repo(&one).as_deref(), Some("acme/tool"));
    let two = checkout(
        &d,
        "two",
        "[remote \"a\"]\n\turl = https://github.com/acme/a\n[remote \"b\"]\n\turl = https://github.com/acme/b\n",
    );
    assert_eq!(repo(&two), None);
    let none = checkout(&d, "none", "[core]\n\tbare = false\n");
    assert_eq!(repo(&none), None);
    // A worktree reads its main checkout's config through `commondir`.
    let main = checkout(
        &d,
        "main",
        &config_with_origin("https://github.com/acme/app.git"),
    );
    let gd = main.join(".git/worktrees/w2");
    std::fs::create_dir_all(&gd).unwrap();
    std::fs::write(gd.join("HEAD"), "ref: refs/heads/feat-x\n").unwrap();
    std::fs::write(gd.join("commondir"), "../..\n").unwrap();
    let wt = d.join("wt/w2");
    std::fs::create_dir_all(&wt).unwrap();
    std::fs::write(wt.join(".git"), format!("gitdir: {}\n", gd.display())).unwrap();
    assert_eq!(repo(&wt).as_deref(), Some("acme/app"));
    // A submodule records its own origin, from the superproject's `.git/modules/<sub>/config`.
    let sup = checkout(
        &d,
        "sup",
        &config_with_origin("https://github.com/acme/app.git"),
    );
    let md = sup.join(".git/modules/vendor/lib");
    std::fs::create_dir_all(&md).unwrap();
    std::fs::write(md.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(
        md.join("config"),
        config_with_origin("git@github.com:Acme/Lib.git"),
    )
    .unwrap();
    let sub = sup.join("vendor/lib");
    std::fs::create_dir_all(sub.join("src")).unwrap();
    std::fs::write(sub.join(".git"), "gitdir: ../../.git/modules/vendor/lib\n").unwrap();
    assert_eq!(repo(&sub.join("src")).as_deref(), Some("acme/lib"));
    assert_eq!(repo(&sup.join("vendor")).as_deref(), Some("acme/app"));
    // Not in git.
    let plain = d.join("scratch-dir");
    std::fs::create_dir_all(&plain).unwrap();
    assert_eq!(repo(&plain), None);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn parses_sizes_and_ranges() {
    assert_eq!(size_mb("1.5G"), Some(1536));
    assert_eq!(size_mb("300M"), Some(300));
    assert_eq!(size_mb("512"), Some(512));
    assert_eq!(size_mb("x"), None);

    assert_eq!(
        cpu_range("2..8"),
        Some(CpuRange {
            min: 2,
            max: Some(8),
        })
    );
    assert_eq!(
        cpu_range("3"),
        Some(CpuRange {
            min: 3,
            max: Some(3),
        })
    );
    assert_eq!(cpu_range("1.."), Some(CpuRange { min: 1, max: None }));
    assert_eq!(cpu_range("4.."), Some(CpuRange { min: 4, max: None }));
    assert_eq!(cpu_range("1..all"), Some(CpuRange { min: 1, max: None }));
    assert_eq!(cpu_range("4..all"), Some(CpuRange { min: 4, max: None }));

    for bad in [
        "", "0", "8..2", "0..8", "0..", "0..all", "..", "..8", "..all", "all", "1..foo", "1..all2",
        "1..ALL", "1...", "1..2..3", "-1..",
    ] {
        assert_eq!(cpu_range(bad), None, "accepted {bad:?}");
    }
}

#[test]
fn the_off_width_is_a_whole_number_of_at_least_one() {
    let parse =
        |v: &str| TaskOptions::try_parse_from(["--off-cpus", v, "--", "x"]).map(|o| o.off_cpus);
    assert_eq!(parse("1").unwrap(), Some(1));
    assert_eq!(parse("32").unwrap(), Some(32));
    for bad in ["0", "-1", "1..4", "all", "x", ""] {
        assert!(parse(bad).is_err(), "accepted {bad:?}");
    }
}

#[test]
fn resolves_open_ended_ranges_against_machine_cpus() {
    assert_eq!(cpu_range("2..8").unwrap().resolve(4), (2, 8));
    assert_eq!(cpu_range("1..").unwrap().resolve(8), (1, 8));
    assert_eq!(cpu_range("1..all").unwrap().resolve(8), (1, 8));
    assert_eq!(cpu_range("4..").unwrap().resolve(8), (4, 8));
    // Lower bound above machine CPUs resolves to (A, A) so cpu_max >= cpu_min always holds.
    assert_eq!(cpu_range("4..").unwrap().resolve(2), (4, 4));
    assert_eq!(cpu_range("4..all").unwrap().resolve(2), (4, 4));
}

#[test]
fn the_sweep_removes_every_fifo_named_after_this_tasks_socket_and_nothing_else() {
    let d = std::env::temp_dir().join(format!("nicely-sweep-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let sock = d.join("n100.sock");
    let own1 = d.join("n100.sock-r1.fifo");
    let own2 = d.join("n100.sock-r999999.fifo");
    let other = d.join("n200.sock-r1.fifo");
    let other_ext = d.join("n100.sock-r1.tmp");
    for p in [&sock, &own1, &own2, &other, &other_ext] {
        std::fs::write(p, b"").unwrap();
    }
    sweep_private_fifos(&sock);
    assert!(!own1.exists());
    assert!(!own2.exists());
    assert!(sock.exists(), "socket itself must stay");
    assert!(other.exists(), "other task's fifo must stay");
    assert!(other_ext.exists(), "non-fifo file must stay");
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_paused_peer_cant_hold_up_the_reap() {
    // Fill the socket buffer so write_all hits the 2 s timeout and drops the connection.
    let (a, _b) = UnixStream::pair().unwrap();
    let up = Up {
        stream: Arc::new(Mutex::new(Some(a))),
        parent: "p".into(),
    };
    let chunk = "x".repeat(65_536);
    let t0 = Instant::now();
    for _ in 0..64 {
        up.send(&chunk);
        if up.stream.lock().unwrap().is_none() {
            break;
        }
    }
    assert!(
        up.stream.lock().unwrap().is_none(),
        "stalled upward stream should be closed after timeout"
    );
    assert!(
        t0.elapsed() < Duration::from_secs(10),
        "timeout took too long: {:?}",
        t0.elapsed()
    );
}

#[test]
fn a_probe_past_its_deadline_counts_for_nothing() {
    let mut c = Command::new("sh");
    c.args(["-c", "sleep 0.2; echo /bin/true"]);
    let deadline = Instant::now() + Duration::from_millis(50);
    assert_eq!(run_bounded_probe(c, deadline, PROBE_MAX_BYTES), None);
}

#[test]
fn a_probe_that_floods_its_output_is_cut_off() {
    let mut c = Command::new("python3");
    c.args(["-c", "import sys; sys.stdout.write('x' * 200000)"]);
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(run_bounded_probe(c, deadline, PROBE_MAX_BYTES), None);
}

#[test]
fn ensure_starts_a_server_only_when_none_answers() {
    let d = tempfile::tempdir().unwrap();
    let sock = d.path().join("s");

    // Nothing answers: ensure starts one, and reports that it did.
    let mut starts = 0;
    let started = ensure_with(&sock, || {
        starts += 1;
        let listener = UnixListener::bind(&sock)?;
        let s = UnixStream::connect(&sock);
        drop(listener);
        s
    });
    assert_eq!(starts, 1);
    assert!(started.unwrap(), "it said no server was started");

    // A server answers: ensure leaves it alone.
    let _ = std::fs::remove_file(&sock);
    let _live = UnixListener::bind(&sock).unwrap();
    let started = ensure_with(&sock, || -> io::Result<UnixStream> {
        panic!("started a server while one answered")
    });
    assert!(!started.unwrap(), "it said it started a server");

    // A start that fails is the error, not success.
    let gone = d.path().join("gone");
    let failed = ensure_with(&gone, || Err(io::Error::other("no server")));
    assert!(failed.is_err());
}

#[test]
fn a_slice_is_stale_once_its_wrapper_is_gone() {
    // 10: a live wrapper; 20: gone; 30: its pid now another program's.
    let live = |pid| pid == 10;
    let names = [
        "nicely_10.slice",
        "nicely_20.slice",
        "nicely_30.slice",
        "app.slice",
        "nicely-40.scope",
        "nicely_x.slice",
        "nicely_0.slice",
    ];
    assert_eq!(
        stale_slices(names, live),
        ["nicely_20.slice", "nicely_30.slice"]
    );
}

#[test]
fn container_args_use_the_slice_when_there_is_one_and_a_declared_memory_cap_otherwise() {
    let id = "0123456789abcdef";
    assert_eq!(
        container_args(Some("nicely_42.slice"), 356, id),
        format!("--cgroup-parent=nicely_42.slice --label=nicely.task={id}")
    );
    assert_eq!(
        container_args(None, 356, id),
        format!("--memory=356m --memory-swap=356m --label=nicely.task={id}")
    );
    assert_eq!(
        container_args(None, 0, id),
        format!("--label=nicely.task={id}")
    );
}

#[test]
fn resolve_task_id_and_nested_record_enforce_task_id_validator() {
    use crate::engine::wire::is_valid_task_id;

    let valid = "0123456789abcdef";
    assert_eq!(resolve_task_id(true, Some(valid)), valid);

    let top = resolve_task_id(false, Some(valid));
    assert!(is_valid_task_id(&top));
    assert_ne!(top, valid, "top-level task must mint a fresh id");

    // The full malformed-input matrix is in engine::wire's is_valid_task_id tests.
    let bad = "bad id --all";
    let minted = resolve_task_id(true, Some(bad));
    assert!(is_valid_task_id(&minted), "got {minted:?}");
    assert_ne!(minted, bad);

    let done = Done {
        grant: Grant { cpus: 1, mem: 0 },
        mem_cap_bound: false,
        cmem_host_mb: 0,
        arrival_ms: 100,
        wait_ms: 0,
        start_ms: 100,
        duration_ms: 10,
        exit: Some(0),
        oom: false,
        peak: Some(10),
        container_peak_mb: None,
        clean: true,
        stopped_sig: None,
        cpu: Some(5),
        peak_mc: Some(500),
        pool_at_grant: 2,
        free_at_grant: 2,
        behind: 0,
        mem_room_mb: None,
        share: 2,
        cap: 1,
        cap_reason: "declared",
    };

    let ok_rec = nested_record(
        "WANT 1 1 0 0 background 0 g task=c run=r pid=1 enforce=watchdog wait=1 proto=1 task_id=0123456789abcdef",
        "p",
        &done,
    );
    assert_eq!(ok_rec["task_id"].as_str(), Some(valid));

    let rec = nested_record(
        "WANT 1 1 0 0 background 0 g task=c run=r pid=1 enforce=watchdog wait=1 proto=1 task_id=0123456789ABCDEF",
        "p",
        &done,
    );
    assert!(rec.get("task_id").is_none(), "{rec}");
}

#[test]
fn history_uses_recorded_client_peak_to_size_next_run() {
    let run = history::parse("1 1500 5000 1200 1000").unwrap();
    assert_eq!(
        (run.workers, run.mb, run.dur_ms, run.cpu_ms, run.peak_mc),
        (1, 1500, 5000, Some(1200), Some(1000))
    );
    let killed = history::parse("2 350 killed").unwrap();
    assert_eq!((killed.mb, killed.killed), (350, true));

    // A 1500 MB recorded client peak charges ceil(1500 * 1.25) = 1875 MB on the next run.
    let declared_none = Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker: 0,
        mem_fixed: 0,
        mem_cap: None,
    };
    let (next, est) = sized(declared_none, &[run], false);
    assert_eq!(est, Some(1875));
    assert_eq!(next.mem_fixed, 1875);

    // Per-worker mode uses the recorded client peak directly: 600 / 2 * 1.25 = 375 MB/worker.
    let per_worker = history::parse("2 600 5000 1200 1000").unwrap();
    assert_eq!(
        history::estimate(&[per_worker], 0, 200, 4, false),
        Some(375)
    );
}

#[test]
fn scope_peak_helpers_locate_scope_read_peak_with_current_fallback_and_choose_history_mb() {
    let root = Path::new("/sys/fs/cgroup");
    assert_eq!(
        task_scope_dir(root, 1000, 42, true),
        PathBuf::from(
            "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/nicely_42.slice/nicely-42.scope"
        )
    );
    assert_eq!(
        task_scope_dir(root, 1000, 42, false),
        PathBuf::from(
            "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/nicely-42.scope"
        )
    );

    // cgroup_mem_peak_mb prefers memory.peak, falls back to memory.current, and returns 0 if absent.
    let dir = tempfile::tempdir().unwrap();
    let cg = dir.path().display().to_string();
    assert_eq!(cgroup_mem_peak_mb(&cg), 0);
    std::fs::write(
        dir.path().join("memory.current"),
        format!("{}\n", 80u64 << 20),
    )
    .unwrap();
    assert_eq!(cgroup_mem_peak_mb(&cg), 80);
    std::fs::write(
        dir.path().join("memory.peak"),
        format!("{}\n", 120u64 << 20),
    )
    .unwrap();
    assert_eq!(cgroup_mem_peak_mb(&cg), 120);

    // Sliced run with folded cmem_host > 0 writes CMD's scope peak to history (excluding containers).
    assert_eq!(history_peak_mb(true, 300, 380, 80, false, 600, 200), 80);
    // Container memory never counts as the client's: `--mem 1G --container-mem 8G` killed at the
    // combined cap records twice the client's own cap (1536 MB), not the containers' share.
    assert_eq!(
        history_peak_mb(true, 8192, 13824, 80, true, 13824, 1024),
        3072
    );
    // No client memory granted: still a nonzero floor (the cap's 256 MB minimum headroom).
    assert_eq!(history_peak_mb(true, 8192, 12288, 0, true, 12288, 0), 512);
    // Non-sliced run with folded cmem_host > 0 keeps full process-tree peak (already client-only).
    assert_eq!(history_peak_mb(false, 2048, 1500, 0, false, 3072, 0), 1500);
    // Sliced run without folded cmem_host (cmem_host == 0) keeps the slice peak so undeclared
    // containers still count via history.
    assert_eq!(history_peak_mb(true, 0, 500, 80, false, 750, 500), 500);
    assert_eq!(history_peak_mb(true, 0, 500, 80, true, 750, 500), 1500);
}

#[test]
fn a_wrapper_reads_the_host_pid_its_server_grants_it() {
    // What the server sends is what the wrapper names its slice and scope after.
    let grant = crate::engine::wire::ServerFrame::GrantTask {
        cpus: 1,
        mem_mb: 0,
        cmem_host_mb: 0,
        cmem_vm_mb: 0,
        alone: None,
        asked_client_mb: None,
        mem_ceiling_mb: None,
        host_pid: Some(36780),
    };
    let reply = parse_grant_line(&grant.to_wire()).unwrap();
    assert_eq!(reply.host_pid, Some(36780));
    // An older server says nothing: the wrapper's own pid is the host's then.
    let older = parse_grant_line("GRANT 1 0\n").unwrap();
    assert_eq!(older.host_pid, None);
}

#[test]
fn grant_line_parses_additive_cmem_host_and_hard_cap_follows_booking_path() {
    let basic = |cpus, mem, cmem_host_mb| GrantReply {
        grant: Grant { cpus, mem },
        cmem_host_mb,
        cmem_vm_mb: 0,
        alone: None,
        asked_client_mb: None,
        mem_ceiling_mb: None,
        host_pid: None,
    };
    assert_eq!(parse_grant_line("GRANT 4 1200\n"), Some(basic(4, 1200, 0)));
    assert_eq!(
        parse_grant_line("GRANT 4 1200 cmem_host=300\n"),
        Some(basic(4, 1200, 300))
    );
    assert_eq!(
        parse_grant_line("GRANT 4 1200 cmem_vm=2048\n"),
        Some(GrantReply {
            cmem_vm_mb: 2048,
            ..basic(4, 1200, 0)
        })
    );
    assert_eq!(
        parse_grant_line("GRANT 4 1200 future=1 cmem_host=300\n"),
        Some(basic(4, 1200, 300))
    );
    assert_eq!(
        parse_grant_line(
            "GRANT 2 16000 alone=host asked=20000 budget=16000 asked_client=20000 ceiling=24000\n"
        ),
        Some(GrantReply {
            grant: Grant {
                cpus: 2,
                mem: 16_000,
            },
            cmem_host_mb: 0,
            cmem_vm_mb: 0,
            alone: Some(crate::engine::types::OversizeKind::HostMem {
                asked_mb: 20_000,
                budget_mb: 16_000,
            }),
            asked_client_mb: Some(20_000),
            mem_ceiling_mb: Some(24_000),
            host_pid: None,
        })
    );
    assert_eq!(parse_grant_line("ERR bad\n"), None);

    // Linux task slice (`sliced = true`): slice encloses client + containers, so --container-mem
    // counts as declared memory and the cap is cap_mb(client_mem + cmem_host), bounded by any
    // configured hard ceiling.
    assert_eq!(hard_cap_mb(true, false, 500, 0, None), 0);
    assert_eq!(hard_cap_mb(true, true, 100, 0, None), cap_mb(100));
    assert_eq!(hard_cap_mb(true, true, 100, 300, None), cap_mb(400));
    assert_eq!(hard_cap_mb(true, false, 0, 300, None), cap_mb(300));
    assert_eq!(hard_cap_mb(true, false, 100, 300, None), cap_mb(400));
    // Ceiling bounds slice cap when cap_mb(asked) exceeds ceiling, never below asked.
    assert_eq!(hard_cap_mb(true, true, 20_000, 0, Some(24_000)), 24_000);
    assert_eq!(hard_cap_mb(true, true, 12_000, 8_000, Some(24_000)), 24_000);
    assert_eq!(hard_cap_mb(true, true, 20_000, 0, None), cap_mb(20_000));

    // Non-sliced (`sliced = false`: macOS watchdog, or Linux without a slice): enforcement covers
    // only the client's process tree while containers get `--memory` via NICELY_CONTAINER_ARGS,
    // so the client cap stays cap_mb(client_mem) when client memory was declared, and 0 otherwise.
    assert_eq!(hard_cap_mb(false, false, 500, 0, None), 0);
    assert_eq!(hard_cap_mb(false, true, 100, 0, None), cap_mb(100));
    assert_eq!(hard_cap_mb(false, true, 100, 300, None), cap_mb(100));
    assert_eq!(hard_cap_mb(false, false, 0, 300, None), 0);
    assert_eq!(hard_cap_mb(false, false, 100, 300, None), 0);
    // Non-sliced client cap and container cap are both bounded by a positive ceiling, never by 0.
    assert_eq!(hard_cap_mb(false, true, 1_800, 0, Some(2_000)), 2_000);
    assert_eq!(hard_cap_mb(false, true, 1_800, 0, Some(0)), cap_mb(1_800));
    assert_eq!(container_cap_mb(6_500, 0, Some(8_000)), 8_000);
    assert_eq!(container_cap_mb(6_500, 0, None), cap_mb(6_500));
    assert_eq!(container_cap_mb(0, 2_000, Some(2_000)), 2_000);
    assert_eq!(
        parse_grant_line("GRANT 1 1000 ceiling=0\n"),
        Some(basic(1, 1000, 0))
    );
}

#[test]
fn container_mem_sizing_uses_only_client_only_history_and_keeps_declared_floor() {
    let run = |mb, client_only, killed| history::Run {
        workers: 1,
        mb,
        killed,
        failed: false,
        unmeasured: false,
        client_only,
        dur_ms: 10_000,
        cpu_ms: Some(15_000),
        peak_mc: Some(2000),
        ..Default::default()
    };
    let declared = |mem_fixed, mem_per_worker| Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker,
        mem_fixed,
        mem_cap: None,
    };

    // A history entry with `client_only: false` (containers included, 5354 MB peak) is ignored by
    // `--container-mem` requests. The declared memory wins (or 0 if omitted).
    let prior = [run(5354, false, false)];
    assert_eq!(
        sized(declared(300, 0), &prior, true),
        (declared(300, 0), None)
    );
    assert_eq!(sized(declared(0, 0), &prior, true), (declared(0, 0), None));
    assert_eq!(
        sized(declared(0, 200), &prior, true),
        (declared(0, 200), None)
    );

    // Once a `client_only: true` entry (420 MB) exists, `--container-mem` sizes from
    // ceil(420 * 1.25) = 525 MB and ignores the `client_only: false` entry (5354 MB).
    let mixed = [run(5354, false, false), run(420, true, false)];
    assert_eq!(
        sized(declared(0, 0), &mixed, true),
        (declared(525, 0), Some(525))
    );
    assert_eq!(
        sized(declared(300, 0), &mixed, true),
        (declared(525, 0), Some(525))
    );
    // Declared `--mem` stays a floor when it exceeds the learned 525 MB estimate.
    assert_eq!(
        sized(declared(1000, 0), &mixed, true),
        (declared(1000, 0), Some(525))
    );

    // Non-`--container-mem` requests ignore `client_only: true` entries and size from
    // `client_only: false` entries (ceil(5354 * 1.25) = 6693 MB) so undeclared containers are
    // not under-booked.
    assert_eq!(
        sized(declared(300, 0), &mixed, false),
        (declared(6693, 0), Some(6693))
    );
    assert_eq!(
        sized(declared(300, 0), &[run(420, true, false)], false),
        (declared(300, 0), None)
    );

    // A finished run with `client_only: false` does not settle an OOM kill with
    // `client_only: true`, and vice versa.
    let cross_settled = [run(800, true, true), run(5354, false, false)];
    assert_eq!(history::estimate(&cross_settled, 0, 0, 1, true), Some(1000));
    let cross_settled_rev = [run(6000, false, true), run(420, true, false)];
    assert_eq!(
        history::estimate(&cross_settled_rev, 0, 0, 1, false),
        Some(7500)
    );
}

#[test]
fn client_only_marker_round_trips_through_write_and_load() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mem/key-hash");
    let runs = [
        history::Run {
            workers: 2,
            mb: 5354,
            killed: false,
            failed: false,
            unmeasured: false,
            client_only: false,
            dur_ms: 12_000,
            cpu_ms: Some(18_000),
            peak_mc: Some(2400),
            ..Default::default()
        },
        history::Run {
            workers: 2,
            mb: 420,
            killed: false,
            failed: false,
            unmeasured: false,
            client_only: true,
            dur_ms: 11_000,
            cpu_ms: Some(15_000),
            peak_mc: Some(2000),
            ..Default::default()
        },
        history::Run {
            workers: 4,
            mb: 900,
            killed: true,
            failed: false,
            unmeasured: false,
            client_only: true,
            dur_ms: 5_000,
            cpu_ms: Some(8_000),
            peak_mc: Some(3000),
            ..Default::default()
        },
        history::Run {
            workers: 1,
            mb: 300,
            killed: false,
            failed: true,
            unmeasured: true,
            client_only: true,
            dur_ms: 2_000,
            cpu_ms: None,
            peak_mc: None,
            ..Default::default()
        },
    ];
    for r in runs {
        history::record_to(&file, r);
    }

    let loaded = history::load_from(&file);
    assert_eq!(loaded, runs);
}

#[test]
fn recorded_line_sets_client_only_iff_recorded_peak_excludes_containers() {
    let slice_peak = 5354;
    let command_scope_peak = 420;
    let process_tree_peak = 420;
    let record_line = |mb, client_only| {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mem/entry");
        history::record_to(
            &file,
            history::Run {
                workers: 1,
                mb,
                killed: false,
                failed: false,
                unmeasured: false,
                client_only,
                dur_ms: 1000,
                cpu_ms: Some(1000),
                peak_mc: Some(1000),
                ..Default::default()
            },
        );
        std::fs::read_to_string(&file).unwrap()
    };

    // On a Linux task slice, `history_peak_mb` picks the command's own scope peak when container
    // memory is booked on the host (`cmem_host_mb > 0`), and the full slice peak otherwise.
    // The written history line ends with `client_only` if and only if the recorded peak is that
    // command-only scope peak.
    for (container_mem_mb, cmem_host_mb) in [(8704, 8704), (8704, 0), (0, 0)] {
        let mb = history_peak_mb(
            true,
            cmem_host_mb,
            slice_peak,
            command_scope_peak,
            false,
            1000,
            300,
        );
        let line = record_line(
            mb,
            history_client_only(true, container_mem_mb > 0, cmem_host_mb),
        );
        assert_eq!(
            line.split_whitespace().last() == Some("client_only"),
            mb == command_scope_peak,
            "sliced container_mem_mb={container_mem_mb} cmem_host_mb={cmem_host_mb} line={line:?}"
        );
    }

    // Without a Linux task slice, `history_peak_mb` records the process-tree peak, which excludes
    // containers. The written line ends with `client_only` when container memory was declared.
    for (container_mem_mb, cmem_host_mb) in [(200, 200), (200, 0), (0, 0)] {
        let mb = history_peak_mb(false, cmem_host_mb, process_tree_peak, 0, false, 1000, 300);
        assert_eq!(mb, process_tree_peak);
        let line = record_line(
            mb,
            history_client_only(false, container_mem_mb > 0, cmem_host_mb),
        );
        assert_eq!(
            line.split_whitespace().last() == Some("client_only"),
            container_mem_mb > 0,
            "unsliced container_mem_mb={container_mem_mb} cmem_host_mb={cmem_host_mb} line={line:?}"
        );
    }
}

#[test]
fn oversize_sliced_history_uses_unclamped_container_mem_when_client_fills_budget() {
    // Oversize sliced Linux task: budget 16000 MB, asked 16000 MB client + 4000 MB container.
    // The clamped grant fills the budget with client memory so reply.cmem_host_mb is 0, while
    // container_mem_mb is 4000. History must still record the client's scope peak (1200 MB) with
    // client_only = true rather than the combined slice peak (5000 MB) with client_only = false.
    let reply = GrantReply {
        grant: Grant {
            cpus: 1,
            mem: 16_000,
        },
        cmem_host_mb: 0,
        cmem_vm_mb: 0,
        alone: Some(crate::engine::types::OversizeKind::HostMem {
            asked_mb: 20_000,
            budget_mb: 16_000,
        }),
        asked_client_mb: Some(16_000),
        mem_ceiling_mb: Some(24_000),
        host_pid: None,
    };
    let (mb, client_only) = history_for_run(true, &reply, 4_000, 5_000, 1_200, false, 24_000);
    assert_eq!(mb, 1_200);
    assert!(client_only);
}

#[test]
fn oversize_per_worker_container_mem_uses_unclamped_cmem_for_caps_and_history() {
    // Oversize task with --cpus 4 --mem 500M --container-mem 1000M --container-mem-per-worker 1000M
    // on a 4000 MB budget / 8000 MB ceiling: lowest booking is 500 + (1000 + 1000*4) = 5500 MB,
    // clamped grant is client 500 MB + cmem_host 3500 MB (or 0 when client fills budget).
    let reply = GrantReply {
        grant: Grant { cpus: 4, mem: 500 },
        cmem_host_mb: 3_500,
        cmem_vm_mb: 0,
        alone: Some(crate::engine::types::OversizeKind::HostMem {
            asked_mb: 5_500,
            budget_mb: 4_000,
        }),
        asked_client_mb: Some(500),
        mem_ceiling_mb: Some(8_000),
        host_pid: None,
    };
    let declared_cmem = container_mem_at(1_000, 1_000, reply.grant.cpus);
    let (cap_client, cap_cmem) = effective_grant_mem(&reply, declared_cmem);
    assert_eq!((cap_client, cap_cmem), (500, 5_000));
    assert_eq!(
        hard_cap_mb(true, true, cap_client, cap_cmem, reply.mem_ceiling_mb),
        8_000 // cap_mb(5500) = 8250, bounded by ceiling 8000
    );
    assert_eq!(
        container_cap_mb(cap_cmem, 0, reply.mem_ceiling_mb),
        cap_mb(5_000) // 7500 <= 8000 ceiling
    );
    let (mb, client_only) = history_for_run(true, &reply, declared_cmem, 4_800, 420, false, 8_000);
    assert_eq!(mb, 420);
    assert!(client_only);
}

fn clean_run(workers: usize, mb: u64, dur_ms: u64) -> history::Run {
    history::Run {
        workers,
        mb,
        killed: false,
        failed: false,
        unmeasured: false,
        client_only: false,
        dur_ms,
        cpu_ms: Some(dur_ms),
        peak_mc: Some(workers as u64 * 1000),
        ..Default::default()
    }
}

fn booking(w: Want, width: usize) -> usize {
    pool::mem_for(&w, width)
}

#[test]
fn flat_multi_width_task_bookings_drop_toward_fixed_peak() {
    // Real-world case: platform-frontend-next:ci-integration (`--cpus 3..6 --mem 1G --mem-per-worker 800M`)
    // peaked at 5531 MB at 4 workers and 5452 MB at 6 workers.
    let declared = Want {
        cpu_min: 3,
        cpu_max: 6,
        mem_fixed: 1024,
        mem_per_worker: 800,
        mem_cap: None,
    };
    let h = [clean_run(4, 5531, 450_000), clean_run(6, 5452, 430_000)];
    let (got, _) = sized(declared, &h, false);
    let expected_peak_with_headroom = (5531.0 * history::HEADROOM).ceil() as usize;

    // Booking at 6 drops dramatically from the old single-width over-booking (10120 MB) to the
    // fixed peak + headroom, and never drops below peak * 1.25 or declared floor at any width.
    assert!(
        booking(got, 6) <= expected_peak_with_headroom + 10,
        "flat task should drop toward fixed peak + headroom ({expected_peak_with_headroom}), got {} ({got:?})",
        booking(got, 6)
    );
    for w in declared.cpu_min..=declared.cpu_max {
        assert!(
            booking(got, w) >= booking(declared, w),
            "width {w}: {got:?}"
        );
    }
    assert!(booking(got, 4) >= expected_peak_with_headroom);
    assert!(booking(got, 6) >= expected_peak_with_headroom);

    // Noisy flat task across 4 widths: slope clamps to 0 instead of inflating with width.
    let wide_declared = Want {
        cpu_min: 1,
        cpu_max: 16,
        mem_fixed: 100,
        mem_per_worker: 20,
        mem_cap: None,
    };
    let noisy_flat = [
        clean_run(1, 500, 5_000),
        clean_run(2, 510, 5_000),
        clean_run(4, 490, 5_000),
        clean_run(8, 505, 5_000),
    ];
    let (got_flat, _) = sized(wide_declared, &noisy_flat, false);
    let max_flat_need = (510.0 * history::HEADROOM).ceil() as usize;
    assert!(booking(got_flat, 1) >= max_flat_need);
    assert!(
        booking(got_flat, 16) <= max_flat_need + 50,
        "noisy flat task should stay near {max_flat_need} at width 16, got {} ({got_flat:?})",
        booking(got_flat, 16)
    );
}

#[test]
fn linear_multi_width_task_bookings_match_observed_slope() {
    // Affine scaling: 200 + 100 * w across widths 2, 4, 8 -> with 1.25 headroom: 250 + 125 * w.
    let declared = Want {
        cpu_min: 1,
        cpu_max: 16,
        mem_fixed: 50,
        mem_per_worker: 50,
        mem_cap: None,
    };
    let h = [
        clean_run(2, 400, 10_000),
        clean_run(4, 600, 10_000),
        clean_run(8, 1000, 10_000),
    ];
    let (got, _) = sized(declared, &h, false);
    for &(w, peak) in &[(2usize, 400u64), (4, 600), (8, 1000)] {
        let need = (peak as f64 * history::HEADROOM).ceil() as usize;
        assert!(booking(got, w) >= need, "width {w}: {got:?}");
        assert!(
            booking(got, w) <= need + w,
            "width {w} over-booked: got {} vs need {need} ({got:?})",
            booking(got, w)
        );
    }
    // Extrapolation beyond widest observed width (8 -> 16) follows the fitted slope.
    let expected_at_16 = ((200.0 + 100.0 * 16.0) * history::HEADROOM).ceil() as usize;
    assert!(booking(got, 16) >= expected_at_16);
    assert!(
        booking(got, 16) <= expected_at_16 + 16,
        "width 16 extrapolation drifted: got {} vs {expected_at_16} ({got:?})",
        booking(got, 16)
    );

    // Purely proportional scaling: 400 * w across widths 2 and 6.
    let prop_decl = Want {
        cpu_min: 1,
        cpu_max: 8,
        mem_fixed: 0,
        mem_per_worker: 100,
        mem_cap: None,
    };
    let prop_h = [clean_run(2, 800, 10_000), clean_run(6, 2400, 10_000)];
    let (got_prop, _) = sized(prop_decl, &prop_h, false);
    assert!(booking(got_prop, 2) >= 1000);
    assert!(booking(got_prop, 6) >= 3000);
    assert!(booking(got_prop, 8) >= 4000);
    assert!(
        booking(got_prop, 8) <= 4010,
        "proportional task over-booked at 8: {got_prop:?}"
    );
}

#[test]
fn single_width_history_matches_conservative_per_worker_formula_exactly() {
    let declared = Want {
        cpu_min: 3,
        cpu_max: 6,
        mem_fixed: 1024,
        mem_per_worker: 800,
        mem_cap: None,
    };
    // Multiple clean runs, all at the same width (4).
    let h = [
        clean_run(4, 5000, 10_000),
        clean_run(4, 5531, 10_000),
        clean_run(4, 5200, 10_000),
    ];
    let (got, est) = sized(declared, &h, false);
    let legacy = history::estimate(
        &h,
        declared.mem_fixed,
        declared.mem_per_worker,
        declared.cpu_max,
        false,
    );
    assert_eq!(est, legacy);
    assert_eq!(got.mem_fixed, declared.mem_fixed);
    assert_eq!(
        got.mem_per_worker,
        declared.mem_per_worker.max(legacy.unwrap())
    );
}

#[test]
fn multi_width_fit_respects_all_exclusions() {
    let declared = Want {
        cpu_min: 2,
        cpu_max: 8,
        mem_fixed: 500,
        mem_per_worker: 100,
        mem_cap: None,
    };
    let single_clean = clean_run(4, 4000, 10_000);
    let (single_got, _) = sized(declared, &[single_clean], false);

    // 1. Short run (< 400 ms) at a second width does NOT trigger the multi-width fit.
    let short_wide = clean_run(8, 100, 399);
    let (with_short, _) = sized(declared, &[single_clean, short_wide], false);
    assert_eq!(
        with_short, single_got,
        "short run should not trigger multi-width fit"
    );

    // 2. Failed run at a second width does NOT trigger the multi-width fit.
    let mut failed_wide = clean_run(8, 100, 10_000);
    failed_wide.failed = true;
    let (with_failed, _) = sized(declared, &[single_clean, failed_wide], false);
    assert_eq!(
        with_failed, single_got,
        "failed run should not trigger multi-width fit"
    );

    // 3. Killed run at a second width does NOT trigger the multi-width fit.
    let mut killed_wide = clean_run(8, 4000, 10_000);
    killed_wide.killed = true;
    let (with_killed, _) = sized(declared, &[single_clean, killed_wide], false);
    assert_eq!(
        with_killed, single_got,
        "killed run should not trigger multi-width fit"
    );

    // 4. Unmeasured run at a second width is completely excluded.
    let mut unmeasured_wide = clean_run(8, 99_999, 10_000);
    unmeasured_wide.unmeasured = true;
    let (with_unmeasured, _) = sized(declared, &[single_clean, unmeasured_wide], false);
    assert_eq!(
        with_unmeasured, single_got,
        "unmeasured run should be excluded"
    );

    // 5. Opposite `client_only` marking is excluded from both fitting and floors.
    let mut marked_wide = clean_run(8, 99_999, 10_000);
    marked_wide.client_only = true;
    let (with_marked, _) = sized(declared, &[single_clean, marked_wide], false);
    assert_eq!(
        with_marked, single_got,
        "opposite client_only run should be excluded"
    );

    // Now test exclusions alongside a genuine 2-width clean fit (4 -> 1000, 8 -> 2000).
    let base_fit = [clean_run(4, 1000, 10_000), clean_run(8, 2000, 10_000)];
    let (fit_got, _) = sized(declared, &base_fit, false);

    // A high failed run acts as a floor without distorting the fit into a flat line below it.
    let mut high_failed = clean_run(4, 3000, 10_000);
    high_failed.failed = true;
    let (with_high_failed, _) = sized(declared, &[base_fit[0], base_fit[1], high_failed], false);
    let failed_need = (3000.0 * history::HEADROOM).ceil() as usize;
    assert!(booking(with_high_failed, 4) >= failed_need);
    assert!(booking(with_high_failed, 8) >= failed_need);

    // An unsettled killed run acts as a floor until a later clean run at <= killed.workers settles it.
    let mut unsettled_kill = clean_run(4, 4000, 10_000);
    unsettled_kill.killed = true;
    let kill_need = (4000.0 * history::HEADROOM).ceil() as usize;
    let (with_unsettled, _) = sized(declared, &[base_fit[0], base_fit[1], unsettled_kill], false);
    assert!(booking(with_unsettled, 4) >= kill_need);
    // Settling at width 8 does NOT settle a kill at width 4; settling at width 4 DOES.
    let (not_settled, _) = sized(declared, &[base_fit[0], unsettled_kill, base_fit[1]], false);
    assert!(booking(not_settled, 4) >= kill_need);
    let (settled, _) = sized(declared, &[base_fit[1], unsettled_kill, base_fit[0]], false);
    assert_eq!(
        settled, fit_got,
        "settled kill should drop back to clean fit"
    );

    // Unmeasured and opposite-marking high peaks do NOT raise the multi-width fit.
    let (with_unmeasured_fit, _) = sized(
        declared,
        &[base_fit[0], base_fit[1], unmeasured_wide],
        false,
    );
    assert_eq!(with_unmeasured_fit, fit_got);
    let (with_marked_fit, _) = sized(declared, &[base_fit[0], base_fit[1], marked_wide], false);
    assert_eq!(with_marked_fit, fit_got);

    // Symmetric `client_only == true` multi-width fit ignores unmarked (`client_only == false`) runs.
    let mut c4 = clean_run(4, 1000, 10_000);
    c4.client_only = true;
    let mut c8 = clean_run(8, 2000, 10_000);
    c8.client_only = true;
    let unmarked_spike = clean_run(4, 90_000, 10_000);
    let (marked_only_got, _) = sized(declared, &[c4, c8], true);
    let (marked_with_unmarked_got, _) = sized(declared, &[c4, c8, unmarked_spike], true);
    assert_eq!(marked_with_unmarked_got, marked_only_got);
    assert_eq!(marked_only_got, fit_got);
}

#[test]
fn multi_width_fit_respects_declared_floors_across_declared_range() {
    // Over-declared task: declared booking exceeds fit at every width -> declaration unchanged.
    let over = Want {
        cpu_min: 2,
        cpu_max: 8,
        mem_fixed: 2000,
        mem_per_worker: 500,
        mem_cap: None,
    };
    let small_h = [clean_run(2, 300, 5_000), clean_run(8, 600, 5_000)];
    let (got_over, _) = sized(over, &small_h, false);
    assert_eq!(got_over, over);

    // Crossing case 1: flat fit (2500 MB) exceeds declaration at low widths, declaration exceeds at high widths.
    let cross1 = Want {
        cpu_min: 3,
        cpu_max: 10,
        mem_fixed: 1000,
        mem_per_worker: 300, // D(3)=1900, D(10)=4000
        mem_cap: None,
    };
    let flat_h = [clean_run(4, 2000, 5_000), clean_run(6, 2000, 5_000)];
    let (got_cross1, _) = sized(cross1, &flat_h, false);
    for w in cross1.cpu_min..=cross1.cpu_max {
        assert!(
            booking(got_cross1, w) >= booking(cross1, w),
            "crossing1 fell below declared floor at w={w}: {got_cross1:?}"
        );
        assert!(
            booking(got_cross1, w) >= (2000.0 * history::HEADROOM).ceil() as usize,
            "crossing1 fell below observed peak*1.25 at w={w}: {got_cross1:?}"
        );
    }
    assert!(
        booking(got_cross1, 10) <= booking(cross1, 10) + 10,
        "crossing1 should stay near declared floor at hi: {got_cross1:?}"
    );

    // Crossing case 2: declaration exceeds fit at low width, steeper fit exceeds declaration at high width.
    let cross2 = Want {
        cpu_min: 1,
        cpu_max: 32,
        mem_fixed: 300,
        mem_per_worker: 60, // D(1)=360, D(32)=2220
        mem_cap: None,
    };
    let steep_h = [clean_run(1, 222, 5_000), clean_run(13, 858, 5_000)];
    let (got_cross2, _) = sized(cross2, &steep_h, false);
    for w in cross2.cpu_min..=cross2.cpu_max {
        assert!(
            booking(got_cross2, w) >= booking(cross2, w),
            "crossing2 fell below declared floor at w={w}: {got_cross2:?}"
        );
    }
    assert!(booking(got_cross2, 13) >= (858.0 * history::HEADROOM).ceil() as usize);
    // Old single-width over-booked 300 + 32*266 = 8812 MB at width 32; new fit stays near ~2350 MB.
    assert!(
        booking(got_cross2, 32) < 3000,
        "crossing2 over-booked at 32: {} ({got_cross2:?})",
        booking(got_cross2, 32)
    );
}

#[test]
fn multi_width_fit_preserves_declared_floor_below_lo() {
    // Steep fit with lo > 1: pure linear fit 0 + 500*w covers D on [4, 8], but drops to 500 MB
    // at width 1 (< D(1) = 1100 MB). Sizing must keep booking(w) >= D(w) across all of 1..=8.
    let declared = Want {
        cpu_min: 4,
        cpu_max: 8,
        mem_fixed: 1000,
        mem_per_worker: 100,
        mem_cap: None,
    };
    let runs = [clean_run(4, 1600, 10_000), clean_run(8, 3200, 10_000)];
    let (got, _) = sized(declared, &runs, false);
    for w in 1..=declared.cpu_max {
        assert!(
            booking(got, w) >= booking(declared, w),
            "steep fit fell below declared floor at w={w}: {got:?}"
        );
    }
    let need_4 = (1600.0 * history::HEADROOM).ceil() as usize;
    let need_8 = (3200.0 * history::HEADROOM).ceil() as usize;
    assert!(booking(got, 4) >= need_4);
    assert!(booking(got, 8) >= need_8);
    assert!(
        booking(got, 8) <= need_8 + declared.cpu_max,
        "steep fit over-booked at hi: got {} vs need {need_8} ({got:?})",
        booking(got, 8)
    );

    // An active floor run below lo (width 2) must still be covered at its own width when clamped.
    let mut below_lo_failed = clean_run(2, 1800, 10_000);
    below_lo_failed.failed = true;
    let (got_with_below, _) = sized(declared, &[runs[0], runs[1], below_lo_failed], false);
    let need_2 = (1800.0 * history::HEADROOM).ceil() as usize;
    assert!(
        booking(got_with_below, 2) >= need_2,
        "below-lo active floor run not covered at w=2: got {} < {need_2} ({got_with_below:?})",
        booking(got_with_below, 2)
    );
    for w in 1..=declared.cpu_max {
        assert!(booking(got_with_below, w) >= booking(declared, w));
    }

    // Rigid range lo == hi > 1 with a steep fit must also hold D(w) across 1..=hi.
    let rigid = Want {
        cpu_min: 4,
        cpu_max: 4,
        mem_fixed: 1000,
        mem_per_worker: 100,
        mem_cap: None,
    };
    let rigid_runs = [clean_run(2, 800, 10_000), clean_run(4, 1600, 10_000)];
    let (got_rigid, _) = sized(rigid, &rigid_runs, false);
    for w in 1..=rigid.cpu_max {
        assert!(
            booking(got_rigid, w) >= booking(rigid, w),
            "rigid lo==hi>1 fell below declared floor at w={w}: {got_rigid:?}"
        );
    }
    let rigid_need_2 = (800.0 * history::HEADROOM).ceil() as usize;
    let rigid_need_4 = (1600.0 * history::HEADROOM).ceil() as usize;
    assert!(booking(got_rigid, 2) >= rigid_need_2);
    assert!(booking(got_rigid, 4) >= rigid_need_4);
    assert!(
        booking(got_rigid, 4) <= rigid_need_4 + rigid.cpu_max,
        "rigid lo==hi>1 over-booked at hi: got {} vs need {rigid_need_4} ({got_rigid:?})",
        booking(got_rigid, 4)
    );

    // Crossing steep fit with lo > 1 (D > L at lo, L > D at hi): secant over [lo, hi] would drop
    // below D(1), so [1, hi] secant keeps every width in 1..=hi at or above D(w).
    let crossing_steep = Want {
        cpu_min: 3,
        cpu_max: 6,
        mem_fixed: 1024,
        mem_per_worker: 600,
        mem_cap: None,
    };
    let crossing_runs = [clean_run(4, 192, 10_000), clean_run(6, 4130, 10_000)];
    let (got_crossing, _) = sized(crossing_steep, &crossing_runs, false);
    for w in 1..=crossing_steep.cpu_max {
        assert!(
            booking(got_crossing, w) >= booking(crossing_steep, w),
            "crossing steep fit fell below declared floor at w={w}: {got_crossing:?}"
        );
    }
    assert!(booking(got_crossing, 6) >= (4130.0 * history::HEADROOM).ceil() as usize);
}

#[test]
fn no_server_fallback_grant_never_books_below_declared_at_off_cpus() {
    // 1. --off-cpus below lo with a steep fit.
    let steep_decl = Want {
        cpu_min: 4,
        cpu_max: 8,
        mem_fixed: 1000,
        mem_per_worker: 100,
        mem_cap: None,
    };
    let steep_runs = [clean_run(4, 1600, 10_000), clean_run(8, 3200, 10_000)];
    let (steep_sized, _) = sized(steep_decl, &steep_runs, false);
    let (below, below_cmem) = fallback_grant(&steep_sized, &steep_decl, 200, 400, 1);
    assert_eq!(below.cpus, 1);
    assert_eq!(below_cmem, 600);
    assert!(
        below.mem >= booking(steep_decl, 1),
        "fallback below lo dropped under declared: {below:?}"
    );
    assert!(below.mem >= booking(steep_sized, 1));

    // 2. --off-cpus above hi with a flat fit (where fitted slope is 0 < declared mem_per_worker).
    let flat_decl = Want {
        cpu_min: 2,
        cpu_max: 4,
        mem_fixed: 500,
        mem_per_worker: 500,
        mem_cap: None,
    };
    let flat_runs = [clean_run(2, 2000, 10_000), clean_run(4, 2000, 10_000)];
    let (flat_sized, _) = sized(flat_decl, &flat_runs, false);
    let (above_flat, above_flat_cmem) = fallback_grant(&flat_sized, &flat_decl, 300, 500, 16);
    assert_eq!(above_flat.cpus, 16);
    assert_eq!(above_flat_cmem, 300 + 500 * 16);
    assert!(
        above_flat.mem >= booking(flat_decl, 16),
        "fallback above hi (flat fit) dropped under declared: {above_flat:?}"
    );
    assert!(above_flat.mem >= booking(flat_sized, 16));

    // 3. --off-cpus above hi with a crossing secant whose slope is below declared mem_per_worker.
    let cross_decl = Want {
        cpu_min: 3,
        cpu_max: 10,
        mem_fixed: 1000,
        mem_per_worker: 300,
        mem_cap: None,
    };
    let cross_runs = [clean_run(4, 2000, 10_000), clean_run(6, 2000, 10_000)];
    let (cross_sized, _) = sized(cross_decl, &cross_runs, false);
    let (above_cross, above_cross_cmem) = fallback_grant(&cross_sized, &cross_decl, 0, 250, 12);
    assert_eq!(above_cross.cpus, 12);
    assert_eq!(above_cross_cmem, 250 * 12);
    assert!(
        above_cross.mem >= booking(cross_decl, 12),
        "fallback above hi (crossing secant) dropped under declared: {above_cross:?}"
    );
    assert!(above_cross.mem >= booking(cross_sized, 12));

    // 4. --off-cpus above hi when the learned booking exceeds declared: keeps the higher learned booking.
    let small_decl = Want {
        cpu_min: 2,
        cpu_max: 4,
        mem_fixed: 100,
        mem_per_worker: 100,
        mem_cap: None,
    };
    let growing_runs = [clean_run(2, 800, 10_000), clean_run(4, 1600, 10_000)];
    let (growing_sized, _) = sized(small_decl, &growing_runs, false);
    let (above_growing, above_growing_cmem) = fallback_grant(&growing_sized, &small_decl, 0, 0, 8);
    assert_eq!(above_growing.cpus, 8);
    assert_eq!(above_growing_cmem, 0);
    assert!(above_growing.mem >= booking(growing_sized, 8));
    assert!(above_growing.mem > booking(small_decl, 8));
}

#[test]
fn container_mem_per_worker_composes_linear_cap_and_client_only_history() {
    // Evaluate C(w) = Cfix + Cpw*w across widths (both Cpw-only and Cfix+Cpw) and verify
    // sliced hard_cap_mb uses cap_mb(client(w) + C(w)) while non-sliced stays client-only.
    let client_w = |w: usize| 200 + 100 * w;
    for (cfix, cpw, client_declared) in [(0, 600, false), (400, 600, true)] {
        for w in [1usize, 6, 12] {
            let cmem = container_mem_at(cfix, cpw, w);
            assert_eq!(cmem, cfix + cpw * w);
            let client = if client_declared { client_w(w) } else { 0 };
            assert_eq!(
                hard_cap_mb(true, client_declared, client, cmem, None),
                cap_mb(client + cmem),
                "sliced cap at w={w} ({cfix}+{cpw}*w)"
            );
            assert_eq!(
                hard_cap_mb(false, client_declared, client, cmem, None),
                if client_declared { cap_mb(client) } else { 0 },
                "unsliced cap at w={w} ({cfix}+{cpw}*w)"
            );
            // Both Cpw-only and Cfix+Cpw mark history client_only and record scope_peak when sliced.
            let declared = cfix > 0 || cpw > 0;
            assert!(history_client_only(true, declared, cmem));
            assert_eq!(
                history_peak_mb(true, cmem, 4500, 180, false, cap_mb(client + cmem), client),
                180
            );
        }
    }
}

mod fit_proptests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    fn arb_run() -> impl Strategy<Value = history::Run> {
        (
            1usize..=20,
            0u64..=10_000,
            prop_oneof![
                6 => Just((false, false)),
                2 => Just((false, true)),
                2 => Just((true, false)),
            ],
            prop_oneof![8 => Just(false), 2 => Just(true)],
            any::<bool>(),
            prop_oneof![
                2 => 0u64..400,
                8 => 400u64..60_000,
            ],
        )
            .prop_map(
                |(workers, mb, (killed, failed), unmeasured, client_only, dur_ms)| history::Run {
                    workers,
                    mb,
                    killed,
                    failed,
                    unmeasured,
                    client_only,
                    dur_ms,
                    cpu_ms: Some(dur_ms),
                    peak_mc: Some(workers as u64 * 1000),
                    ..Default::default()
                },
            )
    }

    proptest! {
        #[test]
        fn multi_width_sizing_satisfies_hard_invariant_and_declared_floors(
            lo in 1usize..=12,
            span in 0usize..=20,
            mem_fixed in 0usize..=4000,
            mem_per_worker in 1usize..=2000,
            client_only in any::<bool>(),
            runs in proptest::collection::vec(arb_run(), 2..=10),
        ) {
            let hi = lo + span;
            let declared = Want {
                cpu_min: lo,
                cpu_max: hi,
                mem_fixed,
                mem_per_worker,
                mem_cap: None,
            };
            let (got, _) = sized(declared, &runs, client_only);
            prop_assert_eq!(got.mem_cap, None, "declared --mem-per-worker must never set mem_cap");
            prop_assert!(
                mem_cap_key(&got).is_empty(),
                "declared --mem-per-worker WANT line must never carry mem_cap_mb"
            );

            // Declared floor must hold at every width in 1..=hi (covering clamped < lo grants too).
            for w in 1..=hi {
                prop_assert!(
                    booking(got, w) >= booking(declared, w),
                    "booking({})={} < declared {} (got={got:?}, declared={declared:?})",
                    w, booking(got, w), booking(declared, w)
                );
            }

            // Collect eligible runs matching this request's `client_only` marking.
            let eligible: Vec<&history::Run> = runs
                .iter()
                .filter(|r| !r.unmeasured && r.mb > 0 && r.client_only == client_only)
                .collect();

            // Count distinct clean widths meeting MIN_MEM_EVIDENCE_MS.
            let clean_widths: BTreeSet<usize> = eligible
                .iter()
                .filter(|r| !r.killed && !r.failed && r.dur_ms >= 400)
                .map(|r| r.workers.max(1))
                .collect();

            if clean_widths.len() >= 2 {
                let settled = |i: usize| {
                    eligible[i + 1..]
                        .iter()
                        .any(|n| !n.killed && !n.failed && n.workers <= eligible[i].workers)
                };
                let active: Vec<&history::Run> = eligible
                    .iter()
                    .enumerate()
                    .filter(|&(i, r)| !r.killed || !settled(i))
                    .map(|(_, r)| *r)
                    .collect();

                // Hard invariant at every width in 1..=hi (including grants clamped below lo):
                // booking(w) >= ceil(max_{r in active, r.workers <= w} r.mb * HEADROOM).
                for w in 1..=hi {
                    if let Some(max_peak) = active
                        .iter()
                        .filter(|r| r.workers.max(1) <= w)
                        .map(|r| r.mb)
                        .max()
                    {
                        let need = (max_peak as f64 * history::HEADROOM).ceil() as usize;
                        prop_assert!(
                            booking(got, w) >= need,
                            "invariant violated at w={w}: booking={} < need={need} (max_peak={max_peak}, got={got:?})",
                            booking(got, w)
                        );
                    }
                }

                // Beyond the widest observed active width within 1..=hi, booking never drops
                // below that widest observed peak * HEADROOM.
                if let Some(&widest_w) = active
                    .iter()
                    .map(|r| &r.workers)
                    .filter(|&&rw| rw.max(1) <= hi)
                    .max()
                {
                    let widest_peak = active
                        .iter()
                        .filter(|r| r.workers == widest_w)
                        .map(|r| r.mb)
                        .max()
                        .unwrap();
                    let need = (widest_peak as f64 * history::HEADROOM).ceil() as usize;
                    for extra in 0..=4 {
                        let w = widest_w.max(1) + extra;
                        prop_assert!(
                            booking(got, w) >= need,
                            "extrapolation violated at w={w}: booking={} < need={need}",
                            booking(got, w)
                        );
                    }
                }
            }
        }

        #[test]
        fn undeclared_multi_width_sizing_satisfies_floor_cap_and_span_gate(
            lo in 1usize..=12,
            span in 1usize..=20,
            client_only in any::<bool>(),
            runs in proptest::collection::vec(arb_run(), 1..=10),
        ) {
            let hi = lo + span;
            let undeclared = Want {
                cpu_min: lo,
                cpu_max: hi,
                mem_fixed: 0,
                mem_per_worker: 0,
                mem_cap: None,
            };
            let (got, _) = sized(undeclared, &runs, client_only);

            let eligible: Vec<&history::Run> = runs
                .iter()
                .filter(|r| !r.unmeasured && r.mb > 0 && r.client_only == client_only)
                .collect();
            let fit_points: Vec<(usize, u64)> = eligible
                .iter()
                .filter(|r| !r.killed && !r.failed && r.dur_ms >= history::MIN_MEM_EVIDENCE_MS)
                .map(|r| (r.workers.max(1), r.mb))
                .collect();

            let w_min = fit_points.iter().map(|&(w, _)| w).min();
            let w_max = fit_points.iter().map(|&(w, _)| w).max();
            let qualifies = match (w_min, w_max) {
                (Some(mn), Some(mx)) => mx >= mn.saturating_mul(2),
                _ => false,
            };

            if !qualifies {
                let expected = history::estimate(&runs, 0, 0, hi, client_only).unwrap_or(0);
                prop_assert_eq!(got.mem_per_worker, 0);
                prop_assert_eq!(got.mem_fixed, expected);
                prop_assert_eq!(got.mem_cap, None);
            } else {
                let w_max = w_max.unwrap();
                let cap_w = w_max.saturating_mul(2);
                let (f_raw, p_raw) = history::fit_upper_envelope(&fit_points).unwrap();
                let f_fit = f_raw * history::HEADROOM;
                let p_fit = p_raw * history::HEADROOM;
                let fit_at_w_max = f_fit + p_fit * w_max as f64;

                // Independently collect active floor runs directly from the raw ring by scanning
                // newest-to-oldest and tracking the narrowest later clean measured run.
                let mut active_floors: Vec<(usize, usize)> = Vec::new();
                let mut min_later_clean_w: Option<usize> = None;
                for r in runs.iter().rev() {
                    if r.unmeasured || r.mb == 0 || r.client_only != client_only {
                        continue;
                    }
                    let need = (r.mb as f64 * history::HEADROOM).ceil() as usize;
                    if r.killed {
                        if min_later_clean_w.is_none_or(|w| w > r.workers) {
                            active_floors.push((r.workers.max(1), need));
                        }
                    } else {
                        active_floors.push((r.workers.max(1), need));
                        if !r.failed {
                            min_later_clean_w =
                                Some(min_later_clean_w.map_or(r.workers, |m| m.min(r.workers)));
                        }
                    }
                }
                let flat_need = active_floors
                    .iter()
                    .map(|&(_, need)| need)
                    .max()
                    .unwrap_or(0);

                // Per-run floor holds for every active floor run at its own width w_r <= hi
                // (and, since booking is non-decreasing, at every width in w_r..=hi).
                for &(w_r, need) in &active_floors {
                    if w_r <= hi {
                        prop_assert!(
                            booking(got, w_r) >= need,
                            "floor violated at w={w_r}: booking={} < need={need} (got={got:?})",
                            booking(got, w_r)
                        );
                    }
                }

                // Cap presence & invariance at/below 2*W:
                // - When 2*W >= hi or the fitted slope is 0, no cap is emitted.
                // - The cap never lowers a booking at or below 2*W.
                if cap_w >= hi || got.mem_per_worker == 0 {
                    prop_assert_eq!(got.mem_cap, None);
                } else {
                    prop_assert!(got.mem_cap.is_some());
                }
                for w in 1..=cap_w.min(hi) {
                    let uncapped = got
                        .mem_fixed
                        .saturating_add(w.saturating_mul(got.mem_per_worker));
                    prop_assert_eq!(
                        booking(got, w),
                        uncapped,
                        "cap lowered booking at w={} <= 2*W={}: got={:?}",
                        w,
                        cap_w,
                        got
                    );
                }

                // Rule 4: never below flat at w >= W, never above the linear extrapolation cap
                // max(flat, fit(W)) + p_fit * (w - W) at w > W, and held flat at <= max(flat, line(2W))
                // beyond 2*W when 2*W < hi.
                let anchor_f64 = (flat_need as f64).max(fit_at_w_max);
                let line_at_2w = got
                    .mem_fixed
                    .saturating_add(cap_w.saturating_mul(got.mem_per_worker));
                let hold_bound = flat_need.max(line_at_2w);
                let top = hi.max(w_max + 4);
                for w in w_max..=top {
                    prop_assert!(
                        booking(got, w) >= flat_need,
                        "below flat at w={w} >= W={w_max}: booking={} < flat={flat_need} (got={got:?})",
                        booking(got, w)
                    );
                    if w > w_max {
                        let cap = (anchor_f64 + p_fit * (w - w_max) as f64).ceil() as usize;
                        prop_assert!(
                            booking(got, w) <= cap,
                            "extrapolation cap exceeded at w={w} > W={w_max}: booking={} > cap={cap} (got={got:?})",
                            booking(got, w)
                        );
                    }
                    if cap_w < hi && w > cap_w {
                        prop_assert!(
                            booking(got, w) <= hold_bound,
                            "2*W hold-flat exceeded at w={w} > 2*W={cap_w}: booking={} > {hold_bound} (got={got:?})",
                            booking(got, w)
                        );
                        prop_assert_eq!(
                            booking(got, w),
                            booking(got, cap_w),
                            "beyond 2*W={} booking must hold flat at line(2W) (w={}, got={:?})",
                            cap_w,
                            w,
                            got
                        );
                    }
                }
            }
        }

        #[test]
        fn fixed_width_undeclared_keeps_pre_change_flat_estimate(
            cpus in 1usize..=32,
            client_only in any::<bool>(),
            runs in proptest::collection::vec(arb_run(), 0..=10),
        ) {
            let fixed = Want {
                cpu_min: cpus,
                cpu_max: cpus,
                mem_fixed: 0,
                mem_per_worker: 0,
                mem_cap: None,
            };
            let (got, hist_mb) = sized(fixed, &runs, client_only);
            let pre_est = history::estimate(&runs, 0, 0, cpus, client_only);
            prop_assert_eq!(
                got.mem_per_worker,
                0,
                "fixed-width undeclared must stay flat: {:?}",
                got
            );
            prop_assert_eq!(got.mem_fixed, pre_est.unwrap_or(0));
            prop_assert_eq!(got.mem_cap, None);
            prop_assert_eq!(hist_mb, pre_est);
            prop_assert_eq!(booking(got, cpus), pre_est.unwrap_or(0));
        }
    }
}

#[test]
fn undeclared_bursty_build_tightens_narrow_and_covers_wide() {
    let want = Want {
        cpu_min: 4,
        cpu_max: 32,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };

    // Real audit numbers (bursty-build, 4..32) before its first w=31 run:
    // flat booking was ceil(1747 * 1.25) = 2184 MB (over-booked at w=4, under-booked at w=31).
    let pre_wide = [
        clean_run(4, 686, 67_162),
        clean_run(16, 1747, 25_379),
        clean_run(4, 781, 39_794),
    ];
    let flat_pre = (1747.0 * history::HEADROOM).ceil() as usize;
    let (got_pre, _) = sized(want, &pre_wide, false);
    assert!(
        got_pre.mem_per_worker > 0,
        "scaling fixture should fit a positive slope: {got_pre:?}"
    );
    assert!(
        booking(got_pre, 4) < flat_pre,
        "narrow width should tighten below flat {flat_pre}: {got_pre:?}"
    );
    assert!(
        booking(got_pre, 4) >= (781.0 * history::HEADROOM).ceil() as usize,
        "narrow width must still cover w=4 peak * 1.25: {got_pre:?}"
    );
    assert!(
        booking(got_pre, 16) >= flat_pre,
        "widest observed width must stay at or above flat {flat_pre}: {got_pre:?}"
    );
    assert!(
        booking(got_pre, 31) > 3072,
        "first wide w=31 run must cover the 3072 MB peak (flat {flat_pre} under-booked it): got {}",
        booking(got_pre, 31)
    );

    // Full ring for bursty-build after w=31 and subsequent runs: flat was 3840 MB at every width.
    let full_ring = [
        clean_run(4, 686, 67_162),
        clean_run(16, 1747, 25_379),
        clean_run(4, 781, 39_794),
        clean_run(31, 3072, 26_377),
        clean_run(10, 1497, 37_280),
        clean_run(16, 1954, 14_533),
        clean_run(16, 1909, 21_475),
    ];
    let flat_full = (3072.0 * history::HEADROOM).ceil() as usize;
    let (got_full, _) = sized(want, &full_ring, false);
    assert!(
        booking(got_full, 4) < flat_full / 2,
        "narrow w=4 booking should be under half of flat {flat_full}, got {}",
        booking(got_full, 4)
    );
    for run in &full_ring {
        let need = (run.mb as f64 * history::HEADROOM).ceil() as usize;
        assert!(
            booking(got_full, run.workers) >= need,
            "ring entry w={} peak={} not covered: got {} < {need}",
            run.workers,
            run.mb,
            booking(got_full, run.workers)
        );
    }
    assert!(booking(got_full, 31) >= flat_full);
    assert!(booking(got_full, 32) >= flat_full);

    // Second scaling fixture (scaling-suite, 4..31): flat was ceil(3082 * 1.25) = 3853 MB.
    let suite_want = Want {
        cpu_min: 4,
        cpu_max: 31,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };
    let scaling_suite = [
        clean_run(6, 792, 23_202),
        clean_run(26, 2717, 19_654),
        clean_run(5, 673, 7_332),
        clean_run(18, 1918, 3_268),
        clean_run(30, 3082, 3_665),
    ];
    let flat_suite = (3082.0 * history::HEADROOM).ceil() as usize;
    let (got_suite, _) = sized(suite_want, &scaling_suite, false);
    assert!(
        booking(got_suite, 4) < flat_suite / 4,
        "scaling-suite w=4 should tighten sharply from flat {flat_suite}, got {}",
        booking(got_suite, 4)
    );
    assert!(booking(got_suite, 30) >= flat_suite);
    assert!(booking(got_suite, 31) >= flat_suite);
}

#[test]
fn undeclared_flat_check_stays_flat() {
    // Real audit numbers (flat-check, 1..32): flat peaks 706..802 MB across widths 6..32.
    let check_want = Want {
        cpu_min: 1,
        cpu_max: 32,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };
    let flat_check = [
        clean_run(10, 727, 5_085),
        clean_run(6, 717, 20_553),
        clean_run(10, 723, 8_532),
        clean_run(10, 720, 10_035),
        clean_run(10, 728, 10_787),
        clean_run(8, 706, 12_869),
        clean_run(8, 710, 11_431),
        clean_run(8, 711, 21_853),
        clean_run(32, 802, 10_708),
        clean_run(12, 781, 8_134),
    ];
    let flat_check_need = (802.0 * history::HEADROOM).ceil() as usize;
    let (got_check, _) = sized(check_want, &flat_check, false);
    assert!(
        booking(got_check, 1) >= (717.0 * history::HEADROOM).ceil() as usize,
        "flat-check w=1 should stay near flat: {got_check:?}"
    );
    assert!(
        booking(got_check, 32) <= flat_check_need + 32,
        "flat-check w=32 should stay near flat {flat_check_need}: got {} ({got_check:?})",
        booking(got_check, 32)
    );
    assert!(
        booking(got_check, 32) - booking(got_check, 1) <= 64,
        "flat-check spread across 1..32 should remain nearly flat: {got_check:?}"
    );

    // Strictly flat / non-growing fixture (flat-worker-suite, 1..8): slope clamps to 0.
    let worker_want = Want {
        cpu_min: 1,
        cpu_max: 8,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };
    let flat_worker = [
        clean_run(8, 3277, 75_656),
        clean_run(8, 3734, 76_709),
        clean_run(4, 3551, 142_495),
        clean_run(4, 3941, 96_647),
        clean_run(1, 3754, 246_865),
        clean_run(4, 4040, 88_599),
    ];
    let flat_worker_need = (4040.0 * history::HEADROOM).ceil() as usize;
    let (got_worker, _) = sized(worker_want, &flat_worker, false);
    assert_eq!(got_worker.mem_per_worker, 0, "flat fixture must stay flat");
    assert_eq!(booking(got_worker, 1), flat_worker_need);
    assert_eq!(booking(got_worker, 8), flat_worker_need);
}

#[test]
fn undeclared_falls_back_on_single_width_and_sub_2x_span() {
    let want = Want {
        cpu_min: 1,
        cpu_max: 32,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };

    // 1. Single distinct clean width falls back to flat max * 1.25.
    let single = [clean_run(4, 800, 10_000), clean_run(4, 960, 10_000)];
    let (got_single, est_single) = sized(want, &single, false);
    let legacy_single = history::estimate(&single, 0, 0, want.cpu_max, false);
    assert_eq!(got_single.mem_per_worker, 0);
    assert_eq!(got_single.mem_fixed, legacy_single.unwrap());
    assert_eq!(est_single, legacy_single);

    // Non-clean second width (short < 400ms, failed, killed, unmeasured) does not unlock fit.
    let short_wide = clean_run(16, 1600, 399);
    let mut failed_wide = clean_run(16, 1600, 10_000);
    failed_wide.failed = true;
    let mut killed_wide = clean_run(16, 3200, 10_000);
    killed_wide.killed = true;
    let mut unmeasured_wide = clean_run(16, 9999, 10_000);
    unmeasured_wide.unmeasured = true;
    for extra in [short_wide, failed_wide, killed_wide, unmeasured_wide] {
        let ring = [single[0], extra];
        let (got, est) = sized(want, &ring, false);
        let legacy = history::estimate(&ring, 0, 0, want.cpu_max, false);
        assert_eq!(
            got.mem_per_worker, 0,
            "ineligible run must not unlock fit: {extra:?}"
        );
        assert_eq!(got.mem_fixed, legacy.unwrap());
        assert_eq!(est, legacy);
    }

    // 2. Span strictly under 2x falls back to flat max * 1.25.
    for (w_lo, w_hi) in [(4usize, 7usize), (3, 5), (2, 3), (4, 5)] {
        let ring = [
            clean_run(w_lo, (w_lo as u64) * 200, 10_000),
            clean_run(w_hi, (w_hi as u64) * 200, 10_000),
        ];
        let (got, est) = sized(want, &ring, false);
        let legacy = history::estimate(&ring, 0, 0, want.cpu_max, false);
        assert_eq!(
            got.mem_per_worker, 0,
            "span {w_lo}..{w_hi} (< 2x) must fall back to flat: {got:?}"
        );
        assert_eq!(got.mem_fixed, legacy.unwrap());
        assert_eq!(est, legacy);
    }

    // 3. Exact 2x span boundary (4..8 and 3..6) qualifies for the fit.
    for (w_lo, w_hi) in [(4usize, 8usize), (3, 6)] {
        let ring = [
            clean_run(w_lo, (w_lo as u64) * 200, 10_000),
            clean_run(w_hi, (w_hi as u64) * 200, 10_000),
        ];
        let flat = ((w_hi as f64) * 200.0 * history::HEADROOM).ceil() as usize;
        let (got, _) = sized(want, &ring, false);
        assert!(
            got.mem_per_worker > 0,
            "exact 2x span {w_lo}..{w_hi} should fit: {got:?}"
        );
        assert!(
            booking(got, w_lo) < flat,
            "exact 2x span {w_lo}..{w_hi} should tighten narrow booking below {flat}: {got:?}"
        );
    }
}

#[test]
fn undeclared_extrapolation_cap_and_floor_invariants() {
    let want = Want {
        cpu_min: 4,
        cpu_max: 32,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };

    // 1. Clean extrapolation past W=8: booking(w > 8) <= max(flat, fit(8)) + p * (w - 8),
    //    and booking(w >= 8) >= flat.
    let clean_ring = [clean_run(4, 800, 10_000), clean_run(8, 1600, 10_000)];
    let (got_clean, _) = sized(want, &clean_ring, false);
    let flat_clean = (1600.0 * history::HEADROOM).ceil() as usize;
    for w in 8..=32 {
        assert!(booking(got_clean, w) >= flat_clean, "w={w}: {got_clean:?}");
        let cap = flat_clean + 250 * (w - 8);
        assert!(
            booking(got_clean, w) <= cap,
            "clean extrapolation exceeded cap at w={w}: {} > {cap}",
            booking(got_clean, w)
        );
    }

    // 2. Active floor run at w_r < W exceeding fit(w_r) (and below fit(W)):
    //    a naive `f_out += deficit` keeping full slope p=250 would push w>8 above the cap,
    //    so the single linear (F, p) must pivot at (W, anchor) to honour BOTH floor and cap.
    let mut mid_failed = clean_run(4, 1200, 10_000); // need = 1500 (between fit(4)=1000 and fit(8)=2000)
    mid_failed.failed = true;
    let (got_mid, _) = sized(want, &[clean_ring[0], clean_ring[1], mid_failed], false);
    let mid_need = (1200.0 * history::HEADROOM).ceil() as usize;
    assert!(booking(got_mid, 4) >= mid_need);
    assert!(booking(got_mid, 8) >= flat_clean);
    for w in 9..=32 {
        let cap = flat_clean + 250 * (w - 8);
        assert!(
            booking(got_mid, w) <= cap,
            "mid-failed floor broke extrapolation cap at w={w}: {} > {cap} ({got_mid:?})",
            booking(got_mid, w)
        );
        assert!(booking(got_mid, w) >= flat_clean);
    }

    // 3. Active floor run at w_r < W exceeding fit(W) (e.g. unsettled kill at w=4 with peak 3000):
    //    floor requires B(4) >= 3750, cap requires B(w > 8) <= 3750 + 250*(w - 8).
    let mut high_kill = clean_run(4, 3000, 10_000);
    high_kill.killed = true;
    let kill_need = (3000.0 * history::HEADROOM).ceil() as usize;
    let (got_kill, _) = sized(want, &[clean_ring[0], clean_ring[1], high_kill], false);
    assert!(booking(got_kill, 4) >= kill_need);
    for w in 8..=32 {
        assert!(booking(got_kill, w) >= kill_need);
        if w > 8 {
            let cap = kill_need + 250 * (w - 8);
            assert!(
                booking(got_kill, w) <= cap,
                "high-kill floor broke extrapolation cap at w={w}: {} > {cap} ({got_kill:?})",
                booking(got_kill, w)
            );
        }
    }

    // Kill settlement: later clean run at wider width (8 > 4) does NOT settle kill at 4;
    // later clean run at <= 4 DOES settle it back to the clean fit.
    let (not_settled, _) = sized(want, &[clean_ring[0], high_kill, clean_ring[1]], false);
    assert!(booking(not_settled, 4) >= kill_need);
    let (settled, _) = sized(want, &[clean_ring[1], high_kill, clean_ring[0]], false);
    assert_eq!(settled, got_clean);

    // 4. Short (< 400ms) spike run enforces floor while obeying extrapolation cap.
    let short_spike = clean_run(4, 1400, 200);
    let short_need = (1400.0 * history::HEADROOM).ceil() as usize;
    let (got_short, _) = sized(want, &[clean_ring[0], clean_ring[1], short_spike], false);
    assert!(booking(got_short, 4) >= short_need);
    for w in 9..=32 {
        let cap = flat_clean + 250 * (w - 8);
        assert!(booking(got_short, w) <= cap);
    }

    // 5. Active floor run at w_r > W (e.g. failed run at w=12 with peak 2400 -> need 3000):
    //    booking(w >= W) must never fall below flat=3000, and booking(w > W) stays within cap.
    let mut wide_failed = clean_run(12, 2400, 10_000);
    wide_failed.failed = true;
    let wide_need = (2400.0 * history::HEADROOM).ceil() as usize;
    let (got_wide, _) = sized(want, &[clean_ring[0], clean_ring[1], wide_failed], false);
    assert!(booking(got_wide, 4) >= (800.0 * history::HEADROOM).ceil() as usize);
    assert!(
        booking(got_wide, 8) >= wide_need,
        "booking at W=8 fell below flat {wide_need}: {got_wide:?}"
    );
    assert!(booking(got_wide, 12) >= wide_need);
    for w in 9..=32 {
        let cap = wide_need + 250 * (w - 8);
        assert!(
            booking(got_wide, w) <= cap,
            "wide-failed broke cap at w={w}: {} > {cap} ({got_wide:?})",
            booking(got_wide, w)
        );
        assert!(booking(got_wide, w) >= wide_need);
    }
}

#[test]
fn undeclared_mixed_client_only_ring_never_mixes_populations() {
    let want = Want {
        cpu_min: 4,
        cpu_max: 32,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };

    let unmarked_4 = clean_run(4, 800, 10_000);
    let unmarked_16 = clean_run(16, 3200, 10_000);

    let mut marked_4 = clean_run(4, 300, 10_000);
    marked_4.client_only = true;
    let mut marked_16 = clean_run(16, 600, 10_000);
    marked_16.client_only = true;
    let mut marked_spike = clean_run(8, 50_000, 10_000);
    marked_spike.client_only = true;

    // 1. Unmarked request ignores marked runs (including a 50 GB marked spike).
    let (unmarked_clean, _) = sized(want, &[unmarked_4, unmarked_16], false);
    let (unmarked_mixed, _) = sized(
        want,
        &[unmarked_4, unmarked_16, marked_4, marked_16, marked_spike],
        false,
    );
    assert_eq!(unmarked_mixed, unmarked_clean);
    assert!(unmarked_mixed.mem_per_worker > 0);

    // 2. Marked request ignores unmarked runs (including a 50 GB unmarked spike).
    let unmarked_spike = clean_run(8, 50_000, 10_000);
    let (marked_clean, _) = sized(want, &[marked_4, marked_16], true);
    let (marked_mixed, _) = sized(
        want,
        &[marked_4, marked_16, unmarked_4, unmarked_16, unmarked_spike],
        true,
    );
    assert_eq!(marked_mixed, marked_clean);
    assert!(marked_mixed.mem_per_worker > 0);
    assert!(
        booking(marked_mixed, 16) < booking(unmarked_mixed, 16),
        "marked and unmarked fits should stay completely independent"
    );

    // 3. Opposite-population width cannot supply the second width for the 2x span gate.
    let (unmarked_one_width, _) = sized(want, &[unmarked_4, marked_16], false);
    assert_eq!(unmarked_one_width.mem_per_worker, 0);
    assert_eq!(
        unmarked_one_width.mem_fixed,
        (800.0 * history::HEADROOM).ceil() as usize
    );
    let (marked_one_width, _) = sized(want, &[marked_4, unmarked_16], true);
    assert_eq!(marked_one_width.mem_per_worker, 0);
    assert_eq!(
        marked_one_width.mem_fixed,
        (300.0 * history::HEADROOM).ceil() as usize
    );
}

#[test]
fn fixed_width_undeclared_tasks_keep_pre_change_booking() {
    let assert_matches_estimate = |cpus: usize, ring: &[history::Run], client_only: bool| {
        let want = Want {
            cpu_min: cpus,
            cpu_max: cpus,
            mem_fixed: 0,
            mem_per_worker: 0,
            mem_cap: None,
        };
        let (got, hist_mb) = sized(want, ring, client_only);
        let pre_est = history::estimate(ring, 0, 0, cpus, client_only);
        assert_eq!(
            got.mem_per_worker, 0,
            "fixed-width --cpus {cpus} (client_only={client_only}) must not fit a slope: {got:?}"
        );
        assert_eq!(
            got.mem_fixed,
            pre_est.unwrap_or(0),
            "fixed-width --cpus {cpus} (client_only={client_only}) mem_fixed drifted from estimate"
        );
        assert_eq!(hist_mb, pre_est);
        assert_eq!(booking(got, cpus), pre_est.unwrap_or(0));
    };

    // 1. Mixed-width >= 2x scaling ring from an older ranged line.
    //    Confirm the same ring DOES fit a slope when ranged, so this test is non-vacuous.
    let scaling_ring = [
        clean_run(1, 100, 2_000),
        clean_run(4, 400, 2_000),
        clean_run(16, 1600, 2_000),
    ];
    let (ranged_got, _) = sized(
        Want {
            cpu_min: 1,
            cpu_max: 16,
            mem_fixed: 0,
            mem_per_worker: 0,
            mem_cap: None,
        },
        &scaling_ring,
        false,
    );
    assert!(ranged_got.mem_per_worker > 0);
    for cpus in [1usize, 2, 4, 8, 16, 32] {
        assert_matches_estimate(cpus, &scaling_ring, false);
    }

    // 2. Real audit mixed-width ring (bursty-build w=4..31): fixed widths N < W, N == W, N > W
    //    all keep flat ceil(3072 * 1.25) = 3840 MB with mem_per_worker == 0.
    let audit_ring = [
        clean_run(4, 781, 39_794),
        clean_run(16, 1954, 14_533),
        clean_run(31, 3072, 26_377),
    ];
    for cpus in [1usize, 4, 16, 31, 32] {
        assert_matches_estimate(cpus, &audit_ring, false);
    }

    // 3. Mixed-width rings with failed, short, unsettled kill, and settled kill runs.
    let mut failed = clean_run(2, 900, 5_000);
    failed.failed = true;
    let short_spike = clean_run(2, 1200, 200);
    let mut kill = clean_run(4, 2400, 5_000);
    kill.killed = true;
    for ring in [
        vec![scaling_ring[0], scaling_ring[1], failed],
        vec![scaling_ring[0], scaling_ring[1], short_spike],
        vec![scaling_ring[0], scaling_ring[1], kill],
        vec![scaling_ring[1], kill, scaling_ring[0]],
        vec![],
    ] {
        for cpus in [1usize, 2, 4, 8] {
            assert_matches_estimate(cpus, &ring, false);
        }
    }

    // 4. Undeclared container lanes (--container-mem declared, client memory undeclared,
    //    client_only == true) with mixed-width >= 2x marked rings and mixed populations.
    let mut marked_1 = clean_run(1, 120, 2_000);
    marked_1.client_only = true;
    let mut marked_4 = clean_run(4, 480, 2_000);
    marked_4.client_only = true;
    let mut marked_8 = clean_run(8, 960, 2_000);
    marked_8.client_only = true;
    let container_ring = [marked_1, marked_4, marked_8, clean_run(16, 9_000, 2_000)];
    let (ranged_container, _) = sized(
        Want {
            cpu_min: 1,
            cpu_max: 8,
            mem_fixed: 0,
            mem_per_worker: 0,
            mem_cap: None,
        },
        &container_ring,
        true,
    );
    assert!(ranged_container.mem_per_worker > 0);
    for cpus in [1usize, 2, 4, 8, 16] {
        assert_matches_estimate(cpus, &container_ring, true);
    }
}

#[test]
fn undeclared_width_cap_holds_flat_past_2w_on_infra_interview_check_shape() {
    // Build-01 `infra-interview:check` shape: runs at w=1/4/5 with peaks 1995/2195/2175 MB,
    // range 1..32. Clean W=5 => 2*W=10 < 32, so the slope holds flat beyond w=10 instead of
    // extrapolating linearly to 5,069 MB at w=32.
    let want = Want {
        cpu_min: 1,
        cpu_max: 32,
        mem_fixed: 0,
        mem_per_worker: 0,
        mem_cap: None,
    };
    let ring = [
        clean_run(1, 1995, 10_000),
        clean_run(4, 2195, 10_000),
        clean_run(5, 2175, 10_000),
    ];
    let (got, _) = sized(want, &ring, false);
    assert_eq!(got.mem_fixed, 2413);
    assert_eq!(got.mem_per_worker, 83);
    let line_at_10 = 2413 + 83 * 10;
    assert_eq!(line_at_10, 3243);
    assert_eq!(got.mem_cap, Some(line_at_10));
    assert_eq!(mem_cap_key(&got), " mem_cap_mb=3243");

    // At or below 2*W = 10, the cap never lowers the booking and never binds.
    for w in 1..=10 {
        let uncapped = got.mem_fixed + w * got.mem_per_worker;
        assert_eq!(
            booking(got, w),
            uncapped,
            "cap must not lower booking at w={w} <= 2*W=10"
        );
        assert!(
            !pool::mem_cap_bound(&got, w),
            "cap must not report bound at w={w} <= 2*W=10"
        );
    }

    // Beyond 2*W = 10, the booking holds flat at line(10) and reports bound.
    let flat_need = (2195.0 * history::HEADROOM).ceil() as usize;
    for w in 11..=32 {
        assert_eq!(
            booking(got, w),
            line_at_10,
            "booking at w={w} > 2*W=10 must hold flat at line(10)={line_at_10}"
        );
        assert!(booking(got, w) >= flat_need);
        assert!(
            pool::mem_cap_bound(&got, w),
            "cap must report bound at w={w} > 2*W=10"
        );
    }
}

#[test]
fn undeclared_width_cap_absent_when_2w_reaches_hi() {
    let ring = [
        clean_run(1, 1995, 10_000),
        clean_run(4, 2195, 10_000),
        clean_run(5, 2175, 10_000),
    ];

    // Exact boundary 2*W == hi (W=5, hi=10) and 2*W > hi (W=5, hi=8): no cap, identical to uncapped.
    for hi in [8usize, 10] {
        let want = Want {
            cpu_min: 1,
            cpu_max: hi,
            mem_fixed: 0,
            mem_per_worker: 0,
            mem_cap: None,
        };
        let (got, _) = sized(want, &ring, false);
        assert_eq!(got.mem_fixed, 2413, "hi={hi}");
        assert_eq!(got.mem_per_worker, 83, "hi={hi}");
        assert_eq!(got.mem_cap, None, "2*W >= hi={hi} must emit no cap");
        assert!(mem_cap_key(&got).is_empty(), "hi={hi}");
        for w in 1..=hi {
            assert_eq!(booking(got, w), got.mem_fixed + w * got.mem_per_worker);
            assert!(!pool::mem_cap_bound(&got, w));
        }
    }
}

#[test]
fn declared_per_worker_never_caps_or_emits_mem_cap_mb() {
    // A human's declared --mem-per-worker slope must never be bent by the 2*W cap,
    // even when 2*W << hi and the fitted slope is steep.
    let declared = Want {
        cpu_min: 1,
        cpu_max: 32,
        mem_fixed: 100,
        mem_per_worker: 50,
        mem_cap: None,
    };
    let ring = [
        clean_run(1, 1995, 10_000),
        clean_run(4, 2195, 10_000),
        clean_run(5, 2175, 10_000),
    ];
    let (got, _) = sized(declared, &ring, false);
    assert!(got.mem_per_worker > 0);
    assert_eq!(
        got.mem_cap, None,
        "declared --mem-per-worker must never set mem_cap: {got:?}"
    );
    assert!(
        mem_cap_key(&got).is_empty(),
        "declared WANT line must never carry mem_cap_mb"
    );
    assert_eq!(
        booking(got, 32),
        got.mem_fixed + 32 * got.mem_per_worker,
        "declared booking at hi must remain uncapped linear"
    );
    assert!(booking(got, 32) > booking(got, 10));
}

#[test]
fn pid_reused_only_flags_a_different_start_time() {
    use crate::engine::types::ProcKey;
    let expected = ProcKey {
        pid: 4242,
        start_time: 12345,
    };
    // Process exited and reaped -> not reused.
    assert!(!pid_reused(expected, |_| None));
    // Same process (e.g., unreaped zombie right after SIGKILL) -> not reused.
    assert!(!pid_reused(expected, |pid| {
        Some(ProcKey {
            pid,
            start_time: 12345,
        })
    }));
    // Recycled PID with a different start_time -> reused!
    assert!(pid_reused(expected, |pid| {
        Some(ProcKey {
            pid,
            start_time: 99999,
        })
    }));
}

#[test]
fn reap_slice_if_writes_cgroup_kill_and_stops_when_stale_and_skips_reused_or_recreated_slices() {
    let root = tempfile::tempdir().unwrap();

    // 1. Missing slice directory: no-op, tolerates absence.
    let missing = root.path().join("nicely_10.slice");
    let mut stopped = Vec::new();
    assert!(!reap_slice_if(
        &missing,
        "nicely_10.slice",
        || true,
        |n| {
            stopped.push(n.to_string());
        }
    ));
    assert!(stopped.is_empty());

    // 2. Present stale slice with cgroup.kill: writes "1" and stops.
    let stale_dir = root.path().join("nicely_20.slice");
    std::fs::create_dir(&stale_dir).unwrap();
    let kill_path = stale_dir.join("cgroup.kill");
    std::fs::write(&kill_path, "").unwrap();
    assert!(reap_slice_if(
        &stale_dir,
        "nicely_20.slice",
        || true,
        |n| {
            stopped.push(n.to_string());
        }
    ));
    assert_eq!(std::fs::read_to_string(&kill_path).unwrap(), "1");
    assert_eq!(stopped, ["nicely_20.slice"]);
    stopped.clear();

    // 3. Present stale slice without cgroup.kill (kernels < 5.14): still stops.
    let old_kernel_dir = root.path().join("nicely_21.slice");
    std::fs::create_dir(&old_kernel_dir).unwrap();
    assert!(reap_slice_if(
        &old_kernel_dir,
        "nicely_21.slice",
        || true,
        |n| stopped.push(n.to_string()),
    ));
    assert_eq!(stopped, ["nicely_21.slice"]);
    stopped.clear();

    // 4. PID reused (still_stale == false): never writes cgroup.kill, never stops.
    let reused_dir = root.path().join("nicely_30.slice");
    std::fs::create_dir(&reused_dir).unwrap();
    let reused_kill = reused_dir.join("cgroup.kill");
    std::fs::write(&reused_kill, "").unwrap();
    assert!(!reap_slice_if(
        &reused_dir,
        "nicely_30.slice",
        || false,
        |n| stopped.push(n.to_string()),
    ));
    assert_eq!(std::fs::read_to_string(&reused_kill).unwrap(), "");
    assert!(stopped.is_empty());

    // 5. Slice directory replaced (recreated with a fresh inode) between cgroup.kill and stop:
    //    must not call stop on the new slice.
    let raced_dir = root.path().join("nicely_40.slice");
    std::fs::create_dir(&raced_dir).unwrap();
    let raced_kill = raced_dir.join("cgroup.kill");
    std::fs::write(&raced_kill, "").unwrap();
    let replacement = root.path().join("replacement_slice");
    std::fs::create_dir(&replacement).unwrap();
    let checks = std::cell::Cell::new(0usize);
    assert!(!reap_slice_if(
        &raced_dir,
        "nicely_40.slice",
        || {
            let n = checks.get();
            checks.set(n + 1);
            if n == 1 {
                // Swap a fresh directory (distinct inode) into `raced_dir` right before stop.
                let old_aside = root.path().join("old_raced_slice");
                std::fs::rename(&raced_dir, &old_aside).unwrap();
                std::fs::rename(&replacement, &raced_dir).unwrap();
            }
            true
        },
        |n| stopped.push(n.to_string()),
    ));
    assert!(
        stopped.is_empty(),
        "recreated slice must not be stopped: {stopped:?}"
    );
}

#[test]
fn history_parses_optional_cmb_dmb_dsh_keeps_old_lines_unchanged_and_does_not_alter_sizing() {
    // Old history lines parse unchanged with telemetry fields absent.
    let old_short = history::parse("4 512").expect("old short line");
    assert_eq!(old_short.workers, 4);
    assert_eq!(old_short.mb, 512);
    assert_eq!(old_short.container_peak_mb, None);
    assert_eq!(old_short.daemon_peak_mb, None);
    assert_eq!(old_short.daemon_shared, None);

    let old_full = history::parse("4 420 12000 18000 2400 client_only").expect("old full line");
    assert!(old_full.client_only);
    assert_eq!(old_full.container_peak_mb, None);
    assert_eq!(old_full.daemon_peak_mb, None);
    assert_eq!(old_full.daemon_shared, None);

    // New telemetry tokens parse cleanly in trailing positions and round-trip through record_to/load_from.
    let with_cmb =
        history::parse("4 420 12000 18000 2400 client_only cmb=1650").expect("line with cmb");
    assert_eq!(with_cmb.workers, 4);
    assert_eq!(with_cmb.mb, 420);
    assert!(with_cmb.client_only);
    assert_eq!(with_cmb.container_peak_mb, Some(1650));
    assert_eq!(with_cmb.daemon_peak_mb, None);
    assert_eq!(with_cmb.daemon_shared, None);

    let with_daemon =
        history::parse("2 100 5000 400 200 unmeasured dmb=1200 dsh=1").expect("line with daemon");
    assert!(with_daemon.unmeasured);
    assert_eq!(with_daemon.container_peak_mb, None);
    assert_eq!(with_daemon.daemon_peak_mb, Some(1200));
    assert_eq!(with_daemon.daemon_shared, Some(1));

    let shared_upper =
        history::parse("failed 2 100 5000 400 200 unmeasured dmb=2400 dsh=3 danon=410")
            .expect("failed unmeasured line with dsh>1");
    assert!(shared_upper.failed);
    assert!(shared_upper.unmeasured);
    assert_eq!(shared_upper.daemon_peak_mb, Some(2400));
    assert_eq!(shared_upper.daemon_anon_peak_mb, Some(410));
    assert_eq!(shared_upper.daemon_shared, Some(3));
    assert_eq!(with_daemon.daemon_anon_peak_mb, None);

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mem/telemetry");
    for r in [old_full, with_cmb, with_daemon, shared_upper] {
        history::record_to(&file, r);
    }
    assert_eq!(
        history::load_from(&file),
        vec![old_full, with_cmb, with_daemon, shared_upper]
    );
    let raw = std::fs::read_to_string(&file).unwrap();
    assert!(raw.contains("cmb=1650"), "{raw}");
    assert!(raw.contains("dmb=1200 dsh=1"), "{raw}");
    assert!(raw.contains("dmb=2400 dsh=3 danon=410"), "{raw}");

    // Telemetry only: sizing decisions must produce the exact same result regardless of cmb=/dmb=/dsh=.
    let declared = Want {
        cpu_min: 1,
        cpu_max: 4,
        mem_per_worker: 100,
        mem_fixed: 200,
        mem_cap: None,
    };
    let plain_sized = sized(declared, &[old_full], true);
    let telemetry_sized = sized(declared, &[with_cmb], true);
    assert_eq!(plain_sized, telemetry_sized);
}

#[test]
fn observed_container_peak_and_daemon_wire_parser_cover_present_and_absent_cases() {
    // Linux sliced with declared container memory and observed client scope peak -> slice - scope.
    assert_eq!(
        observed_container_peak_mb(true, true, 2450, 420),
        Some(2030)
    );
    assert_eq!(observed_container_peak_mb(true, true, 400, 420), Some(0));
    // Absent when unsliced (macOS / no slice), when scope was not sampled, or when non-container.
    assert_eq!(observed_container_peak_mb(false, true, 2450, 420), None);
    assert_eq!(observed_container_peak_mb(true, true, 2450, 0), None);
    assert_eq!(observed_container_peak_mb(true, false, 2450, 420), None);

    // DAEMON response line parser handles usable dsh=1, upper-bound dsh>1, danon=, and ignores other lines.
    assert_eq!(
        parse_daemon_stats_line("DAEMON dmb=1200 dsh=1\n"),
        Some((Some(1200), Some(1), None))
    );
    assert_eq!(
        parse_daemon_stats_line("DAEMON dmb=2400 dsh=3 danon=410 future=1\n"),
        Some((Some(2400), Some(3), Some(410)))
    );
    assert_eq!(parse_daemon_stats_line("BYE\n"), None);
}

#[test]
fn rootful_twin_detection_sum_then_max_memory_cpu_recreation_and_exit_warning() {
    use crate::runtime::sampler::{RootfulTwinTracker, rootful_twin_slice_dir, task_slice_dir};

    let tmp = tempfile::tempdir().unwrap();
    let cg_root = tmp.path();
    let uid = 1000u32;
    let pid = 42424i32;
    let mib = 1024u64 * 1024;
    let own_dir = task_slice_dir(cg_root, uid, pid);
    let scope_dir = task_scope_dir(cg_root, uid, pid, true);
    let twin_dir = rootful_twin_slice_dir(cg_root, pid);
    std::fs::create_dir_all(&scope_dir).unwrap();

    let write_own = |peak_mb: u64, cur_mb: u64, scope_peak_mb: u64, cpu_usec: u64| {
        std::fs::write(own_dir.join("memory.peak"), format!("{}\n", peak_mb * mib)).unwrap();
        std::fs::write(
            own_dir.join("memory.current"),
            format!("{}\n", cur_mb * mib),
        )
        .unwrap();
        std::fs::write(
            scope_dir.join("memory.peak"),
            format!("{}\n", scope_peak_mb * mib),
        )
        .unwrap();
        std::fs::write(
            own_dir.join("cpu.stat"),
            format!("usage_usec {cpu_usec}\nthrottled_usec 5000\n"),
        )
        .unwrap();
    };
    let write_twin = |peak_mb: u64, cur_mb: u64, cpu_usec: u64| {
        std::fs::create_dir_all(&twin_dir).unwrap();
        std::fs::write(twin_dir.join("memory.peak"), format!("{}\n", peak_mb * mib)).unwrap();
        std::fs::write(
            twin_dir.join("memory.current"),
            format!("{}\n", cur_mb * mib),
        )
        .unwrap();
        std::fs::write(
            twin_dir.join("cpu.stat"),
            format!("usage_usec {cpu_usec}\n"),
        )
        .unwrap();
    };

    // Start before the root-level slice exists: with no root-level slice, own memory.peak is used.
    let mut tracker = RootfulTwinTracker::new(cg_root, pid);
    write_own(40, 30, 30, 100_000);
    let (ms0, mb0, thr0) = sample_sliced(&own_dir, &mut tracker);
    assert!(!tracker.detected());
    assert_eq!((ms0, mb0, thr0), (100, 40, Some(5000)));
    assert_eq!(tracker.leftover_containers(), (false, Vec::new()));

    // Container 1 appears in the root-level slice: sum own + twin memory.current, never peaks.
    // Sample 1: own cur=100M (peak=400M), twin cur=300M (peak=300M) -> sum=400M (not 700M).
    write_own(400, 100, 100, 500_000);
    write_twin(300, 300, 2_000_000);
    let (ms1, mb1, _) = sample_sliced(&own_dir, &mut tracker);
    assert!(tracker.detected());
    assert_eq!(mb1, 400);
    assert_eq!(ms1, 2_500);

    // Sample 2: own cur=400M (peak=400M), twin cur=50M (peak=300M) -> sum=450M (not 700M).
    write_own(400, 400, 400, 800_000);
    write_twin(300, 50, 5_200_000);
    let (ms2, mb2, _) = sample_sliced(&own_dir, &mut tracker);
    assert_eq!(mb2, 450);
    assert_eq!(ms2, 6_000);

    // Slice is garbage-collected after container 1 exits, then recreated with a new inode for
    // container 2 (usage_usec restarts from 0 and reaches 1.5 s). Rename the old directory so the
    // recreated directory gets a distinct inode, then remove the renamed directory.
    let old_pin = cg_root.join("pin_old_gen");
    std::fs::rename(&twin_dir, &old_pin).unwrap();
    write_own(400, 120, 400, 900_000);
    write_twin(250, 250, 1_500_000);
    std::fs::remove_dir_all(&old_pin).unwrap();
    let (ms3, mb3, _) = sample_sliced(&own_dir, &mut tracker);
    // own cur=120M + twin cur=250M = 370M, but the own slice's kernel peak (400M) is higher:
    // a client spike between samples is never under-reported.
    assert_eq!(mb3, 400);
    // 900 ms own + 5200 ms banked from gen 1 + 1500 ms from gen 2 = 7600 ms.
    assert_eq!(ms3, 7_600);

    // Max across samples is 450M, strictly below the peak+peak sum (700M).
    let max_mb = mb0.max(mb1).max(mb2).max(mb3);
    assert_eq!(max_mb, 450);

    // Client/container split fed from the actual sampled twin peak and scope peak.
    let scope_peak_mb = cgroup_mem_peak_mb(&scope_dir.display().to_string());
    assert_eq!(scope_peak_mb, 400);
    assert_eq!(
        observed_container_peak_mb(true, true, max_mb, scope_peak_mb),
        Some(max_mb - scope_peak_mb)
    );
    let reply = GrantReply {
        grant: Grant { cpus: 2, mem: 512 },
        cmem_host_mb: 1024,
        cmem_vm_mb: 0,
        alone: None,
        asked_client_mb: None,
        mem_ceiling_mb: None,
        host_pid: None,
    };
    let (hist_mb, client_only) =
        history_for_run(true, &reply, 1024, max_mb, scope_peak_mb, false, 0);
    assert_eq!(hist_mb, scope_peak_mb);
    assert!(client_only);

    // Exit-time leftover check: empty slice -> no warning.
    std::fs::write(twin_dir.join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
    assert_eq!(tracker.leftover_containers(), (false, Vec::new()));

    // Populated slice with two docker scopes (one live, one empty) -> names only the live
    // container ID (12-char prefix) and never writes cgroup.kill to the system slice.
    std::fs::write(twin_dir.join("cgroup.events"), "populated 1\nfrozen 0\n").unwrap();
    let live_scope = twin_dir
        .join("docker-0a83a3ad82bc61e1d8fb4428d6614a8d010718765c40fc6eb27f636903b55a36.scope");
    let dead_scope = twin_dir
        .join("docker-ffffffffffff0000000000000000000000000000000000000000000000000000.scope");
    std::fs::create_dir_all(&live_scope).unwrap();
    std::fs::create_dir_all(&dead_scope).unwrap();
    std::fs::write(live_scope.join("cgroup.events"), "populated 1\n").unwrap();
    std::fs::write(dead_scope.join("cgroup.events"), "populated 0\n").unwrap();
    let (has_procs, ids) = tracker.leftover_containers();
    assert!(has_procs);
    assert_eq!(ids, vec!["0a83a3ad82bc".to_string()]);
    let msg = format_leftover_warning("nicely_42424.slice", &ids);
    assert!(msg.contains("0a83a3ad82bc"), "{msg}");
    assert!(msg.contains("nicely_42424.slice"), "{msg}");
    assert!(!twin_dir.join("cgroup.kill").exists());
}

#[test]
fn rootful_twin_recycled_pid_ignores_stale_scopes_and_tracks_only_new_scopes() {
    use crate::runtime::sampler::{RootfulTwinTracker, rootful_twin_slice_dir, task_slice_dir};

    let tmp = tempfile::tempdir().unwrap();
    let cg_root = tmp.path();
    let uid = 1000u32;
    let pid = 51515i32;
    let mib = 1024u64 * 1024;
    let own_dir = task_slice_dir(cg_root, uid, pid);
    let twin_dir = rootful_twin_slice_dir(cg_root, pid);
    std::fs::create_dir_all(&own_dir).unwrap();
    std::fs::create_dir_all(&twin_dir).unwrap();

    // User slice for the new wrapper.
    std::fs::write(own_dir.join("memory.peak"), format!("{}\n", 32 * mib)).unwrap();
    std::fs::write(own_dir.join("memory.current"), format!("{}\n", 30 * mib)).unwrap();
    std::fs::write(own_dir.join("cpu.stat"), "usage_usec 200000\n").unwrap();

    // Pre-existing root-level slice from a dead wrapper with the same recycled PID, holding two
    // stale containers (stale_a keeps running; stale_b exits while the new wrapper runs).
    let stale_a = twin_dir
        .join("docker-aaaa111111110000000000000000000000000000000000000000000000000000.scope");
    let stale_b = twin_dir
        .join("docker-bbbb222222220000000000000000000000000000000000000000000000000000.scope");
    std::fs::create_dir_all(&stale_a).unwrap();
    std::fs::create_dir_all(&stale_b).unwrap();
    std::fs::write(twin_dir.join("memory.current"), format!("{}\n", 2500 * mib)).unwrap();
    std::fs::write(twin_dir.join("cpu.stat"), "usage_usec 379000000\n").unwrap();
    std::fs::write(twin_dir.join("cgroup.events"), "populated 1\n").unwrap();
    std::fs::write(stale_a.join("memory.current"), format!("{}\n", 1500 * mib)).unwrap();
    std::fs::write(stale_a.join("cpu.stat"), "usage_usec 200000000\n").unwrap();
    std::fs::write(stale_a.join("cgroup.events"), "populated 1\n").unwrap();
    std::fs::write(stale_b.join("memory.current"), format!("{}\n", 1000 * mib)).unwrap();
    std::fs::write(stale_b.join("cpu.stat"), "usage_usec 179000000\n").unwrap();
    std::fs::write(stale_b.join("cgroup.events"), "populated 1\n").unwrap();

    // Snapshot the pre-existing slice and stale scopes at wrapper start.
    let mut tracker = RootfulTwinTracker::new(cg_root, pid);

    // Stale sibling B exits (modifying the parent slice directory) while stale A keeps running.
    // Neither stale container must be counted.
    std::fs::remove_dir_all(&stale_b).unwrap();
    std::fs::write(stale_a.join("cpu.stat"), "usage_usec 210000000\n").unwrap();
    let (ms_stale, mb_stale, _) = sample_sliced(&own_dir, &mut tracker);
    assert!(
        !tracker.detected(),
        "stale containers and exiting stale siblings must not trigger twin detection"
    );
    assert_eq!(
        mb_stale, 32,
        "must use own memory.peak while no new scope exists"
    );
    assert_eq!(ms_stale, 200, "must not add stale container CPU");

    // This task starts container 1 (`docker-cccc33333333...scope`) in the recycled slice: only
    // the new scope's memory and CPU count (stale A is excluded).
    let new_c1 = twin_dir
        .join("docker-cccc333333330000000000000000000000000000000000000000000000000000.scope");
    std::fs::create_dir_all(&new_c1).unwrap();
    std::fs::write(new_c1.join("memory.current"), format!("{}\n", 1200 * mib)).unwrap();
    std::fs::write(new_c1.join("cpu.stat"), "usage_usec 3500000\n").unwrap();
    std::fs::write(new_c1.join("cgroup.events"), "populated 1\n").unwrap();

    let (ms_c1, mb_c1, _) = sample_sliced(&own_dir, &mut tracker);
    assert!(tracker.detected());
    assert_eq!(mb_c1, 30 + 1200);
    assert_eq!(ms_c1, 200 + 3500);

    // Container 1 exits (its scope is removed) and container 2 starts: container 1's CPU is
    // retained and added to container 2's CPU, while memory reflects live container 2 only.
    std::fs::remove_dir_all(&new_c1).unwrap();
    let new_c2 = twin_dir
        .join("docker-dddd444444440000000000000000000000000000000000000000000000000000.scope");
    std::fs::create_dir_all(&new_c2).unwrap();
    std::fs::write(new_c2.join("memory.current"), format!("{}\n", 800 * mib)).unwrap();
    std::fs::write(new_c2.join("cpu.stat"), "usage_usec 1500000\n").unwrap();
    std::fs::write(new_c2.join("cgroup.events"), "populated 0\n").unwrap();

    let (ms_c2, mb_c2, _) = sample_sliced(&own_dir, &mut tracker);
    assert_eq!(mb_c2, 30 + 800);
    assert_eq!(ms_c2, 200 + 3500 + 1500);

    // Exit-time leftover check must ignore pre-existing stale_a (populated 1) because only new
    // scopes belong to this task, and new_c2 is populated 0.
    assert_eq!(tracker.leftover_containers(), (false, Vec::new()));

    // If new_c2 is still populated at exit, only new_c2 is reported (never stale_a).
    std::fs::write(new_c2.join("cgroup.events"), "populated 1\n").unwrap();
    assert_eq!(
        tracker.leftover_containers(),
        (true, vec!["dddd44444444".to_string()])
    );
}

#[test]
fn history_drops_pre_twin_entries_keeps_later_cached_runs_and_preserves_ordinary_keys() {
    let wrapper_only = |workers: usize, mb: u64| history::Run {
        workers,
        mb,
        dur_ms: 10_000,
        cpu_ms: Some(2_000),
        peak_mc: Some(250),
        ..Default::default()
    };
    let twin_run = |workers: usize, mb: u64| history::Run {
        workers,
        mb,
        dur_ms: 10_000,
        cpu_ms: Some(25_000),
        peak_mc: Some(3_000),
        rootful_twin: true,
        ..Default::default()
    };

    // 9 wrapper-only runs at ~35 MB across widths 1..4, then 1 twin run at 3072 MB (~3 GB).
    let mut ring: Vec<history::Run> = vec![
        wrapper_only(1, 31),
        wrapper_only(1, 35),
        wrapper_only(2, 34),
        wrapper_only(2, 36),
        wrapper_only(4, 33),
        wrapper_only(4, 38),
        wrapper_only(1, 32),
        wrapper_only(2, 35),
        wrapper_only(4, 36),
    ];
    ring.push(twin_run(2, 3072));

    let expected_booking = (3072.0 * history::HEADROOM).ceil() as usize; // 3840 MB
    assert_eq!(
        history::estimate(&ring, 0, 0, 4, false),
        Some(expected_booking)
    );

    // Undeclared ranged task (--cpus 1..8): pre-twin wrapper-only widths must not mix into a fit.
    let ranged = Want {
        cpu_min: 1,
        cpu_max: 8,
        mem_per_worker: 0,
        mem_fixed: 0,
        mem_cap: None,
    };
    let (got, hist_mb) = sized(ranged, &ring, false);
    assert_eq!(hist_mb, Some(expected_booking));
    assert_eq!(got.mem_fixed, expected_booking);
    assert_eq!(got.mem_per_worker, 0);
    assert_eq!(got.mem_cap, None);

    // Persisting to disk must not delete the 9 older wrapper-only entries, and old lines parse.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mem/recording_worker_ci");
    for &r in &ring {
        history::record_to(&file, r);
    }
    let loaded = history::load_from(&file);
    assert_eq!(loaded.len(), 10);
    assert_eq!(loaded, ring);
    let raw = std::fs::read_to_string(&file).unwrap();
    let lines: Vec<&str> = raw.lines().collect();
    assert_eq!(lines.len(), 10);
    assert!(lines[..9].iter().all(|l| !l.contains("cg=")));
    assert!(lines[9].ends_with(" cg=rootful-twin"), "{:?}", lines[9]);

    // Second twin run at width 4 (5120 MB): ranged fit uses only runs from the first twin onward.
    let mut ring_two_twins = ring.clone();
    ring_two_twins.push(twin_run(4, 5120));
    let (got_ranged, _) = sized(ranged, &ring_two_twins, false);
    let twin_only = vec![twin_run(2, 3072), twin_run(4, 5120)];
    let (got_twin_only, _) = sized(ranged, &twin_only, false);
    assert_eq!(got_ranged, got_twin_only);
    assert!(got_ranged.mem_per_worker > 0);

    // A later cached exit-0 run that starts no containers (no cg=rootful-twin) must never discard
    // earlier rootful-twin runs: both flat estimate and ranged fit stay at the twin sizes.
    let mut with_cached_noop = ring.clone();
    with_cached_noop.push(wrapper_only(2, 35));
    assert_eq!(
        history::estimate(&with_cached_noop, 0, 0, 4, false),
        Some(expected_booking)
    );
    let (got_after_cached, _) = sized(ranged, &with_cached_noop, false);
    assert_eq!(got_after_cached.mem_fixed, expected_booking);

    let mut ranged_with_cached = ring_two_twins.clone();
    ranged_with_cached.push(wrapper_only(2, 35));
    let (got_ranged_after_cached, _) = sized(ranged, &ranged_with_cached, false);
    assert_eq!(got_ranged_after_cached, got_twin_only);

    // Ordinary sliced keys (no rootful-twin runs): formatted lines and sizing are byte-identical.
    let ordinary_file = dir.path().join("mem/ordinary");
    let ord = wrapper_only(4, 420);
    history::record_to(&ordinary_file, ord);
    assert_eq!(
        std::fs::read_to_string(&ordinary_file).unwrap(),
        "4 420 10000 2000 250\n"
    );
}

/// platform-frontend:test-unit on build-02 (#167), in recorded order: (workers, peak MB, ms,
/// failed). The w4 run ages out of the 10-run ring when the w13 run is recorded.
const TEST_UNIT_B02: [(usize, u64, u64, bool); 18] = [
    (4, 825, 34_697, false),
    (16, 2282, 16_543, false),
    (16, 2324, 13_079, false),
    (16, 2456, 13_642, false),
    (16, 2357, 8_941, false),
    (16, 2346, 11_076, false),
    (16, 2286, 16_407, false),
    (16, 2364, 10_909, false),
    (6, 337, 14_174, true),
    (14, 573, 2_856, false),
    (13, 612, 5_288, false),
    (30, 1044, 2_157, false),
    (12, 485, 3_518, false),
    (15, 598, 3_068, false),
    (1, 192, 34_270, false),
    (1, 191, 32_962, false),
    (1, 191, 36_871, true),
    (9, 416, 5_883, false),
];

fn test_unit_run((workers, mb, dur_ms, failed): (usize, u64, u64, bool)) -> history::Run {
    history::Run {
        workers,
        mb,
        dur_ms,
        failed,
        ..Default::default()
    }
}

/// Sizes an undeclared `--cpus 1..31` task from what `file` holds, as the wrapper does.
fn sized_from_file(file: &std::path::Path) -> pool::Want {
    let declared = pool::Want {
        cpu_min: 1,
        cpu_max: 31,
        mem_per_worker: 0,
        mem_fixed: 0,
        mem_cap: None,
    };
    let h = history::load_from(file);
    history::size_memory(&h, history::kept_fit_from(file), declared, false).0
}

#[test]
fn undeclared_ranged_fit_survives_the_narrow_run_ageing_out_of_the_ring() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mem/test-unit");
    let (with_w4, rest) = TEST_UNIT_B02.split_at(10);
    for &r in with_w4 {
        history::record_to(&file, test_unit_run(r));
    }
    let fitted = sized_from_file(&file);
    assert!(fitted.mem_per_worker > 0, "{fitted:?}");

    // Recording w13 drops w4: the ring alone now spans 13..16, under 2x.
    history::record_to(&file, test_unit_run(rest[0]));
    assert!(history::load_from(&file).iter().all(|r| r.workers > 4));
    let after = sized_from_file(&file);
    assert_eq!(after, fitted, "the fit flipped when w4 aged out");
    // The w30 grant books along the slope, not flat at 1.25 x the widest peak.
    let flat = history::estimate(&history::load_from(&file), 0, 0, 31, false).unwrap();
    assert!(pool::mem_for(&after, 30) > flat);

    // Replay the rest of the key's runs through more ring turnover: a fit stays kept (the w30 run
    // gives the ring its own 2x span, whose fit then replaces it), and every booking covers each
    // run's own peak with headroom at its width.
    for &r in &rest[1..] {
        assert!(
            history::kept_fit_from(&file).is_some(),
            "fit lost before {r:?}"
        );
        let want = sized_from_file(&file);
        let run = test_unit_run(r);
        let need = (run.mb as f64 * history::HEADROOM).ceil() as usize;
        assert!(pool::mem_for(&want, run.workers) >= need, "{r:?}: {want:?}");
        history::record_to(&file, run);
    }
}

#[test]
fn a_kept_fit_is_dropped_once_a_run_peaks_above_it() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mem/test-unit");
    for &r in &TEST_UNIT_B02[..11] {
        history::record_to(&file, test_unit_run(r));
    }
    let kept = history::kept_fit_from(&file).expect("a fit kept past turnover");
    // A w10 run well above what the kept fit allows at w10; the ring still spans under 2x.
    let above = (kept.fixed + kept.per_worker * 10.0) as u64 + 500;
    history::record_to(&file, test_unit_run((10, above, 5_000, false)));
    assert_eq!(history::kept_fit_from(&file), None);
    let want = sized_from_file(&file);
    let flat = history::estimate(&history::load_from(&file), 0, 0, 31, false).unwrap();
    assert_eq!((want.mem_fixed, want.mem_per_worker), (flat, 0));
}

/// `platform-backend:test-integration-api` on build-02 (`--cpus 1..32`, undeclared): mostly w1,
/// one w29 run, then a w3 run, as width, peak MB, duration ms and failed.
const INTEGRATION_API_B02: &[(usize, u64, u64, bool)] = &[
    (1, 2_961, 382_521, false),
    (1, 3_456, 261_961, false),
    (1, 4_047, 393_836, false),
    (1, 2_368, 321_364, true),
    (1, 4_344, 252_857, false),
    (1, 4_008, 373_572, false),
    (1, 3_699, 306_749, false),
    (1, 3_199, 293_738, false),
    (1, 3_455, 417_211, false),
    (1, 3_718, 406_801, false),
    (1, 2_880, 443_520, false),
    (1, 3_342, 373_492, false),
    (1, 3_572, 421_717, false),
    (1, 4_424, 297_556, false),
    (1, 897, 146_259, true),
    (1, 3_943, 425_635, false),
    (1, 2_973, 398_883, false),
    (1, 3_488, 525_493, false),
    (29, 13_768, 89_324, false),
    (1, 3_853, 245_380, false),
    (1, 0, 0, true),
    (1, 2_903, 280_520, false),
    (1, 3_968, 293_806, false),
    (1, 4_196, 273_090, false),
    (3, 4_855, 160_497, false),
];

#[test]
fn a_wider_kept_fit_wins_over_a_narrower_ring_fit() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mem/integration-api");
    for &r in INTEGRATION_API_B02 {
        history::record_to(&file, test_unit_run(r));
    }
    // Narrow runs age the w29 run out; the w1 and w3 runs left still span 2x on their own.
    for _ in 0..4 {
        history::record_to(&file, test_unit_run((1, 3_500, 330_000, false)));
    }
    let ring = history::load_from(&file);
    assert!(ring.iter().all(|r| r.workers <= 3), "{ring:?}");
    assert!(ring.iter().any(|r| r.workers == 3));

    let want = sized_from_file(&file);
    let (w29, peak, _, _) = INTEGRATION_API_B02[18];
    let booked = pool::mem_for(&want, w29);
    assert!(
        booked as u64 >= peak,
        "w{w29} booked {booked} < real peak {peak}"
    );
    // Every run the ring still holds is booked at its own peak with headroom.
    for r in history::load_from(&file).iter().filter(|r| r.mb > 0) {
        let need = (r.mb as f64 * history::HEADROOM).ceil() as usize;
        assert!(pool::mem_for(&want, r.workers) >= need, "{r:?}: {want:?}");
    }
}
