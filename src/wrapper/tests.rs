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
    let (now_kb, _, _) = task_usage(pid);
    let own = largest_peak_kb(&[pid]);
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
    };
    let declared = |mem_fixed, mem_per_worker| Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker,
        mem_fixed,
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
    assert_eq!(
        container_args(Some("nicely_42.slice"), 356, 42),
        "--cgroup-parent=nicely_42.slice --label=nicely.task=42"
    );
    assert_eq!(
        container_args(None, 356, 42),
        "--memory=356m --memory-swap=356m --label=nicely.task=42"
    );
    assert_eq!(container_args(None, 0, 42), "--label=nicely.task=42");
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
fn grant_line_parses_additive_cmem_host_and_hard_cap_follows_booking_path() {
    assert_eq!(
        parse_grant_line("GRANT 4 1200\n"),
        Some((Grant { cpus: 4, mem: 1200 }, 0))
    );
    assert_eq!(
        parse_grant_line("GRANT 4 1200 cmem_host=300\n"),
        Some((Grant { cpus: 4, mem: 1200 }, 300))
    );
    assert_eq!(
        parse_grant_line("GRANT 4 1200 future=1 cmem_host=300\n"),
        Some((Grant { cpus: 4, mem: 1200 }, 300))
    );
    assert_eq!(parse_grant_line("ERR bad\n"), None);

    // Linux task slice (`sliced = true`): slice encloses client + containers, so --container-mem
    // counts as declared memory and the cap is cap_mb(grant_mem + cmem_host).
    assert_eq!(hard_cap_mb(true, false, 500, 0), 0);
    assert_eq!(hard_cap_mb(true, true, 100, 0), cap_mb(100));
    assert_eq!(hard_cap_mb(true, true, 100, 300), cap_mb(400));
    assert_eq!(hard_cap_mb(true, false, 0, 300), cap_mb(300));
    assert_eq!(hard_cap_mb(true, false, 100, 300), cap_mb(400));

    // Non-sliced (`sliced = false`: macOS watchdog, or Linux without a slice): enforcement covers
    // only the client's process tree while containers get `--memory` via NICELY_CONTAINER_ARGS,
    // so the client cap stays cap_mb(grant_mem) when client memory was declared, and 0 otherwise.
    assert_eq!(hard_cap_mb(false, false, 500, 0), 0);
    assert_eq!(hard_cap_mb(false, true, 100, 0), cap_mb(100));
    assert_eq!(hard_cap_mb(false, true, 100, 300), cap_mb(100));
    assert_eq!(hard_cap_mb(false, false, 0, 300), 0);
    assert_eq!(hard_cap_mb(false, false, 100, 300), 0);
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
    };
    let declared = |mem_fixed, mem_per_worker| Want {
        cpu_min: 1,
        cpu_max: 1,
        mem_per_worker,
        mem_fixed,
    };

    // Unmarked 5354 MB slice peak (containers included): a --container-mem request ignores it so
    // the declared client share wins (or 0 if omitted), rather than 6693 MB + container_mem.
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

    // Once a marked 420 MB client-only run exists, --container-mem sizes from ceil(420 * 1.25)
    // = 525 MB, ignoring the unmarked 5354 MB entry.
    let mixed = [run(5354, false, false), run(420, true, false)];
    assert_eq!(
        sized(declared(0, 0), &mixed, true),
        (declared(525, 0), Some(525))
    );
    assert_eq!(
        sized(declared(300, 0), &mixed, true),
        (declared(525, 0), Some(525))
    );
    // Declared --mem is still a floor when it exceeds the client-only estimate.
    assert_eq!(
        sized(declared(1000, 0), &mixed, true),
        (declared(1000, 0), Some(525))
    );

    // Non---container-mem requests ignore marked client-only entries and use unmarked entries so
    // undeclared containers are never under-booked.
    assert_eq!(
        sized(declared(300, 0), &mixed, false),
        (declared(6693, 0), Some(6693))
    );
    assert_eq!(
        sized(declared(300, 0), &[run(420, true, false)], false),
        (declared(300, 0), None)
    );

    // A finished run in one memory domain does not settle a kill in the other domain.
    let cross_settled = [run(800, true, true), run(5354, false, false)];
    assert_eq!(history::estimate(&cross_settled, 0, 0, 1, true), Some(1000));
    let cross_settled_rev = [run(6000, false, true), run(420, true, false)];
    assert_eq!(
        history::estimate(&cross_settled_rev, 0, 0, 1, false),
        Some(7500)
    );
}

#[test]
fn duration_and_cpu_learning_still_use_both_marked_and_unmarked_runs() {
    let unmarked = history::Run {
        workers: 8,
        mb: 5354,
        killed: false,
        failed: false,
        unmeasured: false,
        client_only: false,
        dur_ms: 20_000,
        cpu_ms: Some(60_000),
        peak_mc: Some(4000),
    };
    let marked = history::Run {
        workers: 8,
        mb: 420,
        killed: false,
        failed: false,
        unmeasured: false,
        client_only: true,
        dur_ms: 10_000,
        cpu_ms: Some(16_000),
        peak_mc: Some(2000),
    };
    let mixed = [unmarked, marked];
    assert_eq!(history::duration(&mixed), 20_000);
    assert_eq!(history::peak_mc(&mixed), Some(4000));
    assert_eq!(history::cores(&mixed), Some(3.8));
    assert_eq!(history::cap(&mixed), Some(5.0));
    assert_eq!(history::model(&mixed).len(), 2);
}

#[test]
fn client_only_marker_round_trips_through_write_and_load_and_stays_backwards_compatible() {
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
        },
    ];
    for r in runs {
        history::record_to(&file, r);
    }

    let loaded = history::load_from(&file);
    assert_eq!(loaded, runs);

    // Every written line keeps numeric fields in positions 0..=4 (after optional "failed") and
    // preserves `killed`/`unmeasured`, so 0.8.14/0.8.15 readers parse all known fields and ignore
    // the unknown trailing token.
    let raw = std::fs::read_to_string(&file).unwrap();
    for (line, expected) in raw.lines().zip(runs.iter()) {
        let mut f: Vec<&str> = line.split_whitespace().collect();
        let failed = f.first() == Some(&"failed");
        if failed {
            f.remove(0);
        }
        assert_eq!(failed, expected.failed);
        assert_eq!(
            f.first().and_then(|v| v.parse::<usize>().ok()),
            Some(expected.workers)
        );
        assert_eq!(
            f.get(1).and_then(|v| v.parse::<u64>().ok()),
            Some(expected.mb)
        );
        assert_eq!(
            f.get(2).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0),
            expected.dur_ms
        );
        assert_eq!(
            f.get(3).and_then(|v| v.parse::<u64>().ok()),
            expected.cpu_ms
        );
        assert_eq!(
            f.get(4).and_then(|v| v.parse::<u64>().ok()),
            expected.peak_mc
        );
        assert_eq!(f.contains(&"killed"), expected.killed);
        assert_eq!(f.contains(&"unmeasured"), expected.unmeasured);
    }
}

#[test]
fn history_client_only_rule_is_consistent_across_sliced_and_non_sliced_runs() {
    // Sliced with host-booked cmem: history_peak_mb records CMD's scope peak (client-only).
    assert!(history_client_only(true, 8704, 8704));
    // Sliced with cmem_host == 0 (e.g. clamped or ungoverned): history_peak_mb records the slice
    // peak (container-inclusive), so do not mark client-only.
    assert!(!history_client_only(true, 8704, 0));
    // Sliced without --container-mem: records the slice peak.
    assert!(!history_client_only(true, 0, 0));
    // Non-sliced (macOS or Linux without a task slice) with --container-mem: process-tree /
    // app-scope peak never includes containers, so mark client-only.
    assert!(history_client_only(false, 200, 200));
    assert!(history_client_only(false, 200, 0));
    // Non-sliced without --container-mem: stay unmarked so non-cmem runs keep learning.
    assert!(!history_client_only(false, 0, 0));
}
