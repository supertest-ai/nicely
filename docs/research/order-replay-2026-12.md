# Within-run order replay, 2026-12-14

Question: in group mode the within-run sort key is `(class, run arrival, Reverse(est_ms), seq)`
(longest task first). After #148's P2 charge decay, should that order change before 0.10.0?

## Method

- Harness: `src/order_replay.rs`, a test-only module. Reproduce it with
  `ORDER_REPLAY_DATA=<dir> cargo test --release --bin nicely order_replay -- --include-ignored --nocapture`.
  It ports the stand-in what-if harness (`standin-099/harness-memraise`, Replayed-CF model) onto
  main at 69fa691, so #148 P1/P2 and #146 are included.
- Closed loop: arrivals, durations, CPU and RSS come from the recording. Grant times come from the
  engine, so a different order moves every later start and finish. Samples are upsampled to 1 s,
  and `mem_avail` moves by the difference between replayed and recorded RSS.
- Config: each instance's recorded `server_start` (group, `v1_peak`, feedback on). The #199 raise
  is applied to instances recorded at budget 18,432 MB and ceiling 24,576 MB: **budget 23,338 MB,
  ceiling 26,154 MB**. These are the latest values in `build-server-analysis/standin-099/memraise`,
  and they match the 22.8 GiB budget in the supplier-queue notes. The raise lifts `mem_avail` by
  `min(1,578, host MemAvailable − recorded)`, using the stepwatch host rows.
- Widths: `variant-d-declarations.txt` (sha256 `0175857e…`). `--cpus` is `width_from_bk_sust` and
  `--mem` is the step ladder. prototype-runner:build-prod and screen-mirror:build-prod were
  corrected to 768M, per the coordinator's ruling. Stand-ins are marked `unmeasured`, because their
  BuildKit CPU runs outside the task.
- Data: `standin-solo/host-stepwatch/events-b0{1,2}.jsonl`. These are byte-for-byte supersets of
  `build-server-analysis/raw/events-b0{1,2}.jsonl`, which ends at 12-10 14:27Z and does not contain
  the burst. They run on to 20:25Z.
  - The burst window is **2026-12-10 19:40–19:55Z**, the window every earlier burst replay used.
    The brief's "12/11" refers to this burst: no event log from 12/11 was available.
  - The whole-log window is 12-08 16:37Z to 12-10 20:25Z: 11,664 tasks on b01 and 11,379 on b02.
- Orders:
  - **(a)** Today's key.
  - **(b)** `Reverse(est_ms)` dropped, so tasks within a run go in arrival order.
  - **(c)** Today's key, plus same-run tasks may start ahead of a waiting wide head within a bound
    that does not delay the head.
- A run is the scheduler's `RunId` (`group`), scoped to its server instance. Run completion is the
  time from the run's first arrival to its last task's completion. "Later/earlier than (a)" counts
  runs that moved by more than 1 s.
- Determinism: each cell was replayed twice and the hashes of the full effect streams compared.
  Invariants: `check_invariants()` ran after every batch.

## Results

| host | window | order | task-min waiting | runs | run p50 s | run p90 s | run max s | later than (a) | earlier than (a) | worst slip s | pool shrinks | max booked CPUs (widths / charge) | invariant violations | deterministic |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| build-01 | burst | a today | 87.8 | 4 | 93 | 780 | 780 | 0 | 0 | 0 | 4 | 40 / 32.8 | 0 | yes |
| build-01 | burst | b no Reverse(est) | **47.5** | 4 | 93 | 780 | 780 | 0 | 0 | 0 | 3 | 40 / 33.0 | 0 | yes |
| build-01 | burst | c backfill bound | 87.8 | 4 | 93 | 780 | 780 | 0 | 0 | 0 | 4 | 40 / 32.8 | 0 | yes |
| build-01 | whole | a today | 1119.4 | 627 | 82 | 808 | 2962 | 0 | 0 | 0 | 248 | 86 / 32.9 | 0 | yes |
| build-01 | whole | b no Reverse(est) | **883.8** | 627 | 82 | 808 | 2962 | 9 | 8 | 56 | 247 | 90 / 33.0 | 0 | yes |
| build-01 | whole | c backfill bound | 1119.4 | 627 | 82 | 808 | 2962 | 0 | 0 | 0 | 248 | 86 / 32.9 | 0 | yes |
| build-02 | burst | a today | 0.1 | 5 | 66 | 628 | 628 | 0 | 0 | 0 | 0 | 36 / 31.6 | 0 | yes |
| build-02 | burst | b no Reverse(est) | 0.1 | 5 | 66 | 628 | 628 | 0 | 0 | 0 | 0 | 36 / 31.6 | 0 | yes |
| build-02 | burst | c backfill bound | 0.1 | 5 | 66 | 628 | 628 | 0 | 0 | 0 | 0 | 36 / 31.6 | 0 | yes |
| build-02 | whole | a today | 881.5 | 682 | 73 | 729 | 8056 | 0 | 0 | 0 | 217 | 88 / 33.0 | 0 | yes |
| build-02 | whole | b no Reverse(est) | **674.6** | 682 | 73 | 729 | 8056 | 6 | 4 | 29 | 218 | 88 / 40.2 | 0 | yes |
| build-02 | whole | c backfill bound | 881.5 | 682 | 73 | 729 | 8056 | 0 | 0 | 0 | 217 | 88 / 33.0 | 0 | yes |

Where the waiting went, in task-minutes:

| host | window | order | cpu | cpu_feedback | mem | reservation |
|---|---|---|---:|---:|---:|---:|
| b01 | burst | a | 44.9 | 30.7 | 4.1 | 8.1 |
| b01 | burst | b | 38.2 | 0 | 5.6 | 3.6 |
| b01 | whole | a | 499.5 | 186.0 | 347.5 | 84.8 |
| b01 | whole | b | 368.4 | 123.8 | 315.3 | 76.3 |
| b02 | whole | a | 470.8 | 97.3 | 269.3 | 44.0 |
| b02 | whole | b | 308.8 | 58.4 | 253.3 | 54.0 |

## Findings

1. **(b) cuts waiting by 21–46% with #148 already in.** On the b01 burst, waiting falls from 87.8
   to 47.5 task-min, and the `cpu_feedback` wait disappears (30.7 → 0). With longest-first, the wide
   head still starts first and drives the feedback trim even with P2 decay; in arrival order, it
   does not. On the whole log, waiting falls 21% on b01 and 23% on b02.
2. **Run completion barely moves.** p50, p90 and max are identical in every cell. Over the whole
   log, (b) finishes 9 runs later and 8 earlier on b01 (worst slip 56 s), and 6 later and 4 earlier
   on b02 (worst 29 s). The long tail that LPT guards against does not show up here. One limit
   applies: arrivals are replayed at their recorded times, not on dependency completion, so a run's
   end is bounded below by its last recorded arrival. This understates how much run completion can
   move, in both directions.
3. **(c) is today's behaviour.** The rule "same-run tasks may start ahead of a waiting head if they
   don't delay its reservation" is the existing EASY backfill. Behind a head of the same run and
   class, the `on_time` and `spare` kinds apply: 212 such backfills in (a)'s b01 burst, and 1,782
   over b01's whole log. The only place today's code is stricter is when a head is waiting with
   **no** reservation: then everything behind it is held.
   - The harness implements (c) as extra backfill in that branch: a same-run task may start inside
     `free − head minimum`, with no memory pressure.
   - That branch was entered **0 times** on either host over the whole log (`no_reservation_holds`).
     So (c) is identical to (a), by construction and in the replay.
4. **Safety:** no invariant violations, and every cell replays deterministically.
   - Pool shrinks are the same to within one.
   - Under (b), b02's whole-log peak live charge reaches 40.2 cores against a 32-core pool. This is
     V1Peak burst debt that the invariants allow. Under (a) the peak is 33.0. It is one peak in
     51 hours, outside the burst, and worth watching in the dev soak.
   - Peak booked widths (86–90) exceed 32 in every order, because charge, not width, is what the
     pool conserves.

## Recommendation

**(b): drop `Reverse(est_ms)` from the group-mode key, so tasks within a run go in arrival order.**

- It is the only order that changes anything: 21–46% less waiting, and the burst's
  feedback-driven wait removed.
- Run completion p50, p90 and max are unchanged, and slips are under a minute.
- (c) adds nothing over today's backfill on this data.

**Is it breaking?** No. It removes no flag, exit code, wire field, config key or output field, and
no consumer can observe it except as timing. It is a documented-policy change: `docs/how-it-works.md`
says "longest expected task first within a run (Graham's LPT)" in two places. The release notes
should list it under **Changed**, not **Breaking**. Because it is not breaking, it does not have to
ship in 0.10.0. 0.10.0 can be tagged without it, and (b) can follow in a 0.10.x after a dev soak on
tkol and Orchestra, watching the live-charge peak noted in finding 4. Putting (b) into 0.10.0 is
safe too, if the coordinator prefers one roll.
