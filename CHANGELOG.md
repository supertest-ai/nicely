# Changelog

Notable changes to nicely. Release notes on GitHub are generated from merged pull requests; this
file records changes whose effect a reader of those notes could miss.

## Unreleased

### Changed

- **`--sched group` starts a run's tasks in arrival order.** The queue key within a run was
  `(class, run arrival, longest expected first, arrival)`; it is now `(class, run arrival,
  arrival)`. Runs still go oldest first, and EASY backfilling is unchanged. No flag, exit code,
  wire field or output changes.
  - **Who is affected:** every host running the server in group mode (the default). Each sees a
    different order of tasks within a run.
  - **Why:** replaying the build-01 and build-02 event logs (12-08 to 12-10) cut task-minutes
    spent waiting by 21% on build-01 and 23% on build-02, and from 87.8 to 47.5 in the
    build-01 burst of 12-10. Run completion p50, p90 and max did not change.
  - **Cost:** in that replay 9 of 627 runs on build-01 and 6 of 682 on build-02 finished later
    (8 and 4 finished earlier). The worst slip was 56 s.
