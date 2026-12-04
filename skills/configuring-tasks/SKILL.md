---
name: configuring-tasks
description: Use when declaring or re-declaring nicely's `--cpus` and `--mem` (and `--mem-per-worker`, `--class`, `--key`) for a build, test or check task, such as a moon task wrapped as `nicely --cpus … -- cmd {cpus}`, or when deciding from the event record whether a task's declared width is right.
---

# Configuring tasks for nicely

A task is declared by the line in front of its command:

```
nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] [--key K] -- CMD...
```

In a moon task that's `command: nicely --cpus … -- cmd {cpus}`. nicely fills in `{cpus}` and
`{workers}` (both the granted CPUs) and `{mem}` (granted MB) anywhere in CMD, and sets
`NICELY_CPUS`, `NICELY_WORKERS` and `NICELY_MEM_MB`. With `NICELY` unset (or not `1`), nicely
runs CMD directly with `{cpus}` = the top of `--cpus`, capped at the CPUs available, so the
declaration is also the task's width on machines that don't govern.

The rule: **does the tool use parallelism? Yes, it may ask for up to the machine's cores; no, it
asks for 1.** Then measurement narrows it.

## 1. Does the tool spread work over a worker count?

Look for a flag or environment variable that sets how many workers or threads it runs, and check
that more of them really does more work at once. No such knob, or it doesn't help: `--cpus 1`.
A tool that can't use `{cpus}` gains nothing from a range; it only holds CPUs it leaves idle.

```yaml
tasks:
  typecheck:
    command: nicely --cpus 1 --mem 800M -- tsc --noEmit
  install:
    command: nicely --cpus 1 --mem 1G -- npm ci
```

Setup and install steps (dependency installs, code generation, migrations) are mostly waiting on
disk or network: `--cpus 1`.

## 2. If it does: a range, with `{cpus}` passed to the tool

Declare `--cpus 1..N` and pass `{cpus}` to the tool's worker flag. The bottom is the narrowest
width at which the task makes progress, which is rarely more than 1. The top is its knee: the
width past which it stops getting faster (the cores of the machine if you don't know yet).

A range and a single width schedule differently:

- **A range** (`--cpus 1..8`) starts as soon as its minimum fits, at the widest width that's free
  then, up to its top. With `1..N` it starts on one free CPU rather than wait.
- **A single width** (`--cpus 4`) is rigid: it waits until all 4 are free.
- **Either way the width is fixed for the run.** A task started at 2 stays at 2 after CPUs come
  back; its next run gets its chance at more.
- **History caps a range.** Each run records the most cores it kept busy at once (over 1 s
  windows). Later grants are capped at that peak plus 25%, never below the minimum, so a suite
  declared `1..16` that never keeps more than 2 cores busy isn't handed 16. A run that kept every
  worker busy says nothing about how many more it could use, so it lifts the cap.

A minimum above what the task can use only makes it wait for CPUs it then leaves idle. Keep
minimums low; let the top and the learned cap do the limiting.

### Test suites

```yaml
tasks:
  test:
    command: nicely --cpus 1..8 --mem-per-worker 300M -- vitest run --maxWorkers={cpus}
  test-js:
    command: nicely --cpus 1..8 --mem-per-worker 300M -- jest --maxWorkers={cpus}
  test-py:
    command: nicely --cpus 1..8 --mem-per-worker 250M -- pytest -n {cpus}
  e2e:
    command: nicely --cpus 1..6 --mem-per-worker 450M -- playwright test --workers={cpus}
```

### Builds

```yaml
tasks:
  build-native:
    command: nicely --cpus 1..16 --mem-per-worker 200M -- ninja -C build -j {cpus}
  build-make:
    command: nicely --cpus 1..16 --mem-per-worker 200M -- make -j{cpus}
  build-go:
    command: nicely --cpus 1..12 --mem 2G -- go build -p {cpus} ./...
  build-rust:
    command: nicely --cpus 1..16 --mem 4G -- cargo build -j {cpus}
```

`go build -p` limits how many compiles and links run at once (it defaults to GOMAXPROCS).

make and cargo can also share a jobserver: the older `nicely run -n N --class C -- CMD` mode
leases up to N tokens and runs CMD with `MAKEFLAGS` and `CARGO_MAKEFLAGS` set to a private
jobserver, whose tokens the server rebalances while it runs. It takes no `--cpus`, `--mem` or
placeholders and records no history; prefer a `nicely --cpus` line unless you need tokens to move
mid-run.

### Tools with their own thread pools

A tool that sizes a thread pool from the machine's cores reads it from an environment variable or
a flag. `{cpus}` is replaced anywhere in CMD, so set the variable through `env`:

```yaml
tasks:
  lint-rust:
    command: nicely --cpus 1..8 --mem 1G -- env RAYON_NUM_THREADS={cpus} ./target/release/linter
  scan:
    command: nicely --cpus 1..8 --mem 1G -- env GOMAXPROCS={cpus} ./bin/scanner
```

Without it the tool starts a thread per core whatever it was granted. On Linux each task's scope
has `CPUQuota` set to its CPUs (unless `NICELY_CPU_LIMIT=none`), so extra threads only contend; on
macOS nothing limits them.

## 3. Then check its history, and re-declare

The event record (`~/.local/state/nicely/events-YYYY-MM.jsonl`, fields in
[docs/analysis.md](../../docs/analysis.md)) has, per task, the width it ran at, its duration and
its CPU time. `cpu_ms / duration_ms` is the cores it used on average, and
`cpu_ms / (width * duration_ms)` the share of its grant it used. In `duckdb`:

```sql
CREATE VIEW ev AS
SELECT * FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true);

SELECT task, count(*) AS runs,
       min(cpus_min) AS declared_min, max(cpus_max) AS declared_max,
       round(median(width), 1) AS granted,
       round(median(cpu_ms::DOUBLE / duration_ms), 2) AS cores_used,
       round(median(cpu_ms::DOUBLE / (width * duration_ms)), 2) AS used_of_granted,
       round(median(duration_ms) / 1000, 1) AS median_s
FROM ev
WHERE kind = 'task' AND ran AND exit::INT = 0 AND NOT oom
  AND cpu_ms IS NOT NULL AND duration_ms > 0
GROUP BY task
ORDER BY used_of_granted;
```

`cpus_min` and `cpus_max` are the declared range; the learned cap shows only in `width`, which
never exceeds it.

How to read it:

- **Used under one core: declare 1.** Parallel-capable tools on small inputs often stay serial.
  For instance a per-package type-checker declared `4..32` might use a median 0.29 cores, 0.28 of
  its grant: `--cpus 1`. A minimum of 4 only made it wait for 4 free CPUs and hold 3 idle.
- **Scales: keep a range, narrowed to the widths that pay.** Compare duration against width
  (query 1 in docs/analysis.md finds the knee from runs at different widths). For instance a unit
  suite declared `4..16` that ran about 1.8× faster at 2.5 to 3 times the width earns a range,
  from 1 to the width where it stops getting faster.
- **A low `used_of_granted` at every width** means serial phases or fewer workers than `{cpus}`:
  check that `{cpus}` actually reaches the tool.

`nicely status --brief` and `nicely top` show each running task's cores used against its grant,
for a quick look before there's enough history to query.

`--cpus` takes whole numbers (at least 1), so a task can't declare less than one core even if it
averages 0.3.

## Memory: `--mem` and `--mem-per-worker`

- **`--mem SIZE`** is memory for the whole task: a single-threaded tool, or one with a fixed
  footprint.
- **`--mem-per-worker SIZE`** is memory per worker. The memory granted follows the width, and the
  workers are at most memory ÷ per-worker.
- **Both**: `--mem` is the fixed part and `--mem-per-worker` each worker's share on top.

Sizes are `1.5G`, `300M`, `512K` or plain MB. A declaration is only the cold-start default: after
a run, the request is the highest measured peak of the last 10 runs plus 25% (per worker when
declared per worker). An under-declared task is OOM-killed once, past 1.5× its grant (at least
256 MB over it), before history catches up, so declare a little high on a new task. Query 2 in
docs/analysis.md compares grants against peaks.

## Class and key

- **`--class interactive|gate|background`** orders the queue only: interactive before gate before
  background. The default is `background`, or `NICELY_CLASS`. It never changes the OS priority.
- **`--key K`** names the task's history. Without it history is keyed by `MOON_TARGET`, else the
  whole command line, so outside moon a change to the command starts the history again. Give one
  to a task run outside moon, or to keep a history across a command change:

```
nicely --cpus 1..8 --mem-per-worker 300M --class interactive --key app:test -- vitest run --maxWorkers={cpus}
```

The task syntax is additive-only: a line that works today keeps working with later versions.
