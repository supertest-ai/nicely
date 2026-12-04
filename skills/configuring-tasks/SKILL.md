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

How a range is granted depends on the server's `--sched` mode (set through `NICELY_SERVE_ARGS`;
the README recommends `--sched group`). In every mode the width is also bounded by memory: a task
with `--mem-per-worker` gets no more workers than the free memory (less its `--mem`) funds, so it
can start narrower than the free CPUs allow.

- **`--sched group` or `easy`.** The task at the head of the queue starts as soon as its minimum
  fits, at the widest width that's free then, up to its top: with `1..N` it starts on one free
  CPU rather than wait. A task behind the head starts only by backfilling: when it's expected to
  end before the head's reservation, or fits in what the head's minimum leaves (for a task of a
  younger run than the head's, only what the head can't use even at its widest). So a `1..8` can
  stay queued with a CPU free, behind a head holding a reservation for 8.
- **History caps a range there.** Each run records the most cores it kept busy at once (over 1 s
  windows). A run *stopped short* when that peak plus 25% is below its worker count; a run whose
  peak plus 25% reaches it was *busy* (a 2-worker run peaking at 1.6 cores counts as busy). The
  cap is the highest stopped-short peak plus 25%, rounded up to whole CPUs and never below the
  minimum, so a suite declared `1..16` that peaks at 2 cores is handed at most 3. A busy run says
  nothing about how many more it could use, so it removes the cap, unless a wider run that stopped
  short peaked at least as high.
- **`--sched fifo` (the default).** Tasks start in class and arrival order, each at whatever fits
  between its minimum and top, sharing the free CPUs evenly with the tasks still waiting behind
  it. The first task whose minimum doesn't fit holds every task behind it. There is no learned
  cap: an idle machine hands a `1..8` task 8 every time.
- **A single width** (`--cpus 4`) is rigid in every mode: it waits until all 4 are free, and
  history never narrows it. One wider than the pool is clamped to the pool, so it waits for the
  machine to be free rather than forever.
- **The width is fixed for the run.** A task started at 2 stays at 2 after CPUs come back; its
  next run gets its chance at more.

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

make, cargo and ninja can also take a jobserver from `nicely run [-n N] [--class C] -- CMD`:

- **On its own** it asks the server for a lease of up to N tokens (default: the CPUs available),
  which the server rebalances while CMD runs. It always needs a server: with `NICELY` unset and no
  server running it fails ("cannot reach server", exit 70) instead of running CMD.
- **Inside a governed task** (`nicely --cpus 1..16 -- nicely run -- make`) it asks nobody: CMD
  gets a private jobserver of N tokens, never more than the task's grant. With governing off the
  outer `nicely` becomes the command, so the inner `nicely run` is on its own again and needs a
  server.
- `MAKEFLAGS` names the jobserver twice: as inherited descriptors (`--jobserver-fds=R,W`, which
  GNU Make 3.81 and later read), then as a fifo (`--jobserver-auth=fifo:PATH`, which GNU Make
  4.4+, cargo and ninja take). A fifo path with spaces is named by descriptor only.

It takes no `--mem` or placeholders and records no history of its own. `make -j{cpus}` in a
`nicely --cpus` line works with governing off too; use `nicely run` when you need tokens shared
across a build's sub-makes.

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

Without it the tool starts a thread per core whatever it was granted. `GOMAXPROCS` limits the
threads running Go code at once, not every thread the process has. From Go 1.25, for a main module
whose `go.mod` says `go 1.25` or later, the Linux default follows the cgroup's CPU limit, but
rounded up and at least 2 on a machine with 2 or more CPUs, so a 1-CPU grant still gets 2. Older
binaries ignore the limit. Keep `GOMAXPROCS={cpus}` explicit.

How hard the CPU grant is depends on where the task runs:

- **Linux, top-level task:** a systemd scope with `CPUQuota` set to its CPUs, so extra threads
  only contend with each other. `NICELY_CPU_LIMIT=none` drops the quota.
- **`NICELY_CGROUP=0`, no `systemd-run`, macOS, or a nested task** (a `nicely` inside another's
  grant, which stays in its parent's scope): no quota of its own. The grant is only the worker
  count you pass the tool; a tool that ignores `{cpus}` uses what it likes.

## 3. Then check its history, and re-declare

The event record (`~/.local/state/nicely/events-YYYY-MM.jsonl`, fields in
[docs/analysis.md](../../docs/analysis.md)) has a `task` line per run with the width it ran at,
its duration and its CPU time. `cpu_ms / duration_ms` is the cores it used on average, and
`cpu_ms / (width * duration_ms)` the share of its grant it used. This query needs task lines that
have `cpu_ms` (older lines don't; it skips them). It declares its columns so that it also binds
on a short or old log. In `duckdb`:

```sql
CREATE VIEW tasks AS
SELECT * FROM read_json('~/.local/state/nicely/events-*.jsonl', format = 'newline_delimited',
  columns = {kind: 'VARCHAR', task: 'VARCHAR', ran: 'BOOLEAN', exit: 'BIGINT', oom: 'BOOLEAN',
             cpus_min: 'BIGINT', cpus_max: 'BIGINT', width: 'BIGINT',
             duration_ms: 'BIGINT', cpu_ms: 'BIGINT'})
WHERE kind = 'task';

SELECT task, cpus_min, cpus_max, width, count(*) AS runs,
       round(median(duration_ms) / 1000, 1) AS median_s,
       round(median(cpu_ms / duration_ms), 2) AS cores_used,
       round(median(cpu_ms / (width * duration_ms)), 2) AS used_of_granted
FROM tasks
WHERE ran AND exit = 0 AND oom IS NOT TRUE AND cpu_ms IS NOT NULL AND duration_ms > 0
GROUP BY ALL
ORDER BY task, cpus_min, cpus_max, width;
```

`cpus_min` and `cpus_max` are the `--cpus` range as written, so a re-declared task gets separate
rows for each declaration; the learned cap shows only in `width`.

`task` is a label, not the history's key. The label is `MOON_TARGET`, else `--key`, else the
command's basename. The history is keyed by `--key`, else `MOON_TARGET`, else the whole command
line. The record has no key field, so runs with separate histories can share one label:

- two unkeyed commands outside moon with the same program (`pytest a/`, `pytest b/`);
- several `nicely --key …` lines inside one moon task, which all carry its `MOON_TARGET`.

Tell them apart by their declared range, or by `run` and time, before reading their rows; or give
each its own moon task, or outside moon its own `--key`.

How to read it:

- **Judge by duration across widths, not by cores alone.** Compare `median_s` between widths on
  comparable inputs (a quiet machine, the same change), several runs each. A tool that waits on
  I/O, or works in bursts, can average well under one core and still finish much faster when
  wider. Query 1 in docs/analysis.md finds the knee: the narrowest width within 10% of the best.
- **Narrow the top to the knee you measured.** The minimum is a separate question: lower it to 1
  only after comparable runs at width 1 show that's fast enough. A job with 4 CPU-seconds of
  parallel work and 9 s of I/O takes 10 s at 4 and at 16, but 13 s at 1. A range `1..N` gets runs
  at narrow widths by itself when the machine is busy.
- **For instance**, a per-package type-checker declared `4..32` might use a median 0.29 cores (at
  most about 0.07 of even its narrowest grant) and take as long at 4 as at 16. Its knee is 4 at
  most, so declare `1..4`: its minimum of 4 only made it wait for 4 free CPUs and hold at least 3
  idle. If its runs at 1 then take as long as at 4, declare `--cpus 1`.
- **Faster when wider: keep a range, narrowed to the widths that pay.** For instance a unit suite
  declared `4..16` that ran about 1.8× faster at 2.5 to 3 times the width earns a range, from 1
  to its knee.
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

Sizes are `1.5G`, `300M`, `512K` or plain MB. A declaration is only the cold-start default. After
a run, the request is the highest measured peak of the last 10 runs plus 25%. With
`--mem-per-worker` that replaces only the per-worker share (each run's peak per worker, less the
declared `--mem` spread over the wider of the range's top and that run's width); the declared `--mem` stays as the fixed part.

Past 1.5× its grant (at least 256 MB over it) a task is killed. Its real peak is unknown, so the
kill is recorded as twice what was seen (at least the cap), and the next run asks for that plus
25%. A task that needs more still is killed again and asks for double again, so a badly
under-declared task can take a few runs to fit. With `--mem-per-worker`, a kill counts until a
later run finishes at no more workers. Declare a little high on a new task. Query 2 in
docs/analysis.md compares grants and estimates against peaks.

## Class and key

- **`--class interactive|gate|background`** orders the server's queue: interactive before gate
  before background. The default is `background`, or `NICELY_CLASS`. An interactive task may also
  start on credit within a small reserve of CPUs. It never changes the OS priority. Nested tasks
  queue in their parent's grant first come, first served, whatever their class.
- **`--key K`** names the task's history, ahead of `MOON_TARGET`. Without it the history is keyed
  by `MOON_TARGET`, else the whole command line, so outside moon a change to the command starts
  the history again. Give one to a task run outside moon, or to keep a history across a command
  change:

```
nicely --cpus 1..8 --mem-per-worker 300M --class interactive --key app:test -- vitest run --maxWorkers={cpus}
```

The task syntax is additive-only: a line that works today keeps working with later versions.
