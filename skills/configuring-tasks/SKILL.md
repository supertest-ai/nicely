---
name: configuring-tasks
description: Put nicely in front of heavy build, test, lint, type-check and install commands, with the tool's worker knob and --cpus, --mem, --mem-per-worker, --class and --key, and adopt a repository's mise, Make, moon, package or script tasks with the bundled find-tasks script. Use when about to run such a command yourself on a machine with nicely, or when writing, editing or auditing build tasks or a nicely line; not for running or configuring the nicely server.
---

# Configuring tasks for nicely

nicely governs a command through the line in front of it. The task syntax is not yet frozen:
until a declared stabilisation point, a release may break a line when needed to get the API right
(listed under **Breaking** in the release notes with the first enforcing version); after
stabilisation, it becomes additive-only (see
[CONTRIBUTING.md](https://github.com/supertest-ai/nicely/blob/main/CONTRIBUTING.md#the-compatibility-rule)):

```
nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class C] [--key K] [--unmeasured] [--provisional] [--probe-json] -- CMD...
```

- In CMD, `{cpus}` and `{workers}` become the granted CPUs and `{mem}` the granted MB, anywhere in
  an argument (`--maxWorkers={cpus}`). nicely also sets `NICELY_CPUS`, `NICELY_WORKERS` and
  `NICELY_MEM_MB` for CMD, but only the placeholders are covered by the compatibility rule.
- CMD is run directly, not through a shell. `nicely … -- a && b` governs only `a`; to govern a
  compound command, give it one: `-- sh -c 'a -j{cpus} && b'`.
- With governing off (`NICELY` set and not `1`, or unset with no `govern = true` in
  `~/.config/nicely/config.toml`), nicely becomes CMD (same pid, signals and exit code) with `{cpus}`
  = the top of `--cpus`, capped at the CPUs available, and `{mem}` = `--mem` + that width ×
  `--mem-per-worker`. The line is safe to commit for machines that don't govern, and its top is the
  task's width there.
- Sizes: `450M`, `1.5G`, `1024K`, or plain MB. `--cpus` takes whole CPUs only (`1`, `4`, `2..8`,
  `1..`, `1..all`). Open-ended `A..` and `A..all` resolve their ceiling to the machine's available
  CPUs (at least `A`, matching `A..A`). A bad line prints nicely's usage and exits 64 without
  running anything.

## One-off commands

The short shared-machine policy is available with `nicely agent print`. Use the examples and
worker flags below when deciding how to wrap a heavy command once.

```sh
nicely --cpus 1..8 --mem-per-worker 500M --key nicely:test -- cargo test -j {cpus} -- --test-threads={cpus}
nicely --cpus 1..8 --mem-per-worker 250M --key api:test -- pytest -n {cpus}
nicely --cpus 1 --mem 1G --key web:typecheck -- tsc --noEmit
nicely --cpus 1..4 --mem 1G --container-mem 2G --key api:integration -- pytest -n {cpus} tests/integration
nicely --cpus 1..12 --mem 500M --container-mem 1G --container-mem-per-worker 750M --key web:e2e -- playwright test --workers={cpus}
```

| Tool | Knob |
|---|---|
| `cargo build`, `check`, `clippy`, `doc` | `-j {cpus}` |
| `cargo test` | `-j {cpus} -- --test-threads={cpus}` |
| `pytest` (with pytest-xdist) | `-n {cpus}` |
| `go test`, `go build` | `-p {cpus}` |
| `vitest`, `jest` | `--maxWorkers={cpus}` |
| `playwright test` | `--workers={cpus}` |
| `make`, `ninja`, `ctest` | `-j {cpus}` |
| `tsc`, `webpack`, `vite build`, `npm ci`, `pip install`, `uv sync` | none: `--cpus 1` |

Replace a worker count the command already passes (`-n auto`, `-j8`) with the knob. Light commands
such as `git`, `rg`, and small formatter runs stay unwrapped. Check for a compile or
worker fan-out even when running a single test. Running an
unwrapped entrypoint (`mise run test`) is the same case, but it can only use `{cpus}` if it takes
a worker count you can pass; otherwise declare the width it spawns on its own, and point out the
missing wrap rather than editing the entrypoint unasked.

## Adopt a build script

To make a repository's tasks play nicely, when asked to:

1. **Find.** Run `scripts/find-tasks` from this skill's folder, at the repository root (or with
   the files and directories to read). It reads mise tasks, Makefiles, moon tasks, package.json
   scripts and any shell script you name, and prints one line per command:
   `path:line  task  command  STATUS  knob`. STATUS is `wrapped`, `HEAVY`, `light`,
   `orchestrator` (runs another task) or `?` (not recognised). `--json` gives the same rows with
   a `suggest` line for each HEAVY one. Read every `?` row yourself; when a task runs a script
   (`bash scripts/ci/test.sh`), run find-tasks on that script too.
2. **Look for central wrapping.** A repository may govern its tasks some other way: a wrapper
   script every task calls, or inherited task config (moon's `.moon/tasks`, a shared mise include)
   that puts `nicely` in front. find-tasks reads each line alone, so those commands show as
   unwrapped. Search (`rg -n --hidden 'nicely' -g '!target' -g '!node_modules'`) and leave
   commands already governed that way alone.
3. **Decide ownership.** Wrap each HEAVY command once, in the leaf that does the work, so every
   caller (people, agents, CI, hooks) gets the same declaration. Never wrap an `orchestrator` row
   (`mise run`, `moon run`, `npm run` of another script, a Make target that only calls make): wrap
   the leaf it runs. A wrapper inside another wrapper's command subdivides the outer grant, so a
   doubled wrap lets the outer declaration decide the inner task's resources.
4. **Choose `--cpus`** from the knob: a knob takes `--cpus 1..N` with `{cpus}` passed to it (`N` is
   the knee, below; `1..` or `1..all` when no lower knee is known); `none` takes `--cpus 1`.
5. **Measure memory once.** Run the command unwrapped under `/usr/bin/time -l` (macOS; maximum
   resident set size in bytes) or `/usr/bin/time -v` (Linux, GNU time; in KB). That is the largest single
   process's peak. Declare a little above it: as `--mem` for a single-process tool, and as
   `--mem-per-worker` when each worker is its own process (jest, vitest, pytest-xdist, the
   compilers under cargo, make or ninja). For workers that are threads of one process, divide it
   by the worker count it ran with.
6. **Class and key.** Pick the class (below). Give every non-moon task a stable `--key
   <project>:<task>`, unique per command; inside a moon task leave it out.
7. **Edit** the file at the row's line, starting from `suggest`. Keep the file's own form: quotes
   escaped inside a TOML or JSON string, a Make recipe's `@`, `exec` on a script's last command.
8. **Check** the new line with governing off: insert `echo` before CMD and run
   `NICELY=0 nicely … -- echo CMD …` (`NICELY=0`, not unset, so a `govern = true` config can't
   turn it on). Inspect the substituted arguments at the top width.
9. **Run it once governed**, through its entrypoint with `NICELY=1`, and confirm `nicely status
   --brief` lists it under its key while it runs.
10. **Report** a table of every row: what changed (before and after), and what was left alone and
    why (light, orchestrator, already wrapped, wrapped centrally, `?` and what it turned out to be).

## Choosing `--cpus`

- **The tool spreads work over a worker count it accepts** (a flag or environment variable, and
  more workers really do more at once): declare a range `--cpus 1..N` and pass `{cpus}` to that
  knob. Set `N` near the width past which it stops getting faster, or use open-ended `--cpus 1..` /
  `--cpus 1..all` when no lower knee is known so the ceiling resolves to the machine's available
  CPUs without hardcoding a core count. The bottom is the narrowest width worth starting at, usually
  1. Keep it low: a minimum above what the task can use makes it wait for CPUs it then leaves idle.
- **It doesn't**, or more workers don't help: `--cpus 1`. A range on a tool that ignores `{cpus}`
  only holds CPUs it leaves idle. Installs, code generation and migrations mostly wait on disk or
  network: `--cpus 1`.
- **A single width** (`--cpus 4`) asks for a fixed width up to what the machine can grant. Use it
  when the command has no useful range, and pass its grant to the worker knob when one exists.
- **The task also runs where nothing governs** (CI hosts without a nicely server) and its width
  there should differ from the governed ceiling: add `--off-cpus <CI value>`, for example
  `--cpus 1..all --off-cpus 2`. Ungoverned, nicely runs at that width instead of the ceiling;
  governed, it's ignored. Without it an open-ended range runs at every CPU of a shared CI host.

## Choosing memory

- `--mem SIZE` is memory for the whole task: a single-threaded tool, or the fixed part of one.
- `--mem-per-worker SIZE` is memory per worker. The grant's workers are min(CPUs, memory ÷
  per-worker), so when memory is short the task can get fewer CPUs than are free. With both flags,
  `--mem` is the fixed part.
- Scripts that run `docker run` or `docker create` pass `$NICELY_CONTAINER_ARGS` unquoted
  (`docker run $NICELY_CONTAINER_ARGS …`). It is empty when governing is off.
- `--unmeasured` tells nicely it can't measure the task's real work, so it grants exactly what was
  declared and keeps no history. Use it, with a declaration of what the daemon's work needs, for
  any task whose work runs in a Docker daemon: `docker build`, and `docker run` everywhere except
  rootless Docker on Linux. There `$NICELY_CONTAINER_ARGS` puts the container in the task's own
  systemd slice, where it is measured, so no `--unmeasured` is needed.
- `--container-mem SIZE` (fixed) and `--container-mem-per-worker SIZE` (per worker) declare the
  memory of Docker containers the task starts (testcontainers, compose stacks, integration suites)
  as `C(w) = Cfix + Cpw·w` at the granted width `w`. Either flag may be given alone; use
  `--container-mem-per-worker` when each worker spawns its own containers or browsers so narrower
  grants are not over-booked. Declare `--mem` (or `--mem-per-worker`) for the client and container
  flags for the containers, on every OS, in the same line. On Linux both client and container memory
  reserve against the host memory budget. On macOS, client memory reserves against the host budget
  and container memory reserves against the Docker VM budget (`¾·V`, where `V` is the VM's total RAM,
  discovered on the first container-memory task). The default macOS host budget stays at `¾·RAM`
  when no container task is running and switches to `⌊¾·(RAM − V)⌋` while one is running.
- Declare roughly the task's peak, a little high for a new task. The declaration is a floor: after
  a run, nicely raises memory to the task's measured peaks, never below what it declared. A task far past its
  grant is killed (`nicely: killed, exceeded memory grant …`), so an under-declared new task can
  fail its first run.

## Class and key

- `--class interactive|gate|background` (default `background`, or `NICELY_CLASS`): `interactive`
  for a check someone is waiting on, `gate` for a check that blocks a merge or push, `background`
  for the rest.
- `--key K` names the task's history. Without it, outside moon, the key is the whole command line,
  so a changed argument starts a new history. Give every one-off or non-moon task a stable key such
  as `<project>:<task>`. Inside a moon task leave it out: moon sets `MOON_TARGET`.

## Examples

A mise task (single braces pass through mise's templates unchanged), and a compound command:

```toml
[tasks.test]
run = "nicely --cpus 1..8 --mem-per-worker 300M --key web:test -- vitest run --maxWorkers={cpus}"

[tasks.build]
run = "nicely --cpus 1..8 --mem 2G --key api:build -- sh -c 'make -j{cpus} && make check'"
```

Make recipes wrap the heavy commands where they run:

```make
build:
	nicely --cpus 1.. --mem-per-worker 600M --key app:build -- ninja -C out -j {cpus}

e2e:
	nicely --cpus 1..6 --mem-per-worker 450M --key app:e2e -- playwright test --workers={cpus}
```

A package script and a moon task:

```json
"scripts": { "test": "nicely --cpus 1..8 --mem-per-worker 300M --key web:test -- jest --maxWorkers={cpus}" }
```

```yaml
tasks:
  lint:
    command: nicely --cpus 1..8 --mem 1G -- env RAYON_NUM_THREADS={cpus} my-rust-linter
  install:
    command: nicely --cpus 1 --mem 1G -- npm ci
```

A script wraps the heavy command and `exec`s it, so signals and the exit code pass through:

```sh
#!/bin/sh
exec nicely --cpus 1..8 --mem-per-worker 600M --key app:build -- cargo build --release -j {cpus} "$@"
```

## New tasks (`--provisional`)

For a new task whose CPU and memory needs are not yet measured, start with `--provisional` (with
a rough guess, or with no sizing flags at all) rather than `--unmeasured`:

```sh
nicely --provisional --key api:new-check -- pytest -n {cpus}
nicely --provisional --cpus 1..4 --mem 1G --key api:new-suite -- pytest -n {cpus}
```

- When governed with no prior measured history, `--provisional` reserves any declared flags against
  the server's pool and otherwise uses conservative defaults (`1..2` CPUs and `512M` fixed memory
  reserved in the budget without a memory kill limit, so an initial discovery run is not OOM-killed
  prematurely). Combined with `--unmeasured`, `--unmeasured` wins.
- At exit, a governed `--provisional` run — or an undeclared, history-less run with a named key
  (`--key` or `MOON_TARGET`) — prints a paste-ready suggestion to stderr
  (`nicely: provisional sizing (confidence …): --cpus 1..N --mem X`), or a single JSON line with
  `--probe-json` / `NICELY_PROBE_JSON=1`. Keyless undeclared runs stay quiet; set `NICELY_PROBE=0`
  to silence the probe completely.
- `--container-mem` is proposed only on sliced Linux (elsewhere the line notes `container-mem not
  observable here`). On sliced Linux, if a `docker`/`podman`/`nerdctl`/`compose` task is refused
  with `containers_outside_slice`, pass `$NICELY_CONTAINER_ARGS` to its container invocations (or
  use `--unmeasured` for daemon-only work like `docker build`).
- Check the confidence and any reason codes (`short_run`, `throttled`, `over_grant_peak`,
  `noisy_host`, `suspected_cache_hit`; see
  [docs/reference.md#one-run-advisory-probe](https://github.com/supertest-ai/nicely/blob/main/docs/reference.md#one-run-advisory-probe))
  before replacing `--provisional` with the suggested flags. Do not repeat value flags (`--cpus`,
  `--mem`, `--mem-per-worker`, `--container-mem`, `--container-mem-per-worker`, `--off-cpus`,
  `--key`, `--class`): duplicates exit `64`.

## Benchmarking tasks (`nicely bench`)

To measure a task's scaling knee and `fixed + per_worker` memory envelope across widths, run
`nicely bench` with `{cpus}` in the command:

```sh
nicely bench --key api:test --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
```

- Timing validity (`widths[].valid`) and memory validity (`widths[].mem_valid`) are separate.
  `outside_load` (other host CPU load exceeded the quiet threshold) and `unsampled` (no server
  sample covered the run) disqualify timings only. `failed` (non-zero exit or missing events),
  `short_grant` (server granted fewer CPUs than requested), `nested_clamp` (an inner `nicely` call
  declared a narrower CPU top than the bench width), and `mem_pressure` (host memory pressure
  during the run) disqualify both timings and memory. Runs under 400 ms give no memory evidence.
- Sweeping 2 or more widths fits `--mem` (`fixed_mb`) and `--mem-per-worker` (`per_worker_mb`) and
  verifies `fixed_mb + per_worker_mb * w >= peak_mb * 1.25` at every memory-valid width with a run
  >= 400 ms (`mem.checks`). `fixed_only` is emitted only for single-width tasks or flat memory
  peaks (noted in `notes`).
- If a ranged sweep has memory evidence at some width but fewer than 2 memory-valid widths (or
  fails a per-width check), `nicely bench` prints the JSON report with `mem.fit = "failed"`,
  writes remediation advice (`mem.advice`) to stderr (rerun widths/`--repeat` for retryable issues,
  or bench the unwrapped inner command for `nested_clamp`), and exits `1`.

## Re-declare from history

`nicely status --brief` and `nicely top` show running tasks' use against their grant. To re-declare
from history, use the queries in nicely's
[docs/analysis.md](https://github.com/supertest-ai/nicely/blob/main/docs/analysis.md): the
width-against-duration query for the knee, and the CPU query (`cpu_ms / duration_ms`, cores used
on average). Low average CPU use is a reason to try fewer workers. Compare several runs at
different widths under similar load before lowering the ceiling.
