---
name: configuring-tasks
description: Wrap a heavy build, test or check command in nicely and choose its --cpus, --mem, --mem-per-worker, --class and --key, for a one-off agent command or a maintained mise, Make, moon, package or script entrypoint. Use when adding or re-declaring a nicely line or deciding where a command should be wrapped; not for running or configuring the nicely server.
---

# Configuring tasks for nicely

nicely governs a command through the line in front of it. The task syntax is public and
additive-only, so a line written for nicely 0.5.0 keeps working with later versions:

```
nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] [--key K] -- CMD...
```

- In CMD, `{cpus}` and `{workers}` become the granted CPUs and `{mem}` the granted MB, anywhere in
  an argument (`--maxWorkers={cpus}`). nicely also sets `NICELY_CPUS`, `NICELY_WORKERS` and
  `NICELY_MEM_MB` for CMD, but only the placeholders are covered by the compatibility rule.
- CMD is run directly, not through a shell. `nicely … -- a && b` governs only `a`; to govern a
  compound command, give it one: `-- sh -c 'a -j{cpus} && b'`.
- With `NICELY` unset or not `1`, nicely becomes CMD (same pid, signals and exit code) with `{cpus}`
  = the top of `--cpus`, capped at the CPUs available, and `{mem}` = `--mem` + that width ×
  `--mem-per-worker`. The line is safe to commit for machines that don't govern, and its top is the
  task's width there.
- Sizes: `450M`, `1.5G`, `1024K`, or plain MB. `--cpus` takes whole CPUs only (`1`, `4`, `2..8`).
  A bad line prints nicely's usage and exits 64 without running anything.

## Wrap each heavy command once

Decide who owns the wrapping before writing a line. Search the repository first, for example
`rg -n --hidden 'nicely --' -g '!target' -g '!node_modules'`.

- **The entrypoint already wraps it** (a mise task, Make target, moon task, package script or
  script whose command line starts with `nicely --`): run the entrypoint as it is. Don't put
  another `nicely` in front of it.
- **A maintained entrypoint runs it unwrapped**, and the task is to configure it: wrap the heavy
  command inside the entrypoint, the leaf that does the work, so every caller (people, agents, CI,
  hooks) gets the same declaration. Don't wrap the orchestrator above it (`moon run`, `mise run`,
  a Make target that only calls others, `npm run` of another script) as well.
- **You're running it once** (an agent's ad hoc `cargo test`, `pytest`, `go test ./...`), and no
  entrypoint wraps it: put nicely in front of that command yourself, with a `--key`. Running an
  unwrapped entrypoint once is the same case, but it can only use `{cpus}` if it takes a worker
  count you can pass; otherwise declare the width it spawns on its own. Point out the missing
  wrap rather than editing the entrypoint unasked.
- **Light commands aren't tasks.** `git`, `rg`, formatters on a few files or one test by name finish
  before a grant would matter; leave them unwrapped.

One wrap per command keeps one declaration and one history for it. A wrapper inside another
wrapper's command asks the outer wrapper rather than the machine: its work subdivides the outer
grant, so a doubled wrap makes the outer declaration decide the inner task's resources.

## Choosing `--cpus`

- **The tool spreads work over a worker count it accepts** (a flag or environment variable, and
  more workers really do more at once): declare a range `--cpus 1..N` and pass `{cpus}` to that
  knob. The top is the width past which it stops getting faster (the machine's cores when unknown);
  the bottom is the narrowest width worth starting at, usually 1.
- **It doesn't**, or more workers don't help: `--cpus 1`. A range on a tool that ignores `{cpus}`
  only holds CPUs it leaves idle. Installs, code generation and migrations mostly wait on disk or
  network: `--cpus 1`.
- **A single width** (`--cpus 4`) asks for a fixed width up to what the machine can grant. Use it
  when the command has no useful range, and pass its grant to the worker knob when one exists.

Keep the bottom low: a minimum above what the task can use makes it wait for CPUs it then leaves
idle.

## Choosing memory

- `--mem SIZE` is memory for the whole task: a single-threaded tool, or the fixed part of one.
- `--mem-per-worker SIZE` is memory per worker. The grant's workers are min(CPUs, memory ÷
  per-worker), so when memory is short the task can get fewer CPUs than are free. With both flags,
  `--mem` is the fixed part.
- Declare roughly the task's peak, a little high for a new task. The declaration is the cold-start
  default: after a run, nicely sizes memory from the task's measured peaks. A task far past its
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

A one-off agent command, and one with a compound command:

```sh
nicely --cpus 1..8 --mem-per-worker 500M --key nicely:test -- cargo test -j {cpus} -- --test-threads={cpus}
nicely --cpus 1..8 --mem 2G --key api:build -- sh -c 'make -j{cpus} && make check'
nicely --cpus 1..8 --mem-per-worker 250M --key api:test -- pytest -n {cpus}
nicely --cpus 1..8 --mem-per-worker 400M --key api:go-test -- go test -p {cpus} ./...
```

A mise task (single braces pass through mise's templates unchanged):

```toml
[tasks.test]
run = "nicely --cpus 1..8 --mem-per-worker 300M --key web:test -- vitest run --maxWorkers={cpus}"

[tasks.typecheck]
run = "nicely --cpus 1 --mem 800M --key web:typecheck -- tsc --noEmit"
```

Make recipes wrap the heavy commands where they run:

```make
build:
	nicely --cpus 1..16 --mem-per-worker 600M --key app:build -- ninja -C out -j {cpus}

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

## Check and re-declare

- Check a new line with governing off: insert `echo` before CMD and run
  `env -u NICELY nicely … -- echo CMD …`. Inspect the substituted arguments at the top width.
- `nicely status --brief` and `nicely top` show running tasks' use against their grant.
- To re-declare from history, use the queries in nicely's
  [docs/analysis.md](https://github.com/supertest-ai/nicely/blob/main/docs/analysis.md): the
  width-against-duration query for the knee, and the CPU query (`cpu_ms / duration_ms`, cores used
  on average). Low average CPU use is a reason to try fewer workers. Compare several runs at
  different widths under similar load before lowering the ceiling.
