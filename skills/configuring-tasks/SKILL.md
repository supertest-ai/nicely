---
name: configuring-tasks
description: Put nicely in front of heavy build, test, lint, type-check and install commands, with the tool's worker knob and --cpus, --mem, --mem-per-worker, --class and --key, and adopt a repository's mise, Make, moon, package or script tasks with the bundled find-tasks script. Use when about to run such a command yourself on a machine with nicely, or when writing, editing or auditing build tasks or a nicely line; not for running or configuring the nicely server.
---

# Configuring tasks for nicely

nicely governs a command through the line in front of it. For the full day-one-to-refinement sizing
workflow (history sizing, when to declare memory, when to bench, picking CPU knees, and refining
from telemetry), see
[docs/sizing.md](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md).

The task syntax is not yet frozen: until a declared stabilisation point, a release may break a line
when needed to get the API right (listed under **Breaking** in the release notes with the first
enforcing version); after stabilisation, it becomes additive-only (see
[CONTRIBUTING.md](https://github.com/supertest-ai/nicely/blob/main/CONTRIBUTING.md#the-compatibility-rule)):

```
nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class C] [--key K] [--unmeasured] [--provisional] [--probe-json] [--session-bus] -- CMD...
```

- In CMD, `{cpus}` and `{workers}` become the granted CPUs and `{mem}` the granted MB, anywhere in
  an argument (`--maxWorkers={cpus}`). nicely also sets `NICELY_CPUS`, `NICELY_WORKERS` and
  `NICELY_MEM_MB` for CMD, but only the placeholders are covered by the compatibility rule.
- CMD is run directly, not through a shell. `nicely … -- a && b` governs only `a`; to govern a
  compound command, give it one: `-- sh -c 'a -j{cpus} && b'`.
- With governing off (`NICELY` set and not `1`, or unset with no `govern = true` in
  `~/.config/nicely/config.toml`), nicely becomes CMD (same pid, signals and exit code) with `{cpus}`
  = the top of `--cpus` (or `--off-cpus`), capped at available CPUs, and `{mem}` = `--mem` + that
  width × `--mem-per-worker`. The line is safe to commit for machines that don't govern.
- Sizes: `450M`, `1.5G`, `1024K`, or plain MB. `--cpus` takes whole CPUs only (`1`, `4`, `1..8`,
  `1..`, `1..all`). Open-ended `A..` and `A..all` resolve their ceiling to available CPUs (at least
  `A`). A bad line prints nicely's usage and exits `64` without running anything.
- **Breaking changes to watch:**
  - **≥ `0.8.24`:** Repeating any value flag (`--cpus`, `--mem`, `--mem-per-worker`,
    `--container-mem`, `--container-mem-per-worker`, `--off-cpus`, `--key`, `--class`, including
    `=` forms) exits `64`. Boolean flags (`--unmeasured`, `--provisional`, `--probe-json`,
    `--session-bus`) remain idempotent.
  - **≥ `0.8.25`:** `nicely bench` exits `1` when a ranged sweep cannot verify a memory fit
    (`mem.fit: "failed"`, `mem.advice` on stderr and in JSON).

## One-off commands

The short shared-machine policy is available with `nicely agent print`. Wrap the heavy leaf once
with floor `1` and leave memory undeclared by default so history sizes it (declare memory only when
needed; see [Choosing memory](#choosing-memory)):

```sh
nicely --cpus 1..8 --key app:test -- cargo test -j {cpus} -- --test-threads={cpus}
nicely --cpus 1..8 --key api:test -- pytest -n {cpus}
nicely --cpus 1 --key web:typecheck -- tsc --noEmit
nicely --cpus 1..4 --container-mem 2G --key api:integration -- pytest -n {cpus} tests/integration
nicely --cpus 1..12 --container-mem 1G --container-mem-per-worker 750M --key web:e2e -- playwright test --workers={cpus}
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
such as `git`, `rg`, and small formatter runs stay unwrapped. Check for a compile or worker fan-out
even when running a single test. Running an unwrapped entrypoint (`mise run test`) is the same case,
but it can only use `{cpus}` if it takes a worker count you can pass; otherwise declare the width it
spawns on its own, and point out the missing wrap rather than editing the entrypoint unasked.

## Adopt a build script

To make a repository's tasks play nicely, when asked to:

1. **Find.** Run `scripts/find-tasks` from this skill's folder, at the repository root (or with
   the files and directories to read). It reads mise tasks, Makefiles, moon tasks, `package.json`
   scripts and any shell script you name, and prints one line per command:
   `path:line  task  command  STATUS  knob`. STATUS is `wrapped`, `HEAVY`, `light`,
   `orchestrator` (runs another task) or `?` (not recognised). `--json` gives the same rows with
   a `suggest` line for each HEAVY one. Read every `?` row yourself; when a task runs a script
   (`bash scripts/ci/test.sh`), run `find-tasks` on that script too.
2. **Look for central wrapping.** A repository may govern its tasks through a shared wrapper script
   or inherited task config (`.moon/tasks`, a shared mise include). Search
   (`rg -n --hidden 'nicely' -g '!target' -g '!node_modules'`) and leave commands already governed
   that way alone.
3. **Wrap leaves only.** Wrap each HEAVY command once, in the leaf that does the work, so every
   caller (people, agents, CI, hooks) gets the same declaration. Never wrap an `orchestrator` row
   (`mise run`, `moon run`, `npm run` of another script, a Make target that only calls make): wrap
   the leaf it runs.
4. **Choose `--cpus`** from the knob: a knob takes `--cpus 1..N` (floor `1`, or the lowest width
   that passes reliably) with `{cpus}` passed to it (`1..` or `1..all` when no lower ceiling is
   known); `none` takes `--cpus 1`.
5. **Leave memory undeclared by default.** Let history size most tasks (add `--provisional` for a
   first-run sizing line if you want to inspect peaks right away). Declare memory only when first
   runs must not overshoot, a hard cap is required, containers need `--container-mem*`, or a ranged
   task needs width-proportional bookings from run one (see [Choosing memory](#choosing-memory) and
   [docs/sizing.md](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md)).
6. **Class and key.** Pick the class (below). Give every non-moon task a stable `--key
   <project>:<task>`, unique per command; inside a moon task leave it out.
7. **Edit** the file at the row's line, starting from `suggest`. Keep the file's own form: quotes
   escaped inside a TOML or JSON string, a Make recipe's `@`, `exec` on a script's last command.
8. **Check** the new line with governing off: insert `echo` before CMD and run
   `NICELY=0 nicely … -- echo CMD …` (`NICELY=0`, not unset, so a `govern = true` config can't
   turn it on). Inspect the substituted arguments at the top width.
9. **Run it once governed**, through its entrypoint with `NICELY=1`, and confirm
   `nicely status --brief` lists it under its key while it runs.
10. **Report** a table of every row: what changed (before and after), and what was left alone and
    why (light, orchestrator, already wrapped, wrapped centrally, `?` and what it turned out to be).

## Choosing `--cpus`

- **The tool accepts a worker count:** declare a range `--cpus 1..N` and pass `{cpus}` to that
  knob. Keep the floor at `1` (or the lowest width that passes reliably) so tasks can narrow under
  load or tight memory. Use `--cpus 1..` / `--cpus 1..all` when no lower ceiling is known.
- **No worker knob** (or more workers don't help, e.g. installs, codegen, migrations): `--cpus 1`.
- **Fixed width** (`--cpus 4`): only when the command has no useful range; pass `{cpus}` if a knob
  exists.
- **Different ungoverned CI width:** add `--off-cpus <CI value>`, e.g.
  `--cpus 1..all --off-cpus 2`. Ignored when governed; prevents an open-ended range from grabbing
  every core on an ungoverned CI host.

## Choosing memory

- **Default: declare no memory.** Without `--mem` or `--mem-per-worker`, history sizes bookings from
  the last 10 runs without turning on a hard OOM kill cap: ranged tasks automatically fit base +
  per-worker once clean runs span `≥ 2×` in width (`≥ 0.9.2`, capped at `2·W` when `p > 0` and
  `2·W < hi`), falling back to flat `max × 1.25` otherwise; fixed-width tasks stay flat. For a
  first-run sizing reading on a new task, add `--provisional`:

  ```sh
  nicely --provisional --cpus 1..8 --key api:new-check -- pytest -n {cpus}
  ```

  Once the first run looks reasonable, remove `--provisional` and let history handle sizing. **Do
  not paste the probe's fixed `--mem` onto a ranged task** — it disables undeclared ranged auto-fit,
  locks in a floor, and turns on `MemoryMax` / watchdog from a single run (copy `--mem` only when
  you intentionally want a fixed run-one floor and kill cap). See
  [docs/sizing.md](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md#using---provisional-and-reading-the-probe).
- **When to declare memory:** declare `--mem` and/or `--mem-per-worker` only when first runs must
  not overshoot, the lane needs a hard OOM cap (`max(⌊1.5·grant⌋, grant + 256)` MB), `{mem}`
  is read ungoverned, or a ranged task needs width-proportional bookings from run one (or over a
  `< 2×` width span).
- **Ranged declarations use base + per-worker:** when declaring memory on a ranged task, declare
  `--mem <base>` + `--mem-per-worker <slope>` so the server picks the widest width that fits free
  memory from run one and history activates multi-width upper-envelope fitting at any two widths.
  Check `mem + mem_per_worker × w ≥ ceil(peak × 1.25)` at every measured width. Remember
  declarations are floors: history raises bookings above them and never lowers them.
- **Containers and image builds:** pass `$NICELY_CONTAINER_ARGS` unquoted on `docker run` /
  `docker create` (or `NICELY_CGROUP_PARENT` for API callers) and declare `--container-mem` and/or
  `--container-mem-per-worker` (client `--mem` is optional unless you need a run-one floor under
  Linux slice `MemoryMax`). Use `--unmeasured` with stand-in `--cpus` / `--mem` **only** for
  daemon-only work like `docker build` / BuildKit (or containers without `--container-mem*` whose
  work cannot be measured); never add `--unmeasured` to ranged `--container-mem*` tasks. Hard caps
  still apply to `CMD` when memory is declared with `--unmeasured` (see
  [docs/sizing.md](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md#floors-hard-caps-and---unmeasured)).
  See [docs/containers.md](https://github.com/supertest-ai/nicely/blob/main/docs/containers.md).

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
run = "nicely --cpus 1..8 --key web:test -- vitest run --maxWorkers={cpus}"

[tasks.build]
run = "nicely --cpus 1..8 --key api:build -- sh -c 'make -j{cpus} && make check'"
```

Make recipes wrap the heavy commands where they run (declaring memory only on the opt-in `e2e` task
that wants a run-one floor and hard cap):

```make
build:
	nicely --cpus 1.. --key app:build -- ninja -C out -j {cpus}

# Opt-in declared memory (run-one budget + hard cap):
e2e:
	nicely --cpus 1..6 --mem 500M --mem-per-worker 450M --key app:e2e -- playwright test --workers={cpus}
```

A package script and a moon task:

```json
"scripts": { "test": "nicely --cpus 1..8 --key web:test -- jest --maxWorkers={cpus}" }
```

```yaml
tasks:
  lint:
    command: nicely --cpus 1..8 -- env RAYON_NUM_THREADS={cpus} my-rust-linter
  install:
    command: nicely --cpus 1 -- npm ci
```

A script wraps the heavy command and `exec`s it, so signals and the exit code pass through:

```sh
#!/bin/sh
exec nicely --cpus 1..8 --key app:build -- cargo build --release -j {cpus} "$@"
```

## Benchmarking tasks (`nicely bench`) — the exception

Use `nicely bench` when you need a verified declared `--mem` + `--mem-per-worker` split, a measured
CPU knee, or widths history has never seen:

```sh
nicely bench --key api:test --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
```

Outside CPU load and missing samples disqualify timings only, not memory; `nicely bench` exits `1`
with `mem.fit: "failed"` and `mem.advice` only when memory-invalid widths leave fewer than 2 usable
`≥ 400 ms` widths or a per-width check fails (all-valid short sweeps yield `"unmeasured"`, exit `0`).
`nicely bench` does not accept `--container-mem*`; see
[docs/sizing.md](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md#container-caveat)
and [When to run `nicely bench`](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md#4-when-to-run-nicely-bench-and-picking-cpu-knees).

## Refining over time

Watch `events-YYYY-MM.jsonl`, `nicely status --brief`, and `nicely top` (or `nicely top --once` in
scripts and agent shells, `≥ 0.9.3`) for `mem` waits, `oom: true` / `killed` history entries,
bookings far above `peak_mb`, `mem_cap_bound`, `container_left_running`, and (on Linux)
`throttled_usec` — see
[docs/sizing.md](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md#5-checking-and-refining-sizing-from-events-and-live-views)
and [docs/analysis.md](https://github.com/supertest-ai/nicely/blob/main/docs/analysis.md).
