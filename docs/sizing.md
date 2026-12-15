# Sizing Tasks

The workflow for choosing `nicely` flags in a client repository and refining them from real runs.

- Need exact flag syntax, defaults, or JSON schemas? See [CLI, Config & Environment Reference](reference.md).
- Want scheduler, hull-fit, and backstop internals? See [How nicely Works](how-it-works.md).
- Wrapping Docker or testcontainers workloads? See [Governing Containers](containers.md).
- Querying `events-YYYY-MM.jsonl` with DuckDB? See [Telemetry, Replay & OpenTelemetry](analysis.md).
- Running against an older server binary? See [Versions, Handoff & Troubleshooting](troubleshooting.md#how-a-wrapper-handles-version-differences) for flag minimum versions (exit `76`).

## Quick decision guide

Before choosing `--cpus`, inspect the command and expose any missing worker knob
([§ 1](#understand-the-command-and-expose-its-knob-first)); declare only intrinsic absolute cores
and MB ([Intrinsic declarations only](#intrinsic-declarations-only)).

| Task shape | Starting line | Notes |
|---|---|---|
| Parallel task with a worker knob | `nicely --cpus 1..N --key <project>:<task> -- CMD {cpus}` | Leave memory undeclared; history and [undeclared ranged auto-fit](#undeclared-ranged-auto-fit) learn without a hard kill cap. |
| Parallel task missing a wired knob | Wire its worker flag or read `NICELY_CPUS`, then wrap with `--cpus 1..N` | Inspect the command first; do not settle for `--cpus 1` on parallel work or grant wide `--cpus` the command ignores. See [§ 1](#understand-the-command-and-expose-its-knob-first). |
| Genuinely serial task | `nicely --cpus 1 --key <project>:<task> -- CMD` | Only after confirming no inner parallelism or missing knob; leave memory undeclared so flat history learns with `1.25×` headroom. |
| Task starting containers | `nicely --cpus 1..N --container-mem … --key <project>:<task> -- CMD {cpus}` | Pass `$NICELY_CONTAINER_ARGS` (or `NICELY_CGROUP_PARENT`) and `{cpus}`; client `--mem` is optional. See [§ 6](#6-containers-and-image-builds). |
| Daemon-only work (`docker build` / BuildKit) | `nicely --cpus N --mem M --unmeasured --key <project>:<task> -- CMD` | Stand-in booking only; see [§ 3](#floors-hard-caps-and---unmeasured) for hard-cap rules. |

## 1. Day one: wrap the leaf and leave memory undeclared

Wrap the **leaf** command that does the real work, never an orchestrator (`mise run`, `moon run`,
`npm run`) that calls other tasks. Give every non-moon task a stable `--key <project>:<task>`
(inside a moon task, omit `--key` so `MOON_TARGET` names it).

### Understand the command and expose its knob first

Before choosing any `--cpus` flag, work through these steps in order:

1. **Understand the system under test first.** Inspect what the command actually runs, where its
   parallelism and memory come from, and which concurrency knobs it already has or could be given —
   worker/job flags (`-j`, `-n`, `--workers`), runtime thread pools (`RAYON_NUM_THREADS`,
   `GOMAXPROCS`, `OMP_NUM_THREADS`, `UV_THREADPOOL_SIZE`), nested tools or subprocesses that each
   spawn their own workers, and environment variables such as `NICELY_CPUS`.
2. **Expose any missing knob.** Wire the tool's worker flag to `{cpus}` or have the script read
   `NICELY_CPUS` so the width `nicely` grants actually reaches the work. Do not settle for
   `--cpus 1` on something that is parallel inside, and do not hand out a wide `--cpus` grant that
   the tool ignores.
3. **Only then size with `--cpus`.**
   - Declare a range `--cpus 1..N` and pass `{cpus}` (or read `NICELY_CPUS`) for any task with a
     wired worker knob. Keep the floor at `1` (or the lowest width that passes reliably) so tasks
     can narrow under load or tight memory. Use open-ended `--cpus 1..all` (or `--cpus 1..`) when no
     lower ceiling is known.
   - Keep `--cpus 1` only for work that is genuinely serial after inspecting it (no hidden thread
     pools, no unexposed worker knob).
   - If the task also runs on ungoverned CI hosts that need a different width than the ceiling, add
     `--off-cpus M`.
4. **Leave memory undeclared.** Omit `--mem` and `--mem-per-worker` by default. Without declared
   memory, `nicely` learns bookings from history with `1.25×` headroom and **no hard OOM kill cap**,
   so a new task will not die on run one from a bad guess. For ranged tasks (`lo < hi`), once clean
   runs span at least `2×` in width, `nicely` automatically fits a base + per-worker line without
   turning on a hard cap (see [Undeclared ranged auto-fit](#undeclared-ranged-auto-fit)).

Passing any value flag (`--cpus`, `--mem`, `--mem-per-worker`, `--container-mem`,
`--container-mem-per-worker`, `--off-cpus`, `--key`, `--class`) more than once exits `64` without
running `CMD` (`≥ 0.8.24`; boolean flags `--unmeasured`, `--provisional`, `--probe-json` are
idempotent).

### Intrinsic declarations only

Task declarations state only the workload's **intrinsic** requirements in absolute cores and MB —
never host core counts and never fixed worker counts baked into tool config, scripts, or
environment variables:

- **Never encode host capacity.** Do not put `$(nproc)`, `sysctl -n hw.ncpu`, or a specific laptop
  or CI host's core count into `--cpus` or the wrapped command. Declare the workload's intrinsic
  range (or open-ended `--cpus 1..all`) and let the server clamp grants to whichever host runs the
  task.
- **Never bake fixed worker counts into tool config, scripts, or env.** Remove or override hardcoded
  worker/thread settings (such as `workers = 4` in a config file, `pytest -n 4`, or
  `RAYON_NUM_THREADS=8` in a script or `.env`) so `{cpus}` / `NICELY_CPUS` controls concurrency
  end-to-end. Hardcoded worker counts defeat elastic narrowing, skew multi-width memory fitting and
  `nicely bench` sweeps, and trigger cgroup throttling when `nicely` grants a narrower width.

### Using `--provisional` and reading the probe

To inspect observed CPU and memory peaks on a new task's first run, add `--provisional`:

```sh
nicely --provisional --cpus 1..8 --key api:test -- pytest -n {cpus}
```

On a governed host (unless `--unmeasured` is also set), the wrapper keeps any flags you declared
and applies conservative defaults for omitted ones:

- `--cpus 1..2` whenever `--cpus` is omitted (regardless of whether measured history exists);
- `512M` fixed memory (with **no** hard kill cap) when neither `--mem` nor `--mem-per-worker` is
  declared and no history estimate applies.

At exit, `nicely` prints a one-run advisory line to stderr (or compact JSON with `--probe-json` /
`NICELY_PROBE_JSON=1`; silence with `NICELY_PROBE=0`):

```text
nicely: provisional sizing (confidence medium): --cpus 1..4 --mem 500M
```

> [!WARNING]
> **Do not blindly paste `--mem` from the probe onto a ranged task.** The one-run probe always
> emits fixed `--mem` (for runs `≥ 400 ms`) and never emits `--mem-per-worker`. Pasting `--mem`
> onto a ranged task disables undeclared ranged auto-fit (forcing flat bookings across all widths),
> locks in an irrevocable floor, and turns on `MemoryMax` / watchdog from a single run. Treat the
> probe's `--mem` as a diagnostic reading on ranged tasks: keep only `--cpus 1..N` with memory
> undeclared, and copy `--mem` only when you intentionally want a fixed run-one floor and kill cap.

How to interpret the probe output:

- **Confidence:** `medium` (no caveats) or `low` with reason codes (`short_run` `< 400 ms` omits
  memory; `throttled` / `over_grant_peak` means the command spawned more threads than `{cpus}`;
  `noisy_host` means a short grant, outside load, or memory pressure; `suspected_cache_hit` means
  `< 2000 ms`). One run never produces `high`.
- **Container refusal (`containers_outside_slice`, sliced Linux only):** If a container CLI ran
  outside the task slice, the probe refuses to guess and tells you to pass `$NICELY_CONTAINER_ARGS`.
- **Auto-probe without `--provisional`:** Also fires when **no** sizing flag is passed on a
  history-less named key (`--key` or `MOON_TARGET`). Because declaring `--cpus 1..N` counts as a
  sizing flag, include `--provisional` when you declare `--cpus` and want the probe line.

Once the first run looks sane, remove `--provisional`. For exact trigger rules, thresholds, and the
JSON schema, see [One-run advisory probe](reference.md#one-run-advisory-probe).

## 2. How history and auto-fit learn

For most tasks, leaving memory undeclared with `--cpus 1..N` (or `--cpus 1`) is the right steady
state. After each run, `nicely` appends one entry to `$XDG_STATE_HOME/nicely/mem/<key>-<hash>`:

- **Window and headroom:** Rolling window of the last **10** runs (`KEEP = 10`), sized at
  **`1.25×`** (rounded up) above the **maximum** observed peak in the window (not a percentile, so a
  1-in-10 spike still fits). Runs shorter than **`400 ms`** are excluded from multi-width fit points
  because the 200 ms sampler may miss their peak, though a high short-run peak still enforces the
  `1.25×` floor.
- **CPU learning:** If runs with extra workers stay below their granted width over 1-second windows,
  history caps future widths at `peak + 25%` (never below the `--cpus` floor; applied under
  `--sched group` and `easy`, ignored under `--sched fifo`), and default `v1_peak` charging books
  the CPU pool by learned 1-second peak millicores rather than full width.
- **`client_only` isolation:** Runs declaring `--container-mem` or `--container-mem-per-worker`
  record client-only peaks tagged `client_only`. Memory fitting, floors, and kill settlement match
  only entries with the same `client_only` tag, so container memory is neither double-counted nor
  dropped. Duration and CPU-peak learning use all measured runs regardless of `client_only`.
- **Rootful Docker upgrade cutover (`≥ 0.9.3`):** On Linux hosts running rootful Docker with the
  systemd driver, once a key records a `cg=rootful-twin` run (measuring containers alongside `CMD`),
  memory sizing drops older wrapper-only entries preceding that first twin run without modifying
  files on disk.

### Undeclared ranged auto-fit

Since **`0.9.2`**, undeclared ranged tasks (`hi > lo`, with neither `--mem` nor `--mem-per-worker`
declared) automatically fit a base + per-worker line once clean runs span at least **`2×` in
width**:

- **Activation threshold:** Activates once clean `≥ 400 ms` runs in the 10-run window span at least
  `2×` in width (`widest ≥ 2 × narrowest`, even two runs such as widths `2` and `4`). Fixed-width
  undeclared tasks (`--cpus N`) and ranged tasks whose clean history has never spanned `2×` stay at
  flat `ceil(max(peak_mb) × 1.25)`.
- **Kept fit:** The history file keeps the last `2×`-span fit, so the slope survives the narrow run
  ageing out of the window. It is dropped once a run in the window peaks above it at its own width.
  While it holds, a kept fit built from wider runs beats the window's own `2×` fit from narrower
  runs (a w29 fit outlasts a window of w1 and w3 runs).
- **Upper-envelope fit:** Fits `F + p·w` (`F ≥ 0`, `p ≥ 0`) with `1.25×` headroom, anchored at
  `(W, max(flat, ceil(fit(W))))` where `W` is the wider of the kept fit's widest width and the window's widest clean width, using the steepest
  integer slope `p ≤ floor(p_fit)` that still clears every active floor run at `w_r < W`
  (`w_r ≤ hi`).
- **Extrapolation cap (`2·W`):** When `p > 0` and `2·W < hi`, the wrapper sends
  `mem_cap_mb = F + p·(2·W)` so the server books:

  ```text
  mem_mb(w) = min(F + p·w, mem_cap_mb)
  ```

  Bookings grow along the slope up to `2·W` and hold flat beyond `2·W` until a wider run updates
  `W`. Neither auto-fitting nor `mem_cap_mb` ever enables a hard kill limit.

See [Memory learning](how-it-works.md#memory-learning) for the upper-convex-hull and pivot details.

### What each run outcome contributes

| Run outcome | Memory booking & fit | Duration (`est_ms`) & CPU (`peak_mc`, `cap`) |
|---|---|---|
| **Clean run** (exit `0`, `≥ 400 ms`) | Feeds memory estimate and multi-width fit; settles older `killed` runs (at `≤ workers` for declared per-worker and auto-fitted undeclared ranged tasks; any width for flat estimates). | Feeds duration, Amdahl model, `cores`, `peak_mc`, and width `cap`. |
| **Clean short run** (`< 400 ms`) | Excluded from multi-width fit points, but still enforces the `1.25 × peak` floor if its peak is high and settles older `killed` runs under the same width rule. | Same as clean run. |
| **OOM-killed run** (`killed`) | Excluded from fit points. Records `2 × max(peak, cap)` — or `2 × max(scope_peak, cap_mb(client_mem))` on sliced Linux with container memory — as a floor until a later clean run (with the same `client_only` tag) settles it. | Excluded from duration. Feeds `cores`, `peak_mc`, and `cap` only if no clean run is in the ring. |
| **Failed run** (`failed`, nonzero exit without OOM) | Excluded from fit points. Acts as a memory floor only (never lowers a declaration; when every run in the ring is `failed`, only raises above declared memory). | Excluded from duration and CPU metrics. |
| **Cancelled run** | Signal cancellation (`SIGINT`, `SIGTERM`, `SIGHUP`, `SIGQUIT`, or leader `SIGKILL`) records as `failed` (memory floor only). Unclean wrapper `SIGKILL` or cancellation while queued writes no history entry (`reclaimed: true` or `ran: false`). | Excluded. |
| **Unmeasured run** (`--unmeasured`) | Ignored by all measured memory sizing and floors; an `--unmeasured` task ignores all measured memory history. | Ignored by CPU metrics; finished runs still inform wall duration (`est_ms`). |

## 3. When to declare memory

Declare `--mem` and/or `--mem-per-worker` only when one of these four cases applies:

1. **First runs must not overshoot.** On a fresh host or new key with no history, an undeclared task
   books `0 MB` (`512M` with `--provisional`). Declaring memory reserves its budget from run one.
2. **The lane needs a hard memory limit.** Undeclared tasks have no `MemoryMax` (Linux) and no
   watchdog kill limit (macOS). Only declaring memory enables the hard cap.
3. **A ranged task needs width-proportional bookings from run one (or over a `< 2×` width span).**
   Declaring base `--mem` + `--mem-per-worker` gives width-proportional bookings immediately and
   activates multi-width upper-envelope fitting at **any two** distinct clean `≥ 400 ms` widths
   (instead of waiting for a `≥ 2×` span). Note that fixed-only `--mem` without `--mem-per-worker`
   always stays flat.
4. **The command reads `{mem}` / `NICELY_MEM_MB` when governing is off** (ungoverned `{mem}` is
   `mem_fixed + width × mem_per_worker`, which is `0` unless declared), or **starts containers**
   requiring `--container-mem` / `--container-mem-per-worker` (see [§ 6](#6-containers-and-image-builds)).

### Floors, hard caps, and `--unmeasured`

- **Declarations are floors:** History raises bookings above declared `--mem` / `--mem-per-worker`
  and never drops below them. At every width `w` in `1..=hi` (including clamped grants below `lo`
  and `--off-cpus` fallbacks), a declared per-worker task satisfies both:

  ```text
  F + p·w >= ceil(peak_mb(r) × 1.25)        for every active run r with workers <= w
  F + p·w >= declared_fixed + declared_pw·w
  ```

  Apply the same check when writing a ranged declaration by hand (for example, when splitting client
  and container memory — never to hand-fit around a failed `nicely bench` memory fit; see
  [No hand-fit fallbacks around a failed memory fit](#no-hand-fit-fallbacks-around-a-failed-memory-fit)):
  verify `mem + mem_per_worker × w ≥ ceil(peak_mb × 1.25)` at every measured width `w`, not just at
  the top width. (By contrast, an undeclared ranged auto-fit has no declared floor and books
  `min(F + p·w, mem_cap_mb)` past `2·W`.)
- **One measured width books for the worst case:** while a declared per-worker task's history
  holds runs at only one width `w`, each worker's share is `(peak/w − F/max(hi, w)) × 1.25`, where
  `F` is the declared `--mem`. One width can't tell fixed memory from per-worker memory. This share
  is the lowest that stays at or above the measured peak scaled to every width up to `hi`,
  whatever the real fixed part between `0` and `F`. So a task whose real fixed part is close to
  `F` books well above its peak at wide grants (#168) until it runs at a second width and the
  two-width fit takes over.
- **Hard kill cap:** Declaring `--mem` or `--mem-per-worker` (or `--container-mem*` on a Linux task
  slice) turns on the hard limit:

  ```text
  cap_mb(m) = max(⌊1.5·m⌋, m + 256)   # in MB
  ```

  On Linux, this sets `MemoryMax` with `MemorySwapMax = 0` (bounded by any ancestor cgroup v2
  `memory.max` ceiling); on macOS, the 200 ms `phys_footprint` watchdog enforces it on `CMD`'s
  process tree.
- **`--unmeasured` is not exempt:** Declaring `--mem` / `--mem-per-worker` (or `--container-mem*` on
  a Linux task slice) alongside `--unmeasured` **still enforces** `MemoryMax` / watchdog
  (`cap_mb(m)`) and `CPUQuota` against `CMD`'s own process tree or slice. Furthermore, because
  `--unmeasured` ignores history, an OOM kill on an `--unmeasured` task is **never doubled** on the
  next run and will repeat until you raise the declaration.

## 4. When to run `nicely bench` (and picking CPU knees)

`nicely bench` is an opt-in tool, not step one. Run it when:

1. you need a verified declared `--mem` + `--mem-per-worker` split from run one (or when natural
   widths stay `< 2×` so undeclared auto-fit cannot activate);
2. a core-hour-heavy or fixed-width (`--cpus N`) task needs a measured CPU scaling knee; or
3. normal runs have clustered at one width and you want to sweep widths history has never seen.

```sh
nicely bench --key api:test --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
```

- Pass `{cpus}` (or read `NICELY_CPUS`) in `CMD` so each width changes worker count; otherwise
  `nicely bench` warns on stderr, and on macOS there is no OS CPU cap to force narrower runs.
- Pass `--class gate` so bench runs queue ahead of background CI.
- By default, `--widths auto` sweeps `1, 2, 4, …` up to host cores (plus host cores) with
  `--repeat 3`, then bisects one midpoint across the knee. `runs[].duration_ms` and
  `widths[].median_ms` exclude queue wait (`runs[].wait_ms` is reported separately).
- Output is one JSON object (`schema: 1`) on stdout (`widths`, `knee`, `mem`, `proposed`, `notes`).
  See [`nicely bench`](reference.md#sizing-tasks-nicely-bench) for all flags and the full schema.

### Timing vs. memory validity and exit `1`

Timing validity (`widths[].valid`) and memory validity (`widths[].mem_valid`) are evaluated
separately:

- **Disqualifies timing only:** `outside_load` (`cpus_outside_max > max(1, machine_cpus / 8)`) and
  `unsampled` (no covering server sample). Memory peaks barely move under outside CPU load, so
  `mem.fit` and `proposed.mem` / `proposed.mem_per_worker` can still succeed even if a busy host
  yields `knee.verdict: "INSUFFICIENT"`.
- **Disqualifies both timing and memory:** `failed`, `short_grant`, `nested_clamp` (an inner
  `nicely` declared a narrower CPU top than the bench width), and `mem_pressure`.
- Runs shorter than `400 ms` contribute no memory evidence.

Possible `mem.fit` outcomes:

- `"per_worker"` / `"fixed_only"` (exit `0`): verified `fixed_mb + per_worker_mb × w ≥ peak_mb × 1.25`
  at every memory-valid width with a run `≥ 400 ms` (`mem.checks`).
- `"unmeasured"` (exit `0`, no memory proposal): no run reached `400 ms`, **or** all widths were
  memory-valid (`mem_valid: true`) and fewer than 2 widths had a run `≥ 400 ms`.
- `"failed"` (exit `1`, `proposed.mem` and `proposed.mem_per_worker` are `null`): memory-invalid
  widths left fewer than 2 usable widths with `≥ 400 ms` evidence, or a per-width check in
  `mem.checks` failed. `nicely bench` still prints the full JSON on stdout and writes `mem.advice`
  to stderr:
  - For non-zero command exits (`failed`), fix the failing command before sizing (see
    [Fix non-zero failures before sizing](#fix-non-zero-failures-before-sizing)).
  - For transient environmental failures (`short_grant`, `mem_pressure`, failed check), rerun the
    widths named in `mem.advice` with `--widths … --repeat N` (increase `--repeat` if timing steps
    are marked `"noisy": true`).
  - For `nested_clamp`, bench the **unwrapped inner leaf command** instead of the outer wrapper.
  - Never hand-fit a partial declaration or invent a fixed-only fallback around `mem.fit == "failed"`
    (see [No hand-fit fallbacks around a failed memory fit](#no-hand-fit-fallbacks-around-a-failed-memory-fit)).

`nicely bench` also exits `1` whenever any swept command invocation exits non-zero (even if other
widths still produced a fit) or when event collection times out.

### Fix non-zero failures before sizing

If `nicely bench` exits non-zero because a command run failed (`runs[].exit != 0`, marking the width
`invalid_reason: "failed"` and `mem_invalid_reason: "failed"`), **fix the failure before sizing the
task**. Do not size from the remaining passing widths or from a failed run's observed peak:

- A failing command can exit early (under-reporting memory and duration), skip whole test or build
  phases, or fail specifically at wider concurrency (shared ports/files, races, or resource limits).
- Diagnose and fix the underlying bug or harness issue until the command exits `0` cleanly across
  the swept widths, then rerun `nicely bench`.

### No hand-fit fallbacks around a failed memory fit

When `nicely bench` exits `1` with `mem.fit == "failed"` (`proposed.mem` and
`proposed.mem_per_worker` are `null`), **never hand-fit a partial declaration or invent a fixed-only
`--mem` fallback** from the surviving widths:

- A guessed or fixed-only `--mem` on a ranged task disables
  [undeclared ranged auto-fit](#undeclared-ranged-auto-fit), locks in an irrevocable floor across
  all widths, and turns on `MemoryMax` / watchdog hard kills from unverified numbers.
- Resolve the cause reported in `mem.advice` — fix any non-zero command failures, rerun the
  affected widths after transient `short_grant` or `mem_pressure`, or bench the unwrapped inner leaf
  for `nested_clamp` — until `nicely bench` exits `0`, or leave memory undeclared so history learns
  without a hard kill cap.

### Reading CPU knees (`marginal_eff` vs. `util`)

Most ranged tasks do not need a tight manual CPU ceiling: history's learned width cap (`peak + 25%`,
under `--sched group` or `easy`) and `v1_peak` peak charging already prevent idle-core waste. Invest
in a tight knee mainly for core-hour-heavy (especially contention-bound) or fixed-width tasks.

In `nicely bench` JSON, read two distinct metrics per width:

- **`widths[].marginal_eff`:** marginal speedup per added core,
  `(speedup(w) - speedup(prev)) / (w - prev)`. `--knee-eff` (default **`0.5`**) governs `knee.width`
  and `proposed.cpus` based on marginal speedup, not core utilisation.
- **`widths[].util`:** mean core utilisation, `cpu_ms / (width × duration_ms)`. `nicely bench`
  compares `util` against `0.6` only to label `knee.reason` at the first width past the knee
  (`PARALLELISM` if `< 0.6`, `CONTENTION` if `≥ 0.6`); it does not cut off `proposed.cpus` on
  `util`.

If your repository enforces a core-hour efficiency policy on heavy tasks, read `widths[].util`
directly (or `cpu_ms / duration_ms / width` from production logs via
[Query 3 in docs/analysis.md](analysis.md#3-cpu-cores-used-against-cores-granted))—for example,
capping `--cpus 1..N` at the widest width where `util >= 0.5` is a client policy choice, not a
`nicely` constant.

### Container caveat

`nicely bench` accepts `--mem` and `--mem-per-worker`, not `--container-mem` or
`--container-mem-per-worker`.

#### Container memory in bench

Container memory visibility during `nicely bench` depends on the host and Docker cgroup driver
(assuming the command passes `$NICELY_CONTAINER_ARGS` or `NICELY_CGROUP_PARENT`):

- **Sliced Linux — rootless Docker (systemd driver) and rootful Docker with the `systemd` cgroup
  driver (`≥ 0.9.3`):** `nicely bench` sees container memory alongside `CMD` (for rootful Docker,
  via `container_cgroup: "rootful-twin"`). It folds combined client + container `peak_mb` into one
  `mem` proposal; split client from container memory manually when declaring `--container-mem*`.
- **macOS (Docker VM) and unsliced Linux (or rootful Docker without the `systemd` cgroup driver):**
  `nicely bench` cannot observe container memory.

See [Governing Containers — Sizing a container lane](containers.md#sizing-a-container-lane).

## 5. Checking and refining sizing from events and live views

For live inspection, use:

- `nicely status --brief` (or `--json`) for a quick snapshot of pool usage, running tasks, and
  queue reasons;
- `nicely top` for the interactive dashboard (requires a TTY; exits `2` without one);
- `nicely top --once [WxH]` (`≥ 0.9.3`) to render one plain-text frame and exit (`0` if the server
  answers, `1` if down; defaults to terminal size or `160x40`) — use this in scripts and agent
  shells.

### Reading `events-YYYY-MM.jsonl`

The monthly log under `$XDG_STATE_HOME/nicely/events-YYYY-MM.jsonl` (in system mode,
`/var/lib/nicely/`) records `kind: "task"` and
10-second `kind: "sample"` lines (DuckDB queries live in [docs/analysis.md](analysis.md#queries-duckdb)):

- **`peak_mb` vs. `mem_mb` (+ `container_mem_host_mb`):** Compare `peak_mb` against total host
  booking `mem_mb + coalesce(container_mem_host_mb, 0)`. On sliced Linux with declared container
  memory, `peak_mb` is whole-group (client + containers) while `mem_mb` is client-only, so comparing
  `peak_mb / mem_mb` alone falsely flags container tasks as over-budget. Use
  [Query 2](analysis.md#2-memory-estimate-and-grant-against-what-was-used).
- **`mem_cap_mb` and `mem_cap_bound`:** On undeclared ranged auto-fits (`≥ 0.9.2`), `mem_cap_mb` is
  the `2·W` extrapolation ceiling, and `mem_cap_bound: true` marks runs that were granted wider than
  `2·W` and booked at the capped value. Each wide clean run updates `W` for the next run; if wide
  runs are rare enough to age out of the 10-run window before another arrives, consider benching or
  declaring `--mem` + `--mem-per-worker`.
- **`container_cgroup` and `container_left_running` (`≥ 0.9.3`):** On Linux with rootful Docker
  (systemd cgroup driver), `container_cgroup: "rootful-twin"` confirms containers were measured in
  `peak_mb` and `cpu_ms` (though not limited or stopped). `container_left_running: true` flags tasks
  whose containers outlived `CMD` — add a cleanup trap or reaper (see
  [Governing Containers](containers.md#6-reap-containers-on-runner-crash-where-nicely-does-not-stop-them)).
- **Outside load:** Outside CPU load is not stored as a column on `task` records. Check
  `cores_outside` / `cores_competing_ema` on `kind: "sample"` events
  ([Query 5](analysis.md#5-the-machine-by-hour-our-cores-against-everyone-elses)),
  `wait_by.cpu_feedback` on `task` records (wait caused by `--feedback` shrinking the pool), and
  `invalid_reason: "outside_load"` / `cpus_outside_max` in `nicely bench` JSON.

### Symptom-to-action guide

| Signal | Where to read it | What to change |
|---|---|---|
| **Waits labelled `mem` or `container_mem`** | `wait_by.mem` / `wait_by.container_mem` ([Query 4](analysis.md#4-where-the-waiting-went)); `blocked by mem` / `container_mem` in `nicely status --brief` and `nicely top` / `top --once`. | Find over-booked tasks (row below); remove guessed fixed `--mem` so undeclared auto-fit learns, or split declared `--mem` / `--container-mem` into base + per-worker; lower a high `--cpus` floor (`A`) so tasks can narrow. |
| **OOM at its own cap** | Wrapper stderr (`nicely: killed, exceeded memory grant …`); `oom: true` in `events-*.jsonl`; `killed` in `$XDG_STATE_HOME/nicely/mem/<key>-<hash>`; `oom` in `nicely top` Events. *(An undeclared task hit by host OOM logs `no memory declared, so no cap` and sets `oom: false`.)* | Remember `cap_mb(m) = max(⌊1.5·m⌋, m + 256)` MB. Measured tasks automatically double the killed run in history until settled. If kills recur on fresh hosts/keys (or under `--unmeasured`, see [§ 3](#floors-hard-caps-and---unmeasured)), raise the declaration, bench for base + per-worker, or drop declared memory if a hard cap is unnecessary. |
| **Booking far above peak** | `peak_mb` vs. `mem_mb + coalesce(container_mem_host_mb, 0)` ([Query 2](analysis.md#2-memory-estimate-and-grant-against-what-was-used)); `container_mem_*` vs. `container_peak_mb` on sliced Linux; live `peak/grant` in `nicely top` / `top --once`. | History raises declarations and never lowers them. After ruling out a single spike in the last 10 runs, remove declared `--mem` / `--mem-per-worker` so history sizes it, lower the declaration, or bench to move fixed memory into `--mem-per-worker`. |
| **High throttled time (Linux cgroup)** | `throttled_usec` in `events-*.jsonl` (`throttled_usec / (duration_ms * 1000) > 0.2`), `throttled_ratio` / `"warning": "overthreaded"` in `nicely bench`, or `throttled` in `--probe-json`. *(Absent on macOS and non-cgroup runs.)* | The command is spawning more threads than `{cpus}`. Expose and wire `{cpus}` or `NICELY_CPUS` into its worker/thread flag (e.g. `RAYON_NUM_THREADS={cpus}`, `-j {cpus}`; see [§ 1](#understand-the-command-and-expose-its-knob-first)), or raise `--cpus` only if the tool genuinely cannot be constrained. |

`wait_by` labels are `cpu`, `cpu_feedback` (split out of `backstop` in `0.9.0`, leaving `backstop`
for OS memory-pressure pauses), `mem`, `container_mem`, `reservation`, `backstop`, `priority`,
`unknown`, and `parent` (nested tasks).

## 6. Containers and image builds

- **Containers:** Pass `$NICELY_CONTAINER_ARGS` unquoted on `docker run` / `docker create` (or
  `NICELY_CGROUP_PARENT` for Docker API callers such as testcontainers) and forward `{cpus}` to the
  container's worker count:
  - **Linux, sliced, rootless Docker (systemd driver):** Containers are measured and limited
    (`CPUQuota`, `MemoryMax`, and automatic teardown) with `CMD`.
  - **Linux, sliced, rootful Docker (systemd driver, `≥ 0.9.3`):** Containers are measured for
    memory and CPU (`container_cgroup: "rootful-twin"`), without `MemoryMax`, `CPUQuota`, or
    automatic teardown.
  - **macOS (Docker VM) and unsliced Linux:** Containers are not measured by history, `nicely bench`,
    or the one-run probe.
  - Declare `--container-mem` and/or `--container-mem-per-worker` for cross-OS and macOS Docker VM
    budgeting. Client `--mem` / `--mem-per-worker` is optional alongside `--container-mem*` (history
    learns `client_only` client memory, including undeclared ranged auto-fit), unless you need a
    run-one client floor under Linux slice `MemoryMax`. **Never add `--unmeasured` to ranged
    `--container-mem*` tasks** — it disables elastic narrowing and client history. See
    [Governing Containers — Sizing a container lane](containers.md#sizing-a-container-lane).
- **Image builds (`docker build`, `docker buildx`, BuildKit):** `--cgroup-parent` /
  `NICELY_CGROUP_PARENT` applies to `docker run` / `docker create` containers, **not** image builds.
  On rootless Docker with the systemd cgroup v2 driver and the embedded BuildKit (`docker`) driver,
  `docker build --cgroup-parent=$NICELY_CGROUP_PARENT` is ignored: `RUN` steps still execute under
  `user@<uid>.service/app.slice/<25-char-id>` (`memory.max=max`) outside `nicely_<pid>.slice`
  (host-verified in 6/6 builds on rootless Docker 29.9.1 with containerd store: task events saw a
  27 MB CLI peak while the `RUN` step used 286 MB). Govern image builds with `--unmeasured` and
  stand-in `--cpus` + `--mem` bookings so admission accounts for their share without letting
  near-zero CLI measurements shrink future bookings (hard caps still apply to `CMD`; see
  [§ 3](#floors-hard-caps-and---unmeasured)), and configure `0.9.6+`
  [`daemon_cgroups`](reference.md#opt-in-and-configuration-precedence) (for example
  `user.slice/user-<uid>.slice/user@<uid>.service/app.slice/+([a-z0-9])`) for host-wide BuildKit memory visibility (`daemon_anon_mb` / `danon=`). Do
  not size stand-ins from `daemon_peak_mb` (`dmb=`/`dsh=`); see
  [Governing Containers — What is not covered and known gaps](containers.md#what-is-not-covered-and-known-gaps).

## Planned, not released

> [!NOTE]
> The features below are **planned, not yet released** in any version of `nicely` — do not look for
> them in the CLI or docs yet:
>
> - **`nicely suggest`:** history-driven multi-run sizing recommendations across past runs.
> - **Drift view:** a built-in view comparing declared task lines against ongoing observed peaks and
>   widths.
> - **macOS container measurement by label:** measuring per-task container memory inside the macOS
>   Docker VM via the `nicely.task=<id>` label.
