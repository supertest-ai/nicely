# How nicely Works

This guide explains how `nicely` decides worker counts, schedules competing runs, enforces CPU and
memory limits, handles nested tasks, and uses its 0.6.0 pure-step engine.

- Looking for flags, config, or environment variables? See [CLI, Config & Environment Reference](reference.md).
- Picking and refining task flags in a client repository? See [Sizing Tasks](sizing.md).
- Troubleshooting a running server or multiple versions? See [Versions, Handoff & Troubleshooting](troubleshooting.md).
- Querying event logs or running offline replay? See [Telemetry, Replay & OpenTelemetry](analysis.md).

## 1. Enforcement and crash recovery

Every governed task receives a fixed grant of CPUs and memory before it starts, and keeps that grant
until it exits:

- **Linux (systemd user slices):** Each top-level task runs inside a `systemd-run --user --scope`
  unit in a transient slice of its own, `nicely_<pid>.slice`, with `CPUQuota = cpus * 100%` (unless
  `NICELY_CPU_LIMIT=none`), `MemoryMax = max(1.5 × host_grant, host_grant + 256 MB)`, and
  `MemorySwapMax = 0`. A task counts as having declared memory if it passed `--mem`,
  `--mem-per-worker`, `--container-mem`, or `--container-mem-per-worker`: on a task slice,
  `host_grant` is `client(w) + cmem_host` (where `cmem_host` books `C(w) = Cfix + Cpw·w` at the
  granted width `w`, clamped to `mem_budget_mb`) while `{mem}` and `NICELY_MEM_MB` stay `CMD`'s own
  `client(w)` share. A task that declared no
  memory is charged what its history measured, with no memory limit, since a measurement can miss
  its real work (a `docker build` measures only the client).
  The limits hold for everything in the slice: the task's own processes, and containers it starts
  with `$NICELY_CONTAINER_ARGS` (or `--cgroup-parent "$NICELY_CGROUP_PARENT"`). For an oversize job
  running alone (see [Oversize jobs](#oversize-jobs-running-alone-grace-draining-and-ceiling-refusal)),
  the cap uses what the job **asked** for at its lowest width rather than the clamped host booking,
  and on a Linux slice is additionally bounded by the host's hard cgroup memory ceiling if one is
  configured. The task's history
  reads the slice's `memory.peak` and `cpu.stat`, and the server counts the slice's CPU as the task's. When `CMD`
  exits the wrapper stops the slice, and anything still running in it. If the wrapper disconnects
  uncleanly (for example `SIGKILL`), the server kills and stops that task's slice immediately without
  waiting for a server restart; `nicely serve` also sweeps any stale slices whose wrapper is gone at
  server start. Without `busctl` the limits
  go on the scope (covering only the client's own declared memory, while `$NICELY_CONTAINER_ARGS`
  caps containers separately). `nicely` also hides the user D-Bus session bus from the
  command (`DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent`) so tools like Chromium cannot move
  themselves into a separate scope to escape limits; `--session-bus` gives the command the bus.
  Past `MemoryMax`, the kernel OOM-kills inside the task and `nicely` prints why:

  ```text
  nicely: killed, exceeded memory grant 400 MB (cap 656 MB, peak 702 MB)
  ```

  An auto-started server also runs in its own systemd user scope so stopping the caller's terminal
  or service unit does not kill the server. Set `NICELY_CGROUP=0` to disable systemd scopes.

- **macOS (200 ms watchdog):** macOS offers no unprivileged kernel memory limit (`EPERM` on
  `memorystatus_control` / `coalition_create`), so the wrapper polls the task's process tree and
  process group every 200 ms using `phys_footprint` and kills the group if it exceeds the cap
  (`max(1.5 × grant, grant + 256 MB)`). Because the watchdog observes only the client's process tree
  and never containers inside the Docker VM, the watchdog cap always covers only the client's
  declared memory (`--mem` / `--mem-per-worker`; `--container-mem` alone does not add a client
  watchdog cap), while containers get their own `--memory` cap via `$NICELY_CONTAINER_ARGS`.

- **No OS priority demotion:** Priority classes (`interactive`, `gate`, `background`) act strictly
  in the server's queue. Governed tasks keep their caller's OS scheduling priority (`nice` / QoS) so
  governed work is never demoted below ungoverned processes.

- **Process group, signals, and controlling terminal:** Each supervised command runs in its own
  process group (`setpgid(0, 0)`) so the wrapper and server can signal the entire tree without
  affecting the caller. The wrapper forwards `SIGINT`, `SIGTERM`, `SIGHUP`, and `SIGQUIT` to that
  process group. If the command leader dies from an external cancellation signal, the wrapper
  signals surviving group members with `SIGTERM` before reaping (`waitid(WNOWAIT)`).

  The wrapper transfers controlling-terminal foreground ownership to `CMD`'s process group
  (masking `SIGTTOU`) before `exec` only when it is the foreground job on its own: the wrapper is
  its own process-group leader (`getpgrp() == getpid()`), that process group owns the controlling
  terminal's foreground (`tcgetpgrp(/dev/tty) == getpgrp()`), and all three standard descriptors
  (0, 1, and 2) refer to that controlling terminal. This keeps interactive tools and PTY-backed
  runners from stopping on `SIGTTIN`/`SIGTTOU` when they read stdin or call `tcsetattr`.
  Foreground ownership is restored on every exit path, including when the wrapper itself is
  signalled. When the wrapper is in the background, has no controlling terminal, shares its
  parent's process group (such as a nested `nicely` under a non-`exec` parent or recipes under
  `make -j`), or has any standard descriptor piped or redirected (such as `nicely … | less` or
  `> out.log`), the terminal is never taken; sibling processes in the enclosing group keep the
  foreground and `Ctrl-Z` stops the enclosing job. Known limit: when any standard descriptor is
  redirected or piped (for example stdout redirected to a file while stdin remains on the
  terminal), or when a wrapper shares its parent's process group, a `CMD` that reads from stdin or
  `/dev/tty` or calls `tcsetattr` on a descriptor attached to the controlling terminal can still
  stop on `SIGTTIN`/`SIGTTOU`.

  When the wrapper transfers foreground ownership and a job-control parent in the same session can
  resume it (`getsid(0) != getpid()`, `getsid(getppid()) == getsid(0)`, and
  `getpgid(getppid()) != getpgrp()`), the wrapper also forwards job-control stops to that parent.
  It waits with `waitid(WSTOPPED)`; if `CMD` stops, it restores foreground ownership and stops
  itself with `SIGSTOP` so the parent shell regains control. On `SIGCONT`, it re-transfers
  foreground ownership if it still owns the terminal and sends `SIGCONT` to `CMD`'s process group.
  Session-leader wrappers (such as under a `setsid`'d PTY) and wrappers that do not transfer
  foreground ownership use a `WEXITED`-only wait so an external `SIGSTOP`/`SIGCONT` on `CMD`
  cannot leave the wrapper stopped forever.

- **Crash recovery:** If a wrapper is killed (for example `SIGKILL`), the server detects the closed
  Unix socket, reclaims the CPU and memory grant, sends `SIGTERM` to the task's process group
  (using race-free `pidfd_send_signal` on Linux 6.9+, or `ProcKey` start-time revalidation before
  `killpg` elsewhere), and on Linux kills and stops the task's slice (`nicely_<pid>.slice`) after
  validating the wrapper's `ProcKey` start time.

## 2. History, learned limits, and 0.6.0 peak charging

*(Internal mechanics below; for the task-author workflow on when to rely on history vs. declaring
memory or benching, see [Sizing Tasks](sizing.md).)*

After each run, the wrapper records a compact line under `$XDG_STATE_HOME/nicely/mem/` (keeping the
last 10 runs per task key) with workers, peak MB, wall duration, CPU time, peak 1-second CPU load
(`peak_mc`, in millicores), optional trailing markers (`killed`, `unmeasured`, or `client_only`),
and optional telemetry-only tokens (`cmb=<MB>`, `dmb=<MB>`, `dsh=<N>`), plus `cg=rootful-twin`
when Linux containers were measured through rootful Docker's root-level slice (see
[Governing Containers](containers.md#container-environment-variables-nicely_container_args-nicely_cgroup_parent)),
and a leading `failed` marker when the run exited nonzero or on a signal. The telemetry-only tokens
are ignored by memory sizing and omitted when unavailable. Once a key records a `cg=rootful-twin`
run, memory sizing drops older entries without that token while keeping every entry from the first
`cg=rootful-twin` run onward (without deleting lines on disk).

In this section, **`CMD`** is the wrapped command, a **client-only peak** is `CMD`'s own memory
without its containers, a **marked** entry is a history line carrying the `client_only` token
(which precedes any optional telemetry tokens such as `cmb=`), and the
**upper envelope** is the highest measured peak at each distinct worker width.

### Memory learning

- **Declared floors:** Declared `--mem` and `--mem-per-worker` set a floor on the task's booking at
  every width—not only inside its declared `--cpus` range, but also when a server or nested parent
  clamps the grant below the declared minimum or when a no-server fallback runs at `--off-cpus`.
  History raises bookings above that floor and never lowers them below it. A task that declares no
  memory is sized from history with 25% headroom without enabling a hard memory limit (`MemoryMax`
  or the watchdog kill cap).
- **Single-width vs. multi-width fitting:**
  - **Declared fixed-only (`--mem` without `--mem-per-worker`):** always uses the conservative flat
    estimate `max(peak) × 1.25` (floored at `--mem`).
  - **Declared `--mem-per-worker`:** with **one** distinct clean evidence width, uses the
    conservative single-width per-worker estimate `max(peak / w − fixed / max(hi, w)) × 1.25`
    because one width cannot separate fixed memory from per-worker memory. With **two or more**
    distinct clean evidence widths, `nicely` fits the smallest non-decreasing line
    `mem(w) = F + p·w` (`F ≥ 0`, `p ≥ 0`, minimizing area across the observed width span) lying on
    or above every point on the upper envelope, applies 25% headroom (`1.25×`), and combines it with
    the declared floor across `1..=hi` (preserving flat/sub-linear fits on `[lo, hi]` and flooring
    `--off-cpus` fallback widths above `hi` at the declaration). A mostly-fixed task's slope clamps
    to `0`, so wide runs drop toward the fixed peak instead of scaling linearly with width; a linear
    task tracks its observed slope. `nicely bench` uses the same upper-envelope helper.
  - **Undeclared memory (neither `--mem` nor `--mem-per-worker`, `≥ 0.9.2`):** for **ranged** tasks
    (`lo < hi`), runs the same per-width upper-envelope fit (`F + p·w`, `F ≥ 0`, `p ≥ 0`, times
    `1.25`) once clean evidence runs span at least **2×** in width (`widest ≥ 2 × narrowest`, which
    also requires at least two distinct widths). Fixed-width undeclared tasks (`--cpus N`,
    `lo == hi`), rings with fewer than two distinct clean widths, and spans under `2×` all fall back
    to flat `max(peak) × 1.25`. Because the wire protocol and server evaluate a single integer line
    `F + p·w`, the undeclared fit anchors at `(W, max(flat, ceil(fit(W))))` (where `W` is the widest
    clean evidence width) with the steepest integer slope `p ≤ floor(p_fit)` that clears every
    active floor run at `w_r < W` (`w_r ≤ hi`). That honours per-run floors, keeps bookings at
    `w ≥ W` at or above the flat figure, and caps extrapolation past `W` at
    `max(flat, fit(W)) + p_fit·(w − W)`. When `p > 0` and `2·W < hi`, the wrapper also sends an
    additive booking ceiling (`mem_cap_mb = F + p·(2·W)`) so the slope continues only up to `2·W`
    and holds flat beyond `2·W`: the fit is trusted only when evidence spans `≥ 2×`, so it is
    extended by one more doubling, and beyond that the next wider run updates `W`. Auto-fitting a
    per-worker term (or sending `mem_cap_mb`) never turns on a hard memory cap
    (`client_mem_declared` is computed from the user's flags before sizing).
- **Hard invariant and extrapolation:** At every width `w` up to the declared ceiling (`1..=hi`),
  the booking is enforced by construction to never fall below `(highest active observed peak at any
  width ≤ w) × 1.25`—and in particular never below any active run's `peak × 1.25` at its own width.
  Beyond the widest observed width `W`, declared per-worker tasks extrapolate linearly with
  non-negative slope `p` (flat when `p = 0`), while undeclared fits additionally cap extrapolation
  at `max(flat, fit(W)) + p_fit·(w − W)`, hold flat past `2·W` when `2·W < hi`, and never fall
  below the flat figure at `w ≥ W`.
- **Exclusions from the fit:**
  - **OOM-killed runs (`killed`):** Excluded from the fit points. Their recorded peak is doubled
    (`2 × max(peak, cap)`) so the next run jumps past the cap instead of creeping up 25% per crash,
    and acts as a floor until a later clean run at no more workers with the same `client_only`
    marking settles it (marked settles marked; unmarked settles unmarked). On a Linux task slice
    with `--container-mem`, the killed run's history floor is `2 × cap_mb(client_mem)` (twice
    `CMD`'s own cap alone) so container memory never moves into `CMD`'s memory.
  - **Failed runs (`failed`):** Excluded from the fit points. A run that exits nonzero or on a
    non-OOM signal counts as a memory floor only (and alone never lowers a declaration), and does
    not teach duration or CPU caps.
  - **Unmeasured runs (`unmeasured`):** Excluded from both fitting and floors.
  - **`client_only` marking (separate history for container memory):** A history line is **marked**
    (`client_only`) when the task declared any container memory (`--container-mem` or
    `--container-mem-per-worker`) and the wrapper recorded a **client-only peak**. On a Linux task
    slice with host-booked container memory, that peak is `CMD`'s own cgroup scope peak (while the
    server's `task` event `peak_mb` keeps the full slice peak); without a slice (macOS, or Linux
    without a slice), it is `CMD`'s process-tree peak. Fitting, floors, and kill settlement match
    only entries with the same `client_only` marking as the request:
    - A container-memory request (`Cfix > 0` or `Cpw > 0`) sizes `CMD`'s memory (`client(w)`) from
      marked entries only and ignores prior unmarked entries. That keeps container memory out of
      learned client memory, so the server can add `C(w) = Cfix + Cpw·w` separately without
      double-counting.
    - Requests without container memory ignore marked entries so undeclared containers still count via
      history.
    - Duration and CPU-peak learning still use all measured runs, marked or unmarked.
  - **Container and daemon telemetry tokens (`cmb=`, `dmb=`, `dsh=`):** Optional trailing history
    tokens recorded for observation only (no sizing or admission decision reads them; omitted on
    macOS and when unavailable):
    - `cmb=<MB>` (mirrored as `container_peak_mb` in `task` events): whole-group peak minus `CMD`'s
      client scope `memory.peak` on a Linux task slice with declared container memory. Under
      rootless Docker, the whole-group peak is the user slice's `memory.peak`; under rootful Docker
      with the systemd cgroup driver, it is the maximum per-sample sum of user-slice and root-level
      slice `memory.current`. Because the whole-group peak and client scope peak can occur at
      different moments, `cmb=` is an approximation rather than an exact container peak.
    - `dmb=<MB>` and `dsh=<N>` (mirrored as `daemon_peak_mb`, `daemon_shared`, and `daemon_base_mb`
      in `task` events): on Linux, `nicely serve` samples the `docker.service` cgroup's
      `memory.current` (preferring user rootless `docker.service`, then system `docker.service`)
      only while at least one `--unmeasured` task is running. `dmb=` is the maximum positive delta
      over the task's window; `dsh=` is the maximum number of concurrent `--unmeasured` tasks
      during that window (`1` = single-task attribution, `> 1` = upper bound). Neither is a
      sizing signal (see [Governing Containers](containers.md#what-is-not-covered-and-known-gaps)).
  - **Short runs (`< 400 ms`):** Runs shorter than 400 ms (`MIN_MEM_EVIDENCE_MS`) are excluded from
    the fit points because the 200 ms memory sampler can miss their peak; if a short run still
    records a high peak, it remains subject to the floor invariant.
  - **Memory-pressure runs (known limit):** The per-key history ring does not record host
    `mem_pressure` (only the server's sampler and monthly event log observe it), so non-OOM runs
    under memory pressure are not excluded from the fit. (OOM-killed runs are marked `killed` and
    excluded above.)

### Width caps and Amdahl duration estimates

- **Learned width cap:** If a run had more workers than it kept busy over 1-second windows, `nicely`
  caps future widths at `peak + 25%` (never below `--cpus` minimum). A suite that never uses more
  than 2 cores will not be handed 10. Conversely, a run that saturated every worker it was given
  lifts an unconfirmed cap, so a narrow run or no-op build does not permanently pin the next full
  run narrow.
- **Amdahl duration model:** Each finished run splits wall time and CPU time into a serial part and
  parallel work spread across at most the cores that run kept busy (`serial + parallel / width`).
  The scheduler takes the longest estimate across recent runs so backfilling never assumes a
  narrower run will finish faster than it realistically can.

### 0.6.0 fractional peak CPU charging (`v1_peak`)

In `nicely` 0.6.0, the server pool tracks **millicores** (`1000 mc = 1 core`) while `--cpus` still
grants whole worker counts (`{cpus}`):

- Under **`--charge-rule peak`** (default, recorded as `v1_peak`), a task with a learned 1-second
  peak (`peak_mc`) is charged `clamp(ceil_50(peak_mc), 50, width * 1000)` against the pool instead
  of `width * 1000`. Tasks without history fall back to whole-width charging (`width * 1000`).
- **Burst ratchet:** While a task runs, if a 1-second machine sample sees its tree using more CPU
  than its current charge, the server ratchets `charge_mc` upward immediately (up to `width * 1000`)
  and books any overshoot over `pool_mc` as debt that is repaid before admitting new work.
- Under **`--charge-rule whole`** (`v0_whole`), every granted worker always charges `1000 mc`,
  matching v0.5.0 accounting.

### Provisional declarations and one-run advisory probe

`--provisional` marks a task's declaration as an initial estimate while keeping it distinct from
`--unmeasured` (whose work runs where `nicely` cannot observe it, such as BuildKit; if both are
passed, `--unmeasured` takes precedence):

- **Booking with no history:** When a governed `--provisional` key has no prior measured history
  (and `--unmeasured` is not set), the server books any explicit declaration (`--cpus`, `--mem`,
  `--mem-per-worker`, `--container-mem`, `--container-mem-per-worker`). For omitted dimensions, the
  wrapper applies conservative defaults: `1..2` CPUs (work-conserving, capped at the machine's
  CPUs) when `--cpus` is omitted, and `512 MB` fixed memory when neither `--mem` nor
  `--mem-per-worker` is declared. That default memory is booked against the server's budget without
  enabling a hard OOM kill cap, so an initial discovery run is not killed prematurely. Once
  measured history exists, undeclared memory is sized from history as usual. When governing is off
  or no server is reachable, provisional defaults do not apply.
- **One-run advisory probe:** At exit, governed `--provisional` runs and undeclared, history-less
  named keys (`--key` or `MOON_TARGET`) print one paste-ready sizing line (or JSON with
  `--probe-json` / `NICELY_PROBE_JSON=1`) to stderr unless `--unmeasured` or `NICELY_PROBE=0` is
  set. See [One-run advisory probe](reference.md#one-run-advisory-probe) for the trigger rules,
  formulas, reason codes, container refusal conditions, and JSON schema.

## 3. Scheduling policies

Leaf tasks (`nicely [flags] -- CMD`) and top-level jobserver leases (`nicely run -n N -- CMD`) share
one unified priority queue and one conserved millicore pool.

| Mode | Recommended for | Behavior |
|---|---|---|
| `--sched group` | **Recommended** for multi-agent / multi-run machines | Priority classes + oldest run first + longest expected task first within a run (Graham's LPT) + EASY backfilling + learned width caps. |
| `--sched easy` | Single-stream workloads without run grouping | Priority classes + arrival order + EASY backfilling + learned width caps. |
| `--sched fifo` | Default (simplest behavior) | Priority classes + strict arrival order; stops at the first task that cannot fit; shares free capacity across queued tasks behind it. |

### Work-conserving ranges vs rigid tasks

- A range (`--cpus 2..8`, or open-ended `--cpus 1..` / `--cpus 1..all` whose ceiling resolves to the
  machine's available CPUs) is **work-conserving**: it starts as soon as its minimum fits, taking the
  widest width currently available (up to its memory, pool, and learned cap). Its memory scales with
  the granted width.
- A single width (`--cpus 4`) is **rigid**: it waits until all 4 CPUs fit (unless clamped by a
  shrunk pool or memory budget below its minimum, in which case it still keeps the memory of its
  declared width so tools ignoring `{cpus}` run slower rather than being OOM-killed).

### EASY backfilling (Lifka 1995) in plain English

In `easy` and `group` modes, tasks start in queue order as long as their minimum fits. When the
**head of the queue** cannot fit yet:

1. The server gives the head a **reservation**: the earliest time (from running tasks' expected end
   times) when enough CPUs and memory will free up.
2. Tasks waiting behind the head may **backfill** right now only if they will not delay that
   reservation:
   - **`on_time`:** expected to finish before the head's reservation time.
   - **`spare`:** fits inside the spare capacity left over even after the head's minimum starts
     (allowed only for the head's own run and class, or an older run, because narrowing the head
     makes the head run longer).
   - **`unused`:** fits inside capacity the head could not use even at its widest (safe for younger
     runs too).
3. Only the single head holds a reservation. Running tasks with unknown end times count as finishing
   one at a time (overdue tasks first, then tasks with no history in arrival order).

### When waiting cannot help the head

In all three scheduling modes (`fifo`, `easy`, and `group`), a head entry blocks the queue behind it
(stopping FIFO admission, holding an EASY/group reservation, or disabling backfill and lease growth)
only when waiting for running `nicely` work to end could actually make the head fit:

- For host memory, the server computes the drained ceiling `min(mem_budget, mem_avail + releasable)`,
  where `releasable` is the conservative upper bound on host memory held by running, cancelling, and
  recently exited (not yet resampled) `nicely` tasks (`max(grant, sampled RSS, reported peak) + host
  container memory`). CPU and container VM memory are checked at their drained ceilings (`pool` and
  `0` reserved container memory) as well.
- If the head still cannot fit even at those drained ceilings—for example, outside processes hold
  enough RAM that `mem_avail + releasable` stays below the head's minimum—it does **not** block the
  queue or reclaim/cap leases. Tasks behind it that fit now are admitted under the normal policy,
  and the first helpable task behind it (if any) becomes the blocking/reserved head.
- The unhelpable task stays queued at the front, reports its need, free memory, and outside budget
  usage in `nicely status`, `nicely top`, and periodic `NICELY_WAIT_EVERY` reminders, and resumes
  normal head admission as soon as available memory recovers.

### Oversize jobs: running alone, grace draining, and ceiling refusal

A job is **oversize** when its lowest-width booking exceeds what the machine can ever budget for it:
either the host memory budget (`mem_budget_mb`), or on macOS the container VM budget. An oversize job
must neither starve forever nor silently block the whole queue from the moment it arrives:

- **Admission and exclusivity:** An oversize job waits until no other `nicely` task, pending kill,
  or live lease holds anything on the machine, then runs **alone** at its lowest width. Host-oversize
  jobs ignore `mem_avail` and memory pressure once the machine is clear (a container-VM-only oversize
  job on macOS has a client-only host booking that still fits inside `mem_budget_mb`, so it
  continues to check host `mem_avail` against its client booking only). While running alone, the
  job's host booking is recorded as the full `mem_budget_mb` and every other task or lease queues
  normally behind it.
- **Warning and status text:** At grant time the wrapper prints a clear warning on stderr naming what
  the job asked for at its lowest width, the machine's budget, and that it is running alone. While
  queued, `nicely status`, `nicely top`, and `WAIT` reminders use the same description.
- **Grace period and draining (starvation prevention):** While an oversize job waits within
  `NICELY_ALONE_GRACE_S` (default `600` s; configurable via `--alone-grace`, `NICELY_ALONE_GRACE_S`,
  or `alone_grace_s` in `config.toml`), it follows the non-blocking rule above so smaller jobs keep
  running, and status shows the remaining grace countdown. Once it has waited `NICELY_ALONE_GRACE_S`,
  it becomes a **draining** head (`draining for an oversize job`): the server admits no new tasks or
  backfills and caps lease growth at zero until everything running finishes, then runs the oversize
  job alone.
- **Caps and watchdog:** A job is never killed for exceeding a booking the machine could not hold.
  When running alone, its client memory cap (`hard_cap_mb`, macOS watchdog, and Linux scope) and its
  container `--memory` flag are computed from what it **asked** for at its lowest width
  (`cap_mb(asked)`), not from the clamped grant. On Linux with a hard cgroup memory ceiling, those
  caps (slice `MemoryMax`, scope/watchdog cap, and `NICELY_CONTAINER_ARGS --memory`) are
  additionally bounded by that ceiling.
- **Hard-ceiling hosts (Linux refusal):** On a Linux host with a hard cgroup v2 `memory.max` ceiling
  (where the default budget is 75% of `min(physical RAM, ceiling)`), the server also checks the
  lowest-width host booking against the ceiling itself:
  - If it **exceeds the ceiling**, running alone would OOM-kill for certain. The server refuses the
    request immediately (`ERR unavailable <message>`) and the wrapper exits `69` (`EX_UNAVAILABLE`)
    with a message naming what was asked and the ceiling.
  - If it exceeds the 75% budget but **fits under the ceiling**, it runs alone as above.
  - macOS and uncapped Linux hosts always run alone and never refuse.
- **Version skew:** The extra `GRANT` fields (`alone`, `asked_client_mb`, `mem_ceiling_mb`) are
  additive `key=value` tokens that older wrappers ignore. If an older wrapper receives
  `ERR unavailable <message>` from a newer server, it hits its existing refusal path (prints
  `nicely: refused: ...` and exits `70`) instead of hanging; compatible wrappers also hand off to
  the running server's binary when available.

### Runs and priority classes

- **Runs (`--sched group`):** Every `moon run` (or shared `NICELY_GROUP`) forms a run. Runs finish
  in arrival order (oldest run first) so a second agent's small lint jobs do not stretch the first
  agent's check, and within a run the longest expected task starts first (LPT) to avoid a long tail.
- **Priority classes:** `interactive` > `gate` > `background`. An `interactive` task can draw on
  `--reserve` credit above the pool to start promptly.

## 4. Machine backstops

- **CPU feedback (`--feedback`):** Measures machine-wide CPU usage outside governed tasks' process
  trees and shrinks the governed pool to `nominal - competing`, never below half the nominal cores
  (`max(pool / 2, 1)`). Changes require hysteresis (`band = 2`, `shrink_dwell = 5` samples,
  `grow_dwell = 15` samples, EMA smoothing) so short spikes do not flap the pool.
  - **`--queue-aware-growth`:** The opt-in rule can also add one core when the smoothed target
    is one or two cores above the pool for ten consecutive eligible samples. Each sample needs
    outside CPU headroom, no memory pressure, and a waiting task that fits with the extra core.
  - **macOS background QoS:** Processes owned by your user running at background or maintenance QoS
    (Spotlight, Time Machine, Photos analysis) are classified as `yielding` and do **not** shrink
    the governed pool. Root daemons and short-lived processes that exit between samples still count
    as competing.
  - **Linux:** All outside CPU counts as competing (`nice` still takes a CPU share).
  - **`--baseline B`:** Subtracts `B` cores of steady idle noise measured with `nicely sample`.
- **Linux cgroup memory ceiling:** On Linux, `nicely serve` walks `/proc/self/cgroup` once at start
  to find the tightest ancestor cgroup v2 `memory.max` (for example `MemoryMax` on `user-<uid>.slice`
  or a container's root cgroup; ties keep the outer ancestor). On every sample it re-reads that
  cgroup's `memory.max`, `memory.current`, and `memory.stat` (so runtime limit changes apply
  immediately) and caps available memory at `min(host MemAvailable, ceiling memory.max − non-reclaimable usage)`,
  discounting `inactive_file`, `active_file`, and `slab_reclaimable` to match Linux's `MemAvailable`
  estimate while still charging anonymous, shmem, and unreclaimable kernel memory. Without an
  explicit `--mem-budget`, the default budget is 75% of `min(physical RAM, ceiling memory.max)`.
  When every ancestor is `max` or cgroup v2 is unavailable, admission uses host `MemTotal` and
  `MemAvailable` unchanged.
- **Container memory booking (`--container-mem`, `--container-mem-per-worker`):**
  `--container-mem SIZE` (`Cfix`) and `--container-mem-per-worker SIZE` (`Cpw`) declare the memory
  of the containers a task starts as `C(w) = Cfix + Cpw·w` at the granted width `w` (either flag may
  be given alone), so one task line works identically on macOS and Linux. Nothing changes for any
  server or task until a task declares container memory:
  - **Linux (host kernel, shared RAM):** Containers share host RAM with `CMD`, so at any candidate
    or granted width `w`, host booking composes as `booking(w) = client(w) + C(w)`, where
    `client(w) = max(shape fit, M + p·w)` is unchanged and never includes container memory. `C(w)`
    acts as a floor at every width `1..=hi`, including server/pool clamps below `lo`, nested clamps
    below `lo`, and no-server `--off-cpus` fallbacks (`C(off_cpus)`). On a Linux task slice, the
    hard cap is `cap_mb(client(w) + cmem_host)` (`cap_mb(client(w) + C(w))` when unclamped);
    `cap_mb` itself is unchanged. Default `--mem-budget` is 75% of `min(physical RAM, ceiling
    memory.max)`.
  - **macOS (Docker VM, single-counted host budget):** Containers run inside a Linux VM whose
    memory already lowers macOS's `mem_avail`, so `nicely` never books container memory against the
    host budget (`cmem_host_mb = 0`):
    - **Lazy Docker VM probe:** `nicely serve` does not run `docker info` at startup and omits
      container fields from status and events until the first `WANT` with container memory
      (`cmem=` or `cmem_pw=`) arrives. On that first task, the sampler thread runs `docker info
      --format '{{.MemTotal}} {{.OSType}}'` with a 5-second timeout (killing the probe on timeout,
      never blocking the engine), and refreshes every 60 seconds thereafter. A refresh timeout keeps
      the last good reading so a busy VM never disables gating; fast failures (non-zero exit,
      missing `docker`, unparseable output) switch the VM budget off only after 3 consecutive failed
      refreshes.
    - **When no container-memory task is booked (`cmem_vm = 0`):** The host budget stays at the full
      default (`75%` of physical RAM, or an explicit `--mem-budget`). Free memory is
      `min(host_budget − reserved_mem, mem_avail)`, so the VM's live RSS still lowers OS `mem_avail`
      directly while a Mac that never runs a container-memory task (or whose dynamic-memory VM is
      idle) keeps its full host budget.
    - **While at least one container-memory task is booked (`cmem_vm > 0`) and a VM of size `V`
      (`MemTotal`) is active:**
      - Without an explicit `--mem-budget`, the default host budget switches to `⌊0.75 × (physical_RAM
        − V)⌋`, applying the default budget fraction to the host RAM not given to the VM (reaching `0`
        only when `V ≥ physical_RAM`). An explicit `--mem-budget` (CLI or `config.toml` `serve` args)
        stays as declared; if `V ≥` that explicit budget, the server logs one warning.
      - The server sets a container VM budget equal to `⌊0.75 × V⌋` (leaving 25% for `dockerd`, the
        VM kernel, and page cache). Container-memory tasks book only `client(w)` against the host
        budget and book `C(w)` against the VM budget (`reserved + C(w) ≤ container_budget`,
        narrowing `w` to fit when `Cpw > 0`).
      - Switching happens when the first container-memory task is admitted and reverses when the last
        one is released. If already-running host tasks exceed the lower active budget at admission (or
        when the VM grows while container tasks are booked), the overshoot is held as host memory
        debt until running tasks finish. When the last container-memory task finishes, the default
        host budget returns to `75%` of physical RAM.
      - A task whose lowest-width `C(w_mem)` exceeds the VM budget follows the unified
        [run-alone rule](#oversize-jobs-running-alone-grace-draining-and-ceiling-refusal) (waiting for
        all tasks and leases, with the same grace period and draining, and sizing container
        `--memory` from what it asked for). Waiting on host client memory records `wait_by.mem`;
        waiting on the VM budget records `wait_by.container_mem`.
    - **When the VM is down or cold (`docker info` fails):** The host budget stays at the full
      default (`0.75 × physical_RAM`), the VM budget is omitted, and a container-memory task books
      only its client part (`client(w)`) on the host (`cmem_host = 0`, `cmem_vm = 0`), avoiding
      phantom host reservations for containers that cannot run.
    - **Live VM start, stop, and resize:** When the VM starts, stops (after 3 consecutive fast
      failures), or resizes (detected on the initial lazy probe or the next 60-second refresh), the
      VM budget updates to `⌊0.75 × V⌋` (or off). While container-memory tasks are booked, the
      default host budget updates to `⌊0.75 × (physical_RAM − V)⌋` and any overshoot on either
      budget is held as memory debt until completions repay it; when no container-memory task is
      booked, the default host budget stays at `0.75 × physical_RAM`.
  - **Wrapper handling:** `GRANT` carries `cmem_host=<MB>` on Linux (host-booked container memory)
    and `cmem_vm=<MB>` on macOS when booked against the VM budget. `{mem}` and `NICELY_MEM_MB` stay
    `CMD`'s own `client(w)` share. On a Linux task slice, the hard cap is `cap_mb(client(w) +
    cmem_host)`, and task events keep the full slice peak. Without a slice (macOS watchdog, or Linux
    without a slice), the client cap stays `cap_mb(client(w))` and containers get
    `--memory=cap_mb(C(w))` via `$NICELY_CONTAINER_ARGS`. For `client_only` history marks and
    optional container/daemon telemetry tokens (`cmb=`, `dmb=`, `dsh=`), see
    [Memory learning](#memory-learning) and [`task` event fields](analysis.md#task-one-per-task-when-it-ends).
- **Memory-pressure backstop:** While the OS reports severe memory pressure, the server pauses new
  memory grants whenever at least one other task already holds memory (a lone task can still make
  progress):
  - **macOS:** `kern.memorystatus_vm_pressure_level` is `critical` (`>= 4`).
  - **Linux:** Trips only when **both** conditions hold:
    1. **Real scarcity:** Available memory is below 20% of the limit — either host
       `MemAvailable < 20%` of `MemTotal` (failing safe when `MemTotal` is `0` / unreadable) or,
       when an enclosing cgroup v2 `memory.max` ceiling exists, ceiling available `< 20%` of
       ceiling `memory.max` (aligning with the default 75% `--mem-budget`). An ancestor capped only
       by `memory.high` (`memory.max = max`) is not detected as a ceiling.
    2. **Stall pressure (`some avg10 >= 20%`):** Either whole-host `/proc/pressure/memory` or any
       active `nicely` task cgroup slice/scope `memory.pressure` has `some avg10 >= 20%`.

    Gating both PSI signals on scarcity keeps whole-host and ceiling-level exhaustion protected
    while ignoring both synthetic host PSI rolled up from a sibling cgroup hitting its own
    `MemoryHigh` limit and localized reclaim inside a single task pressing its own `MemoryMax` while
    host and ceiling RAM are ample (that task is bounded by its own `MemoryMax` and cannot starve
    siblings). The reported `pressure` label still shows `max(host PSI, scope PSI)` as `"psi N%"`.

## 5. Nesting without deadlock

A governed task often invokes another runner (for example a gate script calling `moon run`, or a
test calling `cargo build` via `nicely run`):

- **Nested task wrappers:** Every governed wrapper listens on `$XDG_RUNTIME_DIR/nicely-<uid>/n<pid>.sock`
  and exports `NICELY_PARENT` and `NICELY_PARENT_START`. Inner wrappers subdivide the parent's grant
  locally instead of queueing on the global server, preventing hold-and-wait deadlocks. Their
  completed records are forwarded up (`NESTED <json>`) to the server's monthly event log with
  `parent` set to the enclosing task's label.
- **Nested container memory:** A parent that declares container memory (`--container-mem` or
  `--container-mem-per-worker`) meters its children's declared container memory against its own
  container booking, because they share its slice. Children whose container memory together
  exceeds it run one after another, and a per-worker child narrows to the width that fits. A single
  child declaring more than the whole booking runs unmetered with a warning. A parent with no
  container memory leaves its children's container memory unmetered. Client memory (`--mem`,
  `--mem-per-worker`) is metered against the parent's client grant only.
- **Nested `nicely run`:** Inside a live governed task, `nicely run -n N` creates a private
  jobserver FIFO capped at `min(N, NICELY_CPUS)` without contacting the server.
- **Server-tracked nested leases:** A `nicely run` inside another `nicely run` lease (or a legacy
  client) is tracked by the server's token-ownership tree using `(pid, start_time)` process keys so
  the child immediately borrows the parent's implicit slot (1 token, zero extra pool charge) and can
  transfer spare explicit tokens from the parent's FIFO without deadlocking even on a 1-core pool.

## 6. The 0.6.0 pure-step engine and offline replay

Starting in 0.6.0, `nicely serve` separates all OS I/O from scheduling logic into a deterministic
pure-step engine (`src/engine/`) wrapped by a thin imperative runtime (`src/runtime/`):

1. **Observation (Layers 0–2):** Socket frames, 1-second ticks, machine samples, signals, and async
   FIFO/kill completions arrive on one channel, are stamped with monotonic and wall clocks plus a
   `batch_id`, and are appended to a checkpointed input segment (`inputs-YYYY-MM-DD-<instance>-<seq>.jsonl`).
   Layers 0–2 fold each batch passively into `EngineState` without making scheduling decisions.
2. **Action and Commit (Layer 3 / 3b):** `project_schedule` reads immutable `&WorldState` and
   computes a fresh `SchedulePlan` on every batch—no stale head, reservation, or backfill state is
   carried between steps. `commit_plan` applies grants, pending operation IDs (`OpId`), and wait
   accounting atomically before any I/O runs.
3. **Effects (Layer 4):** `project_effects` emits a canonical `Vec<Effect>` (socket writes, FIFO
   operations, process-group kills, event records, watcher snapshots). Thin runtime handlers execute
   them and feed completion packets back into the channel.
4. **Offline replay:** `nicely replay PATH` restores the segment’s engine state from its first JSON
   row, then feeds the recorded batches through the same `step_batch` function, verifying byte-for-byte
   determinism and world invariants offline. For historical monthly logs, `nicely replay PATH
   --events` reconstructs an approximate packet stream from `events-YYYY-MM.jsonl`.

```mermaid
flowchart LR
    subgraph Live["Live runtime (src/runtime)"]
        sources["Sockets, 1 s tick, OS sampler, FIFO and kill results"]
        log["Per-instance input log (inputs-*.jsonl)"]
        handlers["Thin effect handlers (sockets, FIFOs, kills, event files)"]
    end

    subgraph Pure["Pure-step engine (src/engine)"]
        obs["L0-L2 Observation (WirePacket to WorldState)"]
        sched["L3-L3b SchedulePlan and Commit"]
        eff["L4 Canonical Vec of Effects"]
        obs --> sched --> eff
    end

    subgraph Offline["Offline replay (nicely replay)"]
        native["Native trace (inputs-*.jsonl)"]
        approx["Historical log (events-*.jsonl --events)"]
        report["ReplayReport JSON (determinism and invariants)"]
    end

    sources --> log
    sources --> obs
    eff --> handlers
    handlers -. "completion packets (OpId)" .-> sources
    log -. "replayed later" .-> native
    native --> obs
    approx --> obs
    eff -. "checked offline" .-> report
```

For the historical design record behind the 0.6.0 rewrite and token-ownership model, see
[ADR 0001](adr/0001-pure-step-engine.md).

## 7. Known limits and tradeoffs

- **A grant is fixed once a task starts.** Most test runners cannot resize worker pools mid-run, so
  a task started narrow (under contention or outside load) stays narrow for that run, and a wide
  task keeps its CPUs if more work arrives later.
- **When everything fits comfortably, governing adds a small overhead.** Governing pays off when
  concurrent runs would otherwise exhaust memory or thrash CPUs (for example, 3 full suites on a
  24-core / 12 GB budget where ungoverned runs repeatedly OOM-kill while governed runs complete
  cleanly).
- **`CPUQuota` is a ceiling, not a share.** On Linux, `CPUQuota` intentionally prevents a task from
  bursting past its granted cores even when idle cores exist; set `NICELY_CPU_LIMIT=none` to trade
  strict isolation for extra burst throughput.
- **Scaling knees are still declared by hand.** History caps a task at its observed 1-second peak +
  25% (missing sub-second bursts, and on macOS unscoped processes that exit unreaped leave the sum).
  Use Query 1 in [docs/analysis.md](analysis.md#1-the-knee-per-task-width-against-duration) to
  measure each task's knee from natural width variation.
- **Backfilling on time requires duration history.** A first run with no duration history can only
  use spare/unused room behind a reserved head, so behind a single-width head that needs every
  returning core it waits.
- **macOS memory enforcement polls every 200 ms.** Peak overshoot is bounded by `allocation_rate ×
  ~200 ms` (at roughly 1.4% of a core per running task).
- **Undeclared work is visible only through backstops** (`--feedback` and memory pressure). On
  macOS, if background-QoS work keeps the pool wide and then competing work arrives (or the
  background job moves to foreground), already-granted tasks drain naturally as they finish.
- **Rolling 10-run history window.** Only the last 10 runs per task key are retained. An under-declared
  new task may OOM-kill once before history catches up, and 10 failing runs in a row fall back to
  the declared range (with the failed peaks as a memory floor) until a run succeeds.
- **Per-user scope.** Each OS user gets their own socket, server, and pool.

## Further reading

- D. Lifka, "The ANL/IBM SP scheduling system", JSSPP 1995 (EASY backfilling).
- A. Mu'alem and D. Feitelson, "Utilization, predictability, workloads, and user runtime estimates
  in scheduling the IBM SP2 with backfilling", IEEE TPDS 12(6), 2001.
- W. Cirne and F. Berman, "Using moldability to improve the performance of supercomputer jobs",
  JPDC 62(10), 2002.
- A. Ghodsi et al., "Dominant Resource Fairness", NSDI 2011.
- M. Chowdhury, Y. Zhong, and I. Stoica, "Efficient coflow scheduling with Varys", SIGCOMM 2014.
- R. Graham, "Bounds on multiprocessing timing anomalies", SIAM J. Appl. Math. 17(2), 1969 (LPT).
- Slurm's backfill scheduler documentation: <https://slurm.schedmd.com/sched_config.html>.
