# How nicely Works

This guide explains how `nicely` decides worker counts, schedules competing runs, enforces CPU and
memory limits, handles nested tasks, and uses its pure-step engine.

- Looking for flags, config, or environment variables? See [CLI, Config & Environment Reference](reference.md).
- Picking and refining task flags in a client repository? See [Sizing Tasks](sizing.md).
- Troubleshooting a running server or multiple versions? See [Versions, Handoff & Troubleshooting](troubleshooting.md).
- Querying event logs or running offline replay? See [Telemetry & Replay](analysis.md).

## 1. Enforcement and crash recovery

Every governed task receives a fixed grant of CPUs and memory before it starts, and keeps that grant
until it exits:

- **Linux (systemd user slices):** Each top-level task runs inside a `systemd-run --user --scope`
  unit in a transient slice of its own, `nicely_<pid>.slice`, with `CPUQuota = cpus * 100%` (unless
  `NICELY_CPU_LIMIT=none`), `MemoryMax = max(⌊1.5·host_grant⌋, host_grant + 256)` (MB), and
  `MemorySwapMax = 0`. A task counts as having declared memory if it passed `--mem`,
  `--mem-per-worker`, `--container-mem`, or `--container-mem-per-worker`: on a task slice,
  `host_grant` is `client(w) + cmem_host` (where `cmem_host` books `C(w) = Cfix + Cpw·w` at the
  granted width `w`, clamped to `mem_budget_mb`) while `{mem}` and `NICELY_MEM_MB` stay `CMD`'s own
  `client(w)` share. A task that declared no memory is charged what its history measured, with no
  memory limit, since a measurement can miss its real work (a `docker build` measures only the
  client). Declaring memory with `--unmeasured` still enforces hard limits (see
  [Floors, hard caps, and `--unmeasured`](sizing.md#floors-hard-caps-and---unmeasured)).
  Under rootless Docker with the systemd cgroup driver, `docker run` / `docker create` containers
  started with `$NICELY_CONTAINER_ARGS` (or `--cgroup-parent "$NICELY_CGROUP_PARENT"`) share the
  slice's limits, measurement, and teardown; under rootful Docker (`≥ 0.9.3`), those containers in
  the root-level twin slice are measured for memory and CPU without limits or automatic teardown
  (see [Enforcement by platform](containers.md#enforcement-by-platform)). By contrast,
  `--cgroup-parent` does **not** govern `docker build` / BuildKit: on rootless Docker with systemd
  cgroup v2, the embedded BuildKit (`docker`) builder ignores
  `docker build --cgroup-parent=$NICELY_CGROUP_PARENT` and runs `RUN` steps under
  `user@<uid>.service/app.slice/<25-char-id>` (`memory.max=max`) outside `nicely_<pid>.slice`
  (host-verified in 6/6 builds on rootless Docker 29.9.1 with containerd store: 27 MB CLI peak vs.
  286 MB step usage); govern image builds with `--unmeasured` stand-in bookings plus host-wide
  visibility via `0.9.6+` [`daemon_cgroups`](reference.md#opt-in-and-configuration-precedence) (for example
  `user.slice/user-<uid>.slice/user@<uid>.service/app.slice/+([a-z0-9])`). For an oversize job
  running alone (see [Oversize jobs](#oversize-jobs-running-alone-grace-draining-and-ceiling-refusal)),
  the cap uses what the job **asked** for at its lowest width rather than the clamped host booking,
  and on a Linux slice is additionally bounded by the host's hard cgroup memory ceiling if one is
  configured. The task's history
  reads the slice's `memory.peak` and `cpu.stat`, and the server counts the slice's CPU as the task's. When `CMD`
  exits the wrapper stops the user slice (and everything in it). If the wrapper disconnects
  uncleanly (for example `SIGKILL`), the server kills and stops that task's user slice immediately
  without waiting for a server restart; `nicely serve` also sweeps any stale slices whose wrapper is
  gone at server start, as does each task as it starts, for its own user (a server shared by
  several users can't stop their slices: see [ADR 0003](adr/0003-shared-server-host-config.md)). Without `busctl` the limits
  go on the scope (covering only the client's own declared memory, while `$NICELY_CONTAINER_ARGS`
  caps containers separately). `nicely` also hides the user D-Bus session bus from the
  command (`DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent`) so tools like Chromium cannot move
  themselves into a separate scope to escape limits. A top-level `nicely run` command also gets a
  slice, teardown and hidden session bus like these, but no CPU or memory limit (see
  [Jobserver leases](reference.md#jobserver-leases-nicely-run)). Past `MemoryMax`, the kernel OOM-kills inside
  the task and `nicely` prints why:

  ```text
  nicely: killed, exceeded memory grant 400 MB (cap 656 MB, peak 702 MB)
  ```

  An auto-started server also runs in its own systemd user scope so stopping the caller's terminal
  or service unit does not kill the server. Set `NICELY_CGROUP=0` to disable systemd scopes.
  With `NICELY_CGROUP=0` inside a separate PID namespace, a command can keep running after its
  wrapper is killed if the server has yet to read its process-group report.
  Without a systemd user manager (no `systemd-run`, or no user bus) a task still runs at its grant,
  without a scope, and warns once; with `NICELY_CGROUP=0` it doesn't warn. Either way it shows as
  `unscoped` in status and its record.

- **macOS (200 ms watchdog):** macOS offers no unprivileged kernel memory limit (`EPERM` on
  `memorystatus_control` / `coalition_create`), so the wrapper polls the task's process tree and
  process group every 200 ms using `phys_footprint` and kills the group if it exceeds the cap
  (`max(⌊1.5·grant⌋, grant + 256)` MB). Because the watchdog observes only the client's process tree
  and never containers inside the Docker VM, the watchdog cap always covers only the client's
  declared memory (`--mem` / `--mem-per-worker`; `--container-mem` alone does not add a client
  watchdog cap), while containers get their own `--memory` cap via `$NICELY_CONTAINER_ARGS`.

- **No OS priority demotion:** Priority classes (`interactive`, `gate`, `background`) act strictly
  in the server's queue. Governed tasks keep their caller's OS scheduling priority (`nice` / QoS) so
  governed work is never demoted below ungoverned processes.

- **Process group, signals, and controlling terminal:** `nicely` never demotes a foreground command
  into a background process group of its controlling terminal. It classifies the caller's terminal
  state into four cases:

  1. **No controlling terminal on stdio** (no controlling terminal, or none of fds 0, 1, 2 refers
     to the controlling terminal in the foreground—for example CI, `moon`, cron, systemd, or
     headless `</dev/null >log 2>&1`): `CMD` runs in its own process group (`setpgid(0, 0)`).
  2. **Caller already in a background process group** (`nicely … &`): `CMD` runs in its own process
     group without touching the terminal foreground.
  3. **Caller leads the controlling terminal's foreground** (`getpgrp() == getpid()`,
     `tcgetpgrp(/dev/tty) == getpgrp()`, and all three standard descriptors 0, 1, and 2 refer to
     that controlling terminal): `CMD` runs in its own process group and `nicely` transfers
     foreground ownership to `CMD`'s process group (masking `SIGTTOU`) before `exec`, restoring it
     on every exit path (including when the wrapper is signalled).
  4. **Caller is in the controlling terminal's foreground with at least one TTY standard descriptor,
     but cannot transfer foreground** (non-leader wrappers such as `bash -c`, `timeout N nicely …`,
     nested `nicely`, or `make -j`, or partially redirected/piped stdio such as `2>/dev/null`,
     `> out.log`, or `| tee`):
     `CMD` stays in the caller's foreground process group (no `setpgid(0, 0)`, and macOS verified
     handoff omits `POSIX_SPAWN_SETPGROUP`). `CMD` keeps foreground access for `tcsetattr`,
     `/dev/tty`, and stdin reads without stealing the terminal from siblings, `Ctrl-C` is delivered
     once by the kernel, and `Ctrl-Z` / `fg` stops and resumes the whole job together. In this
     shared-group mode, `nicely` never reports the caller's PGID to the server, walks only
     `CMD`'s `ppid` descendant tree for watchdog sampling and per-PID kills (never `killpg` of the
     caller's group), and skips re-forwarding kernel-generated `SIGINT`/`SIGQUIT`. **Cost:** on
     macOS and unsliced Linux (`NICELY_CGROUP=0`), in this one shared-foreground case: a
     double-forked orphan reparented to PID 1 escapes `ppid`-tree sampling and kill; when the
     command leader dies from an external signal, its children have already been reparented, so
     only the leader is signalled; and if the wrapper itself crashes, the server reclaims the grant
     but has no process group to stop, so `CMD` runs on ungoverned until it exits. On sliced Linux, the
     cgroup slice still accounts for and kills every process including orphans, and non-TTY CI,
     `moon`, background jobs, and direct foreground TTY runs all keep their own process group.

  In all cases, the wrapper forwards `SIGINT`, `SIGTERM`, `SIGHUP`, and `SIGQUIT` to `CMD` (its
  process group, or its `ppid` descendant tree in Case 4, skipping kernel-generated
  `SIGINT`/`SIGQUIT` there), always following forwarded `SIGTERM`/`SIGHUP` with `SIGCONT` so a
  stopped child wakes and terminates. If the command leader dies from an external cancellation
  signal, the wrapper signals surviving members with `SIGTERM` + `SIGCONT` before reaping
  (`waitid(WNOWAIT)`).

  `nicely` always waits with `waitid(WEXITED | WSTOPPED | WNOWAIT)`:
  - When foreground ownership was transferred (Case 3) and a job-control parent in the same session
    can resume the wrapper (`getsid(0) != getpid()`, `getsid(getppid()) == getsid(0)`, and
    `getpgid(getppid()) != getpgrp()`), job-control stops mirror to the parent
    (`tty.give_terminal_to_caller()`, `raise(SIGSTOP)`, and on `SIGCONT`
    `tty.give_terminal_to_child()` + `killpg(pgid, SIGCONT)`).
  - Without interactive job control, a `SIGTTIN` or `SIGTTOU` stop fails fast (prints a stderr
    diagnostic, sends `SIGTERM` + `SIGCONT` then `SIGKILL` after 500 ms, emits `DONE` and
    `STOPPED <SIG>`, releases the grant, and exits `149` / `150`).
  - Without interactive job control, an external `SIGSTOP` or `SIGTSTP` gets a fixed 30 s grace
    period: resuming with `SIGCONT` within 30 s continues normally; holding the stop longer than
    30 s terminates the command (`SIGTERM` + `SIGCONT`, then `SIGKILL` after 500 ms), releases the
    grant, and exits `128 + stop_sig` (`147`/`148` on Linux, `145`/`146` on macOS).

- **Signals and the terminal:** The wrapper passes the signals it receives on to `CMD`. When the
  wrapper is in a terminal's foreground but can't give the terminal to `CMD`'s own process group
  (it isn't its group's leader, as under a task runner or in a pipeline), `CMD` stays in the
  wrapper's foreground group. The terminal's `Ctrl-C` (`SIGINT`) and `Ctrl-\` (`SIGQUIT`) then
  reach `CMD` directly, and the wrapper doesn't pass them on a second time. To tell the terminal's
  signals from a targeted `kill`, Linux uses `SI_KERNEL`. macOS reports no such flag, so there a
  `SIGINT` or `SIGQUIT` counts as the terminal's when its sender is outside the wrapper's session
  while the wrapper's group holds the terminal's foreground. **macOS limit:** a deliberate
  `kill -INT` or `kill -QUIT` at such a wrapper from another session (another terminal window,
  another tmux session, ssh) is therefore taken as the terminal's and does not reach `CMD`. Send it
  to `CMD`'s pid, or from inside the wrapper's session. A `kill` from the wrapper's own session
  (its shell or task runner), and every other signal, is still passed on.

- **Crash recovery:** If a wrapper is killed (for example `SIGKILL`), the server detects the closed
  Unix socket, reclaims the CPU and memory grant, sends `SIGTERM` followed by `SIGCONT` to the
  task's process group (when one was reported, using race-free `pidfd_send_signal` on Linux 6.9+,
  or `ProcKey` start-time revalidation before `killpg` elsewhere), and on Linux kills and stops the
  task's slice (`nicely_<pid>.slice`) after validating the wrapper's `ProcKey` start time.
- **Pid namespaces (sandboxes):** A wrapper may run in a pid namespace of its own (bubblewrap, a
  pid namespace per shell) while the server runs on the host, so its own pid and its `PGID` report
  are another namespace's numbers. The server never uses them as given: it reads the wrapper's
  host pid from the socket (`SO_PEERCRED`), keeps a reported process group only when the kernel
  shows it led by the wrapper's own child (matched on `/proc/<pid>/status` `NSpid`), under that
  child's host pid and start time, and signals no group without a verified leader. When a wrapper
  exits before its `PGID` is read, the server requires the leader's reported start time and can
  match the leader only in its own PID namespace.
  The server sends the wrapper its host PID in the grant (`host_pid=`). The wrapper uses it to
  name `nicely_<pid>.slice` and `nicely-<pid>.scope`, so server-granted tasks in different PID
  namespaces get separate slices. Without a host PID in the grant, the wrapper uses its local PID.
  The task `pid` in `nicely status --json` comes from the server's socket peer.

## 2. History, learned limits, and peak charging

*(Internal mechanics below; for the task-author workflow on when to rely on history vs. declaring
memory or benching, see [Sizing Tasks](sizing.md).)*

After each run, the wrapper records a compact line under `$XDG_STATE_HOME/nicely/mem/` (keeping the
last 10 runs per task key) with workers, peak MB, wall duration, CPU time, peak 1-second CPU load
(`peak_mc`, in millicores), optional trailing markers (`killed`, `unmeasured`, or `client_only`),
and optional telemetry-only tokens (`cmb=<MB>`, `dmb=<MB>`, `dsh=<N>`, `danon=<MB>`), plus `cg=rootful-twin`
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
    also requires at least two distinct widths). The history file keeps the last such fit (a `fit`
    line), so once the narrow run ages out of the 10-run ring the task keeps that fit until a run
    in the ring peaks above it at its own width. A ring that spans `2×` again refits only from
    runs at least as wide: while the kept fit holds, a kept fit built from wider runs beats a
    narrower ring fit (a w29 fit outlasts a ring of w1 and w3 runs). Fixed-width undeclared tasks (`--cpus N`,
    `lo == hi`), rings with fewer than two distinct clean widths, and spans under `2×` with no kept
    fit all fall back to flat `max(peak) × 1.25`. Because the wire protocol and server evaluate a single integer line
    `F + p·w`, the undeclared fit anchors at `(W, max(flat, ceil(fit(W))))` (where `W` is the wider of
    the kept fit's widest width and the ring's widest clean width) with the steepest integer slope `p ≤ floor(p_fit)` that clears every
    active floor run at `w_r < W` (`w_r ≤ hi`). That honours per-run floors, keeps bookings at
    `w ≥ W` at or above the flat figure, and caps extrapolation past `W` at
    `max(flat, fit(W)) + p_fit·(w − W)`. When `p > 0` and `2·W < hi`, the wrapper also sends an
    additive booking ceiling (`mem_cap_mb = F + p·(2·W)`) so the slope continues only up to `2·W`
    and holds flat beyond `2·W`: the fit is trusted only when evidence spans `≥ 2×`, so it is
    extended by one more doubling, and beyond that the next wider run updates `W` (the kept fit's
    widest width counts even after its run leaves the ring). Auto-fitting a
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
    with `--container-mem`, the killed run's history floor is `2 × max(scope_peak, cap_mb(client_mem))`
    so container memory never moves into `CMD`'s memory.
  - **Failed runs (`failed`):** Excluded from the fit points. A run that exits nonzero or on a
    non-OOM signal counts as a memory floor only (and alone never lowers a declaration), and does
    not teach duration or CPU caps.
  - **Stopped-child teardowns (`stopped_sig`):** Not written to the history ring at all, so a
    command torn down after `SIGTTIN`, `SIGTTOU`, `SIGSTOP`, or `SIGTSTP` never enters the memory
    history ring, width fit, or duration estimate.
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
  - **Measured Docker memory** uses `docker_mb=` from labelled containers for separate
    bookings with [`--docker`](containers.md#measuring-running-containers). It also
    records the labelled peak as `docker_peak_mb` in `task` events, including on macOS.
  - **Container and daemon telemetry tokens (`cmb=`, `dmb=`, `dsh=`, `danon=`):** Optional trailing history
    tokens recorded for observation only (no sizing or admission decision reads them; omitted on
    macOS and when unavailable):
    - `cmb=<MB>` (mirrored as `container_peak_mb` in `task` events): whole-group peak minus `CMD`'s
      client scope `memory.peak` on a Linux task slice with declared container memory. Under
      rootless Docker, the whole-group peak is the user slice's `memory.peak`; under rootful Docker
      with the systemd cgroup driver, it is the run maximum of
      `max(own memory.current + twin memory.current, own memory.peak)`. Because the whole-group peak
      and client scope peak can occur at different moments, `cmb=` is an approximation rather than
      an exact container peak.
    - `dmb=<MB>`, `dsh=<N>`, and `danon=<MB>` (mirrored as `daemon_peak_mb`, `daemon_anon_peak_mb`,
      `daemon_shared`, `daemon_base_mb`, and `daemon_anon_base_mb` in `task` events): on Linux,
      `nicely serve` reads `memory.stat` `anon` across `daemon_cgroups` (defaulting to rootless
      then system `docker.service`) every second when readable, and also samples `memory.current`
      while at least one `--unmeasured` task is running. `dmb=` is the maximum positive
      `memory.current` delta over the task's window, `danon=` is the maximum positive
      non-reclaimable `anon` delta, and `dsh=` is the maximum number of concurrent `--unmeasured`
      tasks during that window (`1` = single-task attribution, `> 1` = upper bound). Telemetry-only
      (`dmb=` is not a sizing signal; see
      [Governing Containers](containers.md#what-is-not-covered-and-known-gaps)).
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

### Fractional peak CPU charging (`v1_peak`)

The server pool tracks **millicores** (`1000 mc = 1 core`) while `--cpus` still
grants whole worker counts (`{cpus}`):

- Under **`--charge-rule peak`** (default, recorded as `v1_peak`), a task with a learned 1-second
  peak (`peak_mc`) is charged `clamp(ceil_50(peak_mc), 50, width * 1000)` against the pool instead
  of `width * 1000`. Tasks without history fall back to whole-width charging (`width * 1000`).
- **Burst ratchet and windowed decay:** While a task runs, if a 1-second machine sample sees its
  tree using more CPU than its current charge, the server ratchets `charge_mc` upward immediately
  (up to `width * 1000`) and books any overshoot over `pool_mc` as debt that is repaid before
  admitting new work. Once a measured task has run for at least 30 seconds, the server allows
  `charge_mc` to decay down toward
  `min(max(ceil_50(rolling_30s_peak × 1.25), 250 mc, lent × 1000), width * 1000)`, where `lent` is the
  whole cores the task has lent to nested legacy child tasks,
  and repays any cleared debt, reclaiming stranded CPU slots from long I/O-bound jobs while keeping
  upward burst ratchets immediate. `--unmeasured` tasks keep their stand-in CPU booking for the
  entire run.
- Under **`--charge-rule whole`** (`v0_whole`), every granted worker always charges `1000 mc`,
  matching v0.5.0 accounting.

## 3. Scheduling policies

Leaf tasks (`nicely [flags] -- CMD`) and top-level jobserver leases (`nicely run -n N -- CMD`) share
one unified priority queue and one conserved millicore pool.

A top-level lease declared with `--mem` and `--mem-per-worker` also books host memory. The lease
books from the same budget as leaf tasks. A lease holding `n` tokens books
`mem + mem-per-worker × n`. Admission gives a lease only as many tokens as both CPUs and memory
allow. Growth adds a token only when that token's memory fits the free budget and the OS's
available memory. Under EASY, the token's memory must also fit what the head's reservation leaves.
The memory-pressure backstop stops lease growth as the backstop stops any new grant. CPU demand
still drives reclaim. A reclaimed token releases its memory. The server does not take tokens back
from a lease to free memory. A task that needs that memory waits until the lease shrinks or ends.

| Mode | Recommended for | Behavior |
|---|---|---|
| `--sched group` | **Default** (recommended for multi-agent / multi-run machines) | Priority classes + oldest run first + arrival order within a run + EASY backfilling + learned width caps. |
| `--sched easy` | Single-stream workloads without run grouping | Priority classes + arrival order + EASY backfilling + learned width caps. |
| `--sched fifo` | Simplest strict-FIFO behavior (opt-in) | Priority classes + strict arrival order; stops at the first task that cannot fit; shares free capacity across queued tasks behind it. |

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
3. Only the single head holds a reservation. Running tasks with no duration history count as
   finishing one at a time in arrival order (blocking on-time backfill). A running task that has
   overrun its duration estimate also finishes one at a time, projected at a bounded 10 s overrun
   horizon (`now + 10 s`)—unless any overrunning task has already sent `DONE` or was itself
   backfilled while the head was queued—so short tasks behind the head can still backfill on time
   without delaying the head by more than 10 s when the overrunning task ends.

### When waiting cannot help the head

In all three scheduling modes (`fifo`, `easy`, and `group`), a head entry blocks the queue behind it
(stopping FIFO admission, holding an EASY/group reservation, or disabling backfill and lease growth)
only when waiting for running `nicely` work to end could actually make the head fit:

- For host memory, the server computes the drained ceiling
  `min(mem_budget − lease bookings, mem_avail + releasable)`. `releasable` is the conservative
  upper bound on host memory that running, cancelling, and recently exited `nicely` tasks hold. A
  recently exited task is one the server has not sampled since the task exited. Each task counts
  `max(grant, sampled RSS, reported peak) + host container memory`. A `nicely run` lease has no
  expected end. The memory a lease books therefore stays booked. Work that fits now passes a head
  that waits on lease-held memory. That head can wait for the lease's whole life.
- The server also checks CPU and container VM memory at their drained ceilings. The drained CPU
  ceiling is the whole `pool`. The drained container VM reservation is `0`.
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
  - macOS and uncapped Linux hosts always run an oversize task alone and never refuse that task,
    unless [`--refuse-oversize-vm`](reference.md#server-nicely-serve) refuses a VM-oversize one.
    A `nicely run` lease whose first token's memory exceeds the budget still exits `69` on any host.
- **Version skew:** The extra `GRANT` fields (`alone`, `asked_client_mb`, `mem_ceiling_mb`) are
  additive `key=value` tokens that older wrappers ignore. If an older wrapper receives
  `ERR unavailable <message>` from a newer server, it hits its existing refusal path (prints
  `nicely: refused: ...` and exits `70`) instead of hanging; compatible wrappers also hand off to
  the running server's binary when available.

### Runs and priority classes

- **Runs (`--sched group`):** Every `moon run` (or shared `NICELY_GROUP`) forms a run. Runs finish
  in arrival order (oldest run first) so a second agent's small lint jobs do not stretch the first
  agent's check. Within a run, tasks start in arrival order.
- **Arrival order:** Within a class, the queue (and, under `--sched group`, each run) is ordered by
  arrival time, ties broken by arrival sequence. A task that queued on a server this one replaced
  keeps its original arrival (see [Server restarts](#server-restarts)), which precedes every task
  that arrived after the restart.
- **Priority classes:** `interactive` > `gate` > `background`. An `interactive` task can draw on
  `--reserve` credit above the pool to start promptly.

## 4. Machine backstops

- **CPU feedback (`--feedback`, on by default; `--no-feedback` disables it):** Measures machine-wide CPU usage outside governed tasks' process
  trees and shrinks the governed pool to `nominal - competing`, never below half the nominal cores
  (`max(pool / 2, 1)`). Competing outside load feeds the controller only when machine busy
  cores, less macOS background/maintenance QoS (`cores_yielding`), reach at least 75% of
  `cpus_nominal` or Linux CPU PSI (`some avg10`) reaches at least 10%; otherwise the controller
  is fed `0` so idle-ish hosts do not shrink the pool.
  Changes require hysteresis (`band = 2`, `shrink_dwell = 5` samples, `grow_dwell = 15` samples,
  EMA smoothing) so short spikes do not flap the pool.
  - **`--queue-aware-growth`:** The opt-in rule can also add one core when the smoothed target
    is one or two cores above the pool for ten consecutive eligible samples. Each sample needs
    outside CPU headroom, no memory pressure, and a waiting task that fits with the extra core.
  - **`--unmeasured` bookings:** Active `--unmeasured` tasks already book their CPU share against
    the pool while their daemon work runs outside governed cgroups and appears in `cores_outside`.
    To avoid double-counting that work, CPU feedback subtracts each running `--unmeasured` task's
    booked CPUs (minus the thin wrapper's own measured CPU already included in `cores_ours`) from
    `competing`. Daemon CPU within booked cores leaves `cpus_pool` unchanged, while daemon bursts
    above booked cores still feed `competing` and shrink `cpus_pool`; raw `cores_outside` and
    `cpus_outside` telemetry remain unchanged. Each `sample` event logs the credit as
    `unmeasured_credit`.
    The utilization/PSI gate above reads busy cores before this credit, so daemon work inside
    booked cores still counts toward opening the gate; the credit only lowers what is fed once
    the gate is open.
  - **macOS background QoS:** Processes owned by your user running at background or maintenance QoS
    (Spotlight, Time Machine, Photos analysis) are classified as `yielding` and do **not** shrink
    the governed pool. Root daemons and short-lived processes that exit between samples still count
    as competing.
  - **Linux:** All outside CPU counts as competing (`nice` still takes a CPU share), minus any
    active `--unmeasured` offset above.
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
  Declared container memory composes as `C(w) = Cfix + Cpw·w` at width `w` (acting as a floor across
  `1..=hi`). On **Linux**, containers share host RAM so host admission books `client(w) + C(w)`
  (with slice `MemoryMax = cap_mb(client(w) + cmem_host)`). On **macOS**, containers run inside a
  Docker VM whose memory already lowers OS `mem_avail`: container memory never books against the
  host budget (`cmem_host = 0`) and instead books `C(w)` against a lazily probed Docker VM budget
  (`⌊75% × V⌋`), while the default host budget temporarily switches from `75% × physical_RAM` to
  `⌊75% × (physical_RAM − V)⌋` while container-memory tasks are booked (returning to `75%` when none
  are active). Oversize VM bookings follow the unified
  [run-alone rule](#oversize-jobs-running-alone-grace-draining-and-ceiling-refusal). For full probe
  resilience, VM lifecycle, and platform enforcement details, see
  [Governing Containers](containers.md#lazy-docker-vm-probe-and-vm-budget-macos).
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
  jobserver FIFO capped at `min(N, NICELY_CPUS)` without contacting the server. That nested
  `nicely run` ignores its `--mem` and `--mem-per-worker`. The task's grant already holds that
  memory.
- **Server-tracked nested leases:** A `nicely run` inside another `nicely run` lease (or a legacy
  client) is tracked by the server's token-ownership tree using `(pid, start_time)` process keys so
  the child immediately borrows the parent's implicit slot (1 token, zero extra pool charge) and can
  transfer spare explicit tokens from the parent's FIFO without deadlocking even on a 1-core pool.
  A parent must belong to the same user (the connections' `SO_PEERCRED` uid): a `nicely run`
  under another user's task or lease is a top-level lease of its own. A nested lease books no memory
  of its own. The root's `--mem`/`--mem-per-worker` covers the nested lease. A nested lease that
  outlives its parent is promoted to a root and still books nothing. The budget then under-counts
  while that lease runs. That case is rare.

## 6. The pure-step engine and offline replay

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

### Server restarts

A supervisor restart or an upgrade replaces the server. What survives so far:

- **Queued tasks keep their place.** A wrapper still waiting when its server goes away asks the
  replacement (up to 3 times) with `arrived_ms=<epoch ms>`, the time it first asked. If the
  replacement is another binary, the wrapper hands off to it and passes the time on in
  `NICELY_REQUEUE`. The new server honours the value only when it is earlier than its own start
  and at most 24 hours before it; otherwise the task queues as a new arrival. A forged value (any
  same-user process can send one) can therefore move a task ahead of every task queued since the
  server started, within its own class; under `--sched group` it lowers the whole run's key, so
  the run's other members move with it.
  The task's `task` record then carries the original `arrival_ms`, a `wait_ms` counted from it
  (the outage included), and `reattached: true`.
- **Older servers** ignore `arrived_ms=`, so a re-asking task joins their queue at the back, as
  before.
- **Not yet preserved:** grants of tasks already running (their bookings and completion records),
  and `nicely run` jobserver leases (`REQ` tokens, [#169](https://github.com/supertest-ai/nicely/issues/169)). A restart while tasks run can still over-admit
  until they finish; restart at an idle gap. To upgrade a supervised server,
  [`nicely retire --when-idle`](reference.md#nicely-retire---when-idle) waits for that gap: the
  server leaves on the event that makes it idle.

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
- **Scaling knees are declared on `--cpus`, not auto-capped by contention.** History caps a task at
  its observed 1-second peak + 25% (missing sub-second bursts, and on macOS unscoped processes that
  exit unreaped leave the sum). To measure a task's scaling knee, run `nicely bench` (see
  [Sizing Tasks — When to run `nicely bench`](sizing.md#4-when-to-run-nicely-bench-and-picking-cpu-knees))
  or Query 1 in [docs/analysis.md](analysis.md#1-the-knee-per-task-width-against-duration) from
  natural width variation.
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
