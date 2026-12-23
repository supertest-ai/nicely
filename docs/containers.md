# Governing Containers

This guide describes how `nicely` books, enforces, and cleans up container workloads across Linux
and macOS, what a client repository must wire into its own commands and test harnesses, what each
platform enforces, what stays outside `nicely`'s scope, and how to size container task lines.

- Looking for the step-by-step sizing workflow across all tasks? See [Sizing Tasks](sizing.md).
- Looking for full CLI flags and environment variables? See [CLI, Config & Environment Reference](reference.md).
- Want scheduler, history, and backstop internals? See [How nicely Works](how-it-works.md).
- Want the rationale behind the current model, past approaches, and open proposals? See [Container Governing: Design History and Trade-offs](container-design-history.md).
- Auditing peaks and wait reasons from `events-YYYY-MM.jsonl`? See [Telemetry & Replay](analysis.md).

## Measuring running containers

Use `--docker` on the outermost container task. Give native and container
implementations distinct history keys. Keep the worker count elastic.

```sh
nicely --docker --cpus 1..4 --key api:integration -- sh -c '
  docker run --rm $NICELY_CONTAINER_ARGS my-test-image --workers "$NICELY_CPUS"
'
```

The wrapper uses the current Docker context or `DOCKER_HOST` to find a local
Unix socket (Engine API 1.44). Use the same local engine for the command and
the server's VM probe. Governing off skips Docker entirely. With governing on,
an unavailable Engine or missing matching VM grant exits 69. Nested tasks
share the outer label and sampler. Putting the flag only on a child cannot
activate a sampler in its parent. The flag conflicts with `--unmeasured`.

Forward `nicely.task=$NICELY_TASK_ID` on **every** create, including test
helpers and Compose services. Keep `NICELY_CGROUP_PARENT` where available.
The wrapper polls labelled containers every 200 ms plus request time. Linux
reads the cgroup if the inspected PID belongs to that container. Otherwise
the wrapper uses Engine stats, including for Colima. The largest simultaneous
sum of current memory and the largest individual kernel peak both set floors
under `container_peak_mb`. The task's `cpu_ms` and `peak_mc` include CPU
outside its slices. In-slice work already counts. The server's live process
sampler still sees only local processes and cgroups.

- **Linux without container floors** learns the combined host peak, including
  labelled containers outside the slice. With floors, the client scope or
  process tree and labelled containers are sized separately.
- **macOS with Colima** keeps the event's `peak_mb` and client learning
  host-only. With neither container history nor floors, the first run uses
  minimum width and reserves 75% of the Engine's `MemTotal` on the VM.
  Host tasks can still run. This reservation is not a guest memory limit.
- **Separate container bookings** apply 25% headroom to measured
  `docker_mb=` history using the same width fit as client memory. Explicit
  container declarations remain floors. Without a container declaration,
  `--docker` does not copy a client cap onto each container. A Linux slice
  with a declared client limit still caps the entire slice.

A container can start and finish between polls. Current-only stats miss
short spikes and the last CPU increment before removal. Missing samples
produce no `docker_mb=` evidence. Keep test harness cleanup and check for
missing labels if the wrapper warns. Colima does not expose guest cgroup
files, and image builds remain outside this feature. See
[ADR 0004](adr/0004-docker-container-accounting.md).

## What nicely handles

### Admission, width choice, and placeholders

A wrapped command asks the shared per-user server for a CPU width `w` and memory booking before
starting:

- **Width selection:** A range (`--cpus A..B`, `A..`, or `A..all`) is work-conserving and starts at
  the widest width `w` that fits free CPUs, host memory, any active macOS Docker VM container
  budget, and the task's learned CPU cap. A single width (`--cpus N`) waits for all `N` cores
  unless the pool is smaller than `N`.
- **Placeholders and environment:** `nicely` substitutes `{cpus}`, `{workers}`, and `{mem}` in
  `CMD` and exports `NICELY_CPUS`, `NICELY_WORKERS`, and `NICELY_MEM_MB` on both governed and
  ungoverned paths. `{mem}` and `NICELY_MEM_MB` hold `CMD`'s own client memory grant (`client(w)`),
  never container memory, so a test runner sizing its own heap from `{mem}` does not grow because
  containers were declared.

### Container memory declarations (`--container-mem`, `--container-mem-per-worker`)

A task can declare a floor for container memory (client `--mem` / `--mem-per-worker`
is optional — history learns `client_only` client memory, including undeclared ranged auto-fit —
unless you need a run-one client floor under Linux slice `MemoryMax`):

- `--container-mem SIZE` (`Cfix`, requires server ≥ `0.8.14`) sets fixed container memory.
- `--container-mem-per-worker SIZE` (`Cpw`, requires server ≥ `0.8.21`) sets per-worker container
  memory.

Either flag may be given alone. At candidate or granted width `w`, container memory is:

```text
C(w) = Cfix + Cpw · w
```

- **Linux (shared host kernel):** Host booking is `client(w) + C(w)`.
- **macOS (Docker VM):** Host booking is `client(w)` only; `C(w)` books against the VM budget when
  a Docker VM is reachable. The default host `--mem-budget` stays at `75%` of host RAM when no
  container-memory task is booked and switches to `⌊75% × (host_RAM − V)⌋` while at least one
  container-memory task is booked against an active VM of size `V` (see
  [macOS VM budget](#lazy-docker-vm-probe-and-vm-budget-macos); an explicit `--mem-budget` stays
  fixed). When the VM is down or cold, only `client(w)` is booked on the host.

`C(w)` acts as a floor at every width `1..=hi`:

- **Normal grants:** Width `w` narrows until the host booking (`client(w) + C(w)` on Linux,
  `client(w)` on macOS) fits host memory and (on a macOS Docker VM host) `C(w)` fits the VM budget.
- **Clamped grants:** When a shrunk pool forces `w < cpus_min`, memory stays at the effective
  memory width `w_mem = max(w, min(cpus_min, nominal [+ reserve in FIFO]))`, keeping `C(w_mem)`
  booked.
- **No-server fallback:** When governing is on but no server is reachable, the fallback grant books
  `C(off_cpus)`.
- **Nested wrappers:** A parent wrapper that declares container memory meters its children's
  declared container memory separately against its own granted container booking (`cmem_host_mb` on
  Linux, `cmem_vm_mb` on macOS),
  narrowing per-worker children or serializing concurrent children that would exceed it (a single
  child asking for more than the parent's whole container booking runs unmetered with a warning). A
  parent that declares no container memory leaves children's container memory unmetered.

### History sizing and `client_only` marks

After each run, the wrapper appends one line to `$XDG_STATE_HOME/nicely/mem/<key>-<hash>` (keeping
the last 10 runs). For tasks declaring `--mem-per-worker` with clean runs (`>= 400 ms`) at two or
more distinct widths — and for undeclared ranged tasks (`hi > lo`, `≥ 0.9.2`, including client
memory when `--container-mem*` is declared without `--mem*`) once clean runs span `≥ 2×` in width
(capped at `2·W` when `p > 0` and `2·W < hi`) — `nicely` fits a non-decreasing upper-envelope line
`F + p·w` with 25% headroom (`1.25×`) and never lowers bookings below any declared floor (see
[Sizing Tasks](sizing.md#2-how-history-and-auto-fit-learn) and
[Memory learning](how-it-works.md#memory-learning)).

When a task declares container memory (`Cfix > 0` or `Cpw > 0`), `nicely` keeps container memory
separate from `CMD`'s learned client memory:

- On a Linux task slice, the wrapper records `CMD`'s own scope peak (`nicely-<pid>.scope`) in
  history with a trailing `client_only` token and appends the approximate telemetry-only `cmb=<MB>`
  token (see [Memory learning](how-it-works.md#memory-learning)). The server's `events-YYYY-MM.jsonl`
  `task` record keeps the full slice `peak_mb` (client plus containers) alongside `container_peak_mb`.
  If the slice is OOM-killed, history floors the killed run at `2 × max(scope_peak, cap_mb(client_mem))`
  so container memory does not inflate future client bookings.
- Without a Linux task slice (macOS, or Linux without a slice), the wrapper's process-tree peak is
  already client-only and is marked `client_only`.
- Memory fitting, floors, and OOM-kill settlement read only history entries with the same
  `client_only` mark as the request. Requests with container memory ignore unmarked
  (container-inclusive) entries; requests without container memory ignore `client_only` entries.
  Duration and CPU-peak learning use all measured runs regardless of `client_only`.

### Linux task group and teardown

On Linux, when `systemd-run` and `busctl` are on `PATH`, the systemd user bus is reachable,
`NICELY_CGROUP` is not `0`, and the wrapper is top-level (not nested), `nicely` creates a transient systemd user slice
`nicely_<wrapper_pid>.slice` and launches `CMD` in `nicely-<wrapper_pid>.scope` inside that slice
(`<wrapper_pid>` comes from the server's host-PID grant, including for wrappers in a sandbox's PID
namespace. If the grant lacks a host PID, the wrapper uses its local PID).
The slice limits and teardown below apply to `CMD` and—under **rootless Docker with the systemd
cgroup driver**—to containers placed in it via `$NICELY_CONTAINER_ARGS` / `NICELY_CGROUP_PARENT`.
Under **rootful Docker** (`≥ 0.9.3`), containers run in a root-level system slice of the same name
that `nicely` measures for memory and CPU but cannot limit or stop (see
[Enforcement by platform](#enforcement-by-platform)):

- **CPU limit:** `CPUQuota = cpus * 100%` (`CPUQuotaPerSecUSec = cpus * 1_000_000`) on the slice,
  unless `NICELY_CPU_LIMIT=none`. `nicely` does not set `CPUWeight`.
- **Memory limit:** `MemoryMax = cap_mb(host_grant)` and `MemorySwapMax = 0`, where
  `cap_mb(m) = max(⌊1.5·m⌋, m + 256)` (MB), bounded by any Linux ancestor cgroup `memory.max`
  ceiling. On a task slice, `MemoryMax` is set whenever **any** memory flag is declared (`--mem`,
  `--mem-per-worker`, `--container-mem`, or `--container-mem-per-worker`). When none of those four
  flags are passed, `MemoryMax` and `MemorySwapMax` are omitted; history sizes the booking
  charge without adding a kernel kill limit.
- **Session bus isolation:** `nicely` sets `DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent` for
  `CMD` so tools such as Chromium cannot move themselves into an outside systemd scope.
- **Scope-only fallback:** If `busctl` is unavailable (or slice creation fails), `nicely` places
  `CPUQuota` and `MemoryMax` directly on `nicely-<wrapper_pid>.scope` under `app.slice`. In that
  fallback, the scope's `MemoryMax` covers only client memory (`--mem` / `--mem-per-worker`), and
  `$NICELY_CONTAINER_ARGS` falls back to per-container `--memory` flags.

Teardown behavior for processes and containers:

- **Normal `CMD` exit (or `SIGINT`/`SIGTERM`/`SIGHUP`/`SIGQUIT`):** The wrapper forwards signals to `CMD`'s
  process group, reads final slice `cpu.stat`, `memory.peak`, and `memory.events`, writes `1` to
  `<slice>/cgroup.kill` (Linux 5.14+, immediately killing processes and containers that ignore
  `SIGTERM` instead of waiting out systemd's 90 s stop timeout), and runs
  `systemctl --user stop nicely_<pid>.slice`.
- **Wrapper `SIGKILL` (unclean disconnect without `DONE`):** The server detects the closed socket,
  reclaims the CPU and memory grant, sends `SIGTERM` to `CMD`'s registered process group
  (`pidfd_send_signal` on Linux 6.9+, or `ProcKey`-revalidated `killpg` elsewhere), and on Linux
  immediately runs `reap_task_slice`: after validating the wrapper's `ProcKey` start time and the
  slice directory's `(dev, ino)` against PID reuse, it writes `1` to `cgroup.kill` and runs
  `systemctl --user stop nicely_<pid>.slice`.
- **Server restart:** On Linux startup, `nicely serve` spawns `sweep_stale_slices()` to kill and
  stop any `nicely_<pid>.slice` whose wrapper is gone. A slice with a lock file in
  `/run/user/<uid>/nicely/` is gone only if the sweep can take that lock, and it holds the lock
  until the slice is stopped; this works from any pid namespace. A slice with no lock file (a wrapper
  before 0.11) is gone only if its pid is no `nicely` process and every process in it is visible:
  it is left alone if any `cgroup.procs` in its tree can't be read or lists `0` (a process in
  another pid namespace, such as a host wrapper seen from a sandboxed server). Tasks that were queued when the
  server stopped retry against the replacement server up to 3 times. Tasks already running continue
  uncounted until they exit, and their wrappers tear down their slices on exit.

### Container environment variables (`NICELY_CONTAINER_ARGS`, `NICELY_CGROUP_PARENT`)

| Platform / state | `NICELY_CONTAINER_ARGS` | `NICELY_CGROUP_PARENT` |
|---|---|---|
| Linux, governed, top-level, sliced | `--cgroup-parent=nicely_<pid>.slice --label=nicely.task=<id>` | `nicely_<pid>.slice` |
| macOS, or Linux without slice, governed, memory declared | `--memory=<cap>m --memory-swap=<cap>m --label=nicely.task=<id>` | unset |
| macOS, or Linux without slice, governed, no memory declared | `--label=nicely.task=<id>` | unset |
| Governing off (`NICELY=0`), or governed with no reachable server | unset | unset (`NICELY_CGROUP_PARENT` is exported on Linux no-server fallback if a slice started) |
| Nested governed task (`NICELY_PARENT` set) | inherited from parent | inherited from parent |

Notes on `NICELY_CONTAINER_ARGS`:

- In the non-sliced `--memory` form, `<cap>` is `cap_mb(C(w))` when `--container-mem` or
  `--container-mem-per-worker` was declared (using lowest-width asked `C(w)` when running alone),
  or `cap_mb(asked_client)` when only `--mem` / `--mem-per-worker` was declared, bounded by any
  Linux cgroup ceiling.
- The sliced form **measures and limits** containers under rootless Docker with the systemd cgroup
  driver (shared `CPUQuota`, `MemoryMax`, and teardown). Under **rootful** Docker it **measures but
  cannot limit or stop** them (see [Enforcement by platform](#enforcement-by-platform)). Set
  `NICELY_CGROUP=0` on such hosts if you prefer per-container `--memory` caps instead.
- No form emits `--cpus`: `dockerd` rejects a `--cpus` value above its VM's CPU count, which the
  wrapper does not see.
- `NICELY_CGROUP_PARENT` (sliced Linux) and `NICELY_TASK_ID` (all governed tasks; see
  [CLI, Config & Environment Reference](reference.md#task-wrapper-nicely-flags----cmd) for the
  `nicely.task` ID) are exported alongside `NICELY_CONTAINER_ARGS` so Docker API callers (such as
  testcontainers) do not have to parse CLI flags.
- `--cgroup-parent` and `NICELY_CGROUP_PARENT` apply to `docker run` / `docker create` containers
  only — they do **not** place `docker build` / BuildKit steps inside `nicely_<pid>.slice` (the
  embedded BuildKit builder on rootless Docker + systemd cgroup v2 ignores
  `docker build --cgroup-parent=$NICELY_CGROUP_PARENT`; see
  [What is not covered and known gaps](#what-is-not-covered-and-known-gaps)).

### Lazy Docker VM probe and VM budget (macOS)

On macOS, `nicely serve` starts with container VM probing dormant: it does not run `docker info` at
startup and omits `container_budget_mb`, `container_reserved_mb`, and `container_vm_mem_mb` from
status and event records until the first `WANT` with container memory (`cmem > 0` or `cmem_pw > 0`)
arrives.

- **Probe command:** Runs `docker info --format '{{.MemTotal}} {{.OSType}}'` on the sampler thread
  (never blocking the scheduling loop) with a 5-second timeout that kills the probe's process group
  on expiry, accepting `<bytes> linux` (`>= 1 MB`).
- **VM budget and on-demand host budget:** While a VM of size `V` (`MemTotal`) is active, the VM
  budget is `⌊75% × V⌋` (leaving `25%` for `dockerd`, the VM kernel, and page cache), and
  container-memory tasks book `client(w)` on the host and `C(w)` on the VM budget only. When no
  container-memory task is booked (`cmem_vm = 0`), the default host `--mem-budget` stays at `75%` of
  host RAM (any live VM RSS still lowers OS `mem_avail`, so idle dynamic VMs such as OrbStack or
  Docker Desktop with Resource Saver cost no host budget). While at least one
  container-memory task is booked (`cmem_vm > 0`), the default host budget switches to
  `⌊75% × (host_RAM − V)⌋` (reaching `0` only when `V ≥ host_RAM`), and returns to `75% × host_RAM`
  once the last container-memory task is released. Any overshoot of already-running host tasks at
  the switch is tracked as host memory debt (pausing new host memory grants until completions repay
  it). An explicit `--mem-budget` (CLI or `config.toml` `serve` args) stays as declared; the server
  logs one warning if `V ≥` that budget.
- **Refresh, resilience, and VM lifecycle:** Refreshes every 60 seconds once active. A refresh
  timeout preserves the last good reading so a busy VM never disables gating. Fast failures
  (non-zero exit, missing `docker`, unparseable output, or non-Linux `OSType`) switch the VM budget
  off after 3 consecutive failed refreshes. When the VM is down or cold, the host budget stays at
  the full default (`75% × host_RAM`), the VM budget is omitted, and container-memory tasks book
  only `client(w)` on the host (`cmem_host = 0`, `cmem_vm = 0`). If the VM starts, stops, or
  resizes while the server is running, the VM budget updates live on the next probe/refresh; while
  container-memory tasks are booked, the default host budget updates with it.

### Linux ancestor cgroup ceiling, oversize run-alone, and exit codes

- **Linux ancestor cgroup ceiling:** `nicely serve` detects the tightest ancestor cgroup v2
  `memory.max` ceiling, derives the default `--mem-budget` from `75%` of `min(physical RAM,
  ceiling)`, bounds hard caps (slice `MemoryMax`, scope/watchdog, and non-sliced
  `NICELY_CONTAINER_ARGS --memory`) by that ceiling, and refuses impossible tasks immediately with
  exit `69`. See
  [Machine backstops](how-it-works.md#4-machine-backstops).
- **Oversize run-alone:** Tasks whose lowest-width booking exceeds `mem_budget_mb` or the macOS
  Docker VM budget wait non-blocking for `alone_grace_s` (default `600` s; configured via
  `--alone-grace`, `NICELY_ALONE_GRACE_S`, or `alone_grace_s` in `config.toml`), then drain the
  machine and run alone at their lowest width with caps computed from what they asked for. See
  [Oversize jobs](how-it-works.md#oversize-jobs-running-alone-grace-draining-and-ceiling-refusal).
- **Refusing impossible VM requests (opt-in):** Start the server with `nicely serve
  --refuse-oversize-vm` to have a task exit `69` at once when even its lowest-width container
  booking exceeds the Docker VM budget, instead of draining the machine to run alone. A range that
  fits at a smaller width still narrows.
- **Relevant exit codes:** `69` (lowest-width host booking exceeds Linux hard cgroup ceiling, or
  with `--refuse-oversize-vm` the container booking exceeds the VM budget), `70`
  (server refusal or unreachable), and `76` (running server predates a requested flag and cannot
  safely be retired — see
  [flag minimum versions](troubleshooting.md#how-a-wrapper-handles-version-differences) and
  [Exit codes](reference.md#exit-codes)).

### `--unmeasured` and `nicely bench`

- **`--unmeasured`:** Use only for daemon-only work (`docker build` / BuildKit) or containers
  without `--container-mem*` whose real work runs unmeasured outside a Linux slice. Do **not** add
  `--unmeasured` to ranged `--container-mem*` tasks: `--unmeasured` forces the top of `--cpus`
  (disabling elastic narrowing) and skips all client memory and CPU history. Hard limits still apply
  to `CMD` when memory is declared (see
  [Floors, hard caps, and `--unmeasured`](sizing.md#floors-hard-caps-and---unmeasured)). On Linux,
  daemon cgroup telemetry deltas (`daemon_anon_peak_mb`, `daemon_anon_base_mb`, `daemon_peak_mb`,
  `daemon_shared`, `daemon_base_mb`, sampled from `daemon_cgroups` or default `docker.service`) are
  observation-only and not a sizing signal (see
  [What is not covered and known gaps](#what-is-not-covered-and-known-gaps)).
- **`nicely bench`:** Does not accept `--container-mem*`; see
  [Sizing Tasks — Container caveat](sizing.md#container-caveat) and
  [`nicely bench`](reference.md#sizing-tasks-nicely-bench).

## Client integration checklist

### 1. Pass `$NICELY_CONTAINER_ARGS` on every `docker run` / `docker create`

Pass `$NICELY_CONTAINER_ARGS` unquoted so its space-separated `--flag=value` arguments expand to
individual flags (and to nothing when governing is off):

```sh
nicely --cpus 1..4 --container-mem 512M --container-mem-per-worker 512M \
  --key api:integration -- sh -c '
    docker run --rm $NICELY_CONTAINER_ARGS my-test-image --workers "$NICELY_CPUS"
  '
```

`nicely` does not export a dedicated `docker compose` flag variable. For Compose stacks, forward
`NICELY_CGROUP_PARENT` on Linux and declare container memory on the wrapping `nicely` line:

```yaml
services:
  app:
    image: my-app:test
    cgroup_parent: "${NICELY_CGROUP_PARENT:-}"
    labels:
      nicely.task: "${NICELY_TASK_ID:-}"
```

### 2. Forward the task slice from test harnesses (testcontainers)

Code that talks to the Docker API directly (such as testcontainers) cannot shell-split
`$NICELY_CONTAINER_ARGS`. Read `NICELY_CGROUP_PARENT` and set `HostConfig.CgroupParent` when it is
non-empty. With `--docker`, also forward `NICELY_TASK_ID` as the `nicely.task` label.

With testcontainers-go, set it through `HostConfigModifier`:

```go
req := testcontainers.ContainerRequest{
    Labels: map[string]string{"nicely.task": os.Getenv("NICELY_TASK_ID")},
	Image: "my-test-image",
	HostConfigModifier: func(hc *container.HostConfig) {
		if p := os.Getenv("NICELY_CGROUP_PARENT"); p != "" {
			hc.CgroupParent = p
		}
	},
}
```

Other clients use their equivalent hook: `withCreateContainerCmdModifier` in testcontainers-java,
or `HostConfig: { CgroupParent }` in a direct dockerode `createContainer` call.

### 3. Forward `{cpus}` into the container command as its worker count

`nicely` never passes `--cpus` in `NICELY_CONTAINER_ARGS`, and macOS enforces no CPU cap inside
the VM. Pass `{cpus}` (or `NICELY_CPUS`) into the container's test runner or worker flag so
narrowed grants actually spawn fewer workers:

```sh
nicely --cpus 1..6 --container-mem 1G --container-mem-per-worker 750M \
  --key web:e2e -- sh -c '
    docker run --rm $NICELY_CONTAINER_ARGS -e WORKERS={cpus} my-e2e-image \
      playwright test --workers={cpus}
  '
```

### 4. Wrap only the leaf task that does the work

Put `nicely` on the leaf command that actually runs tests or containers, never on an orchestrator
or dispatcher (`moon run`, `mise run`, `npm run` calling sub-tasks). Wrapping a dispatcher causes
inner governed tasks to subdivide the outer grant instead of drawing independently from the pool:

```yaml
# Good: unwrapped dispatcher, wrapped leaf
tasks:
  check:
    deps: [e2e]
  e2e:
    command: nicely --cpus 1..6 --container-mem 1G --container-mem-per-worker 750M -- ./scripts/run-e2e.sh {cpus}
```

### 5. Use one leaf per implementation for native and container paths

When a task can run either natively (no containers) or in containers, split it into two wrapped
leaves behind an unwrapped dispatcher so neither path inherits the other's container-memory flags:

```yaml
tasks:
  test-native:
    command: nicely --cpus 1..8 -- pytest -n {cpus}
  test-container:
    command: nicely --cpus 1..4 --container-mem 1G --container-mem-per-worker 500M -- ./scripts/test-in-docker.sh {cpus}
```

### 6. Reap containers on runner crash where `nicely` does not stop them

What `nicely` cleans up automatically:

- **Linux with rootless Docker + systemd cgroup driver (sliced):** Everything placed in
  `nicely_<pid>.slice` is killed (`cgroup.kill`) and stopped (`systemctl --user stop`) when `CMD`
  exits, immediately when the wrapper dies (`SIGKILL`, via server `reap_task_slice`), and at server
  startup (`sweep_stale_slices`) if both wrapper and server died.

What `nicely` does **not** clean up:

- **macOS (Docker VM), Linux with rootful Docker, or unsliced Linux (`NICELY_CGROUP=0` or missing
  `busctl`):** `dockerd` owns the containers outside `CMD`'s process group and outside any user
  slice. On wrapper `SIGKILL` (or if `CMD` crashes without running its own cleanup), `nicely` sends
  `SIGTERM` only to `CMD`'s process group; containers stay running until the client reaps them. On
  sliced Linux with rootful Docker (systemd driver), if the root-level twin slice still has
  processes when `CMD` exits, the wrapper prints a one-line warning to stderr naming the remaining
  container ID(s) (from `docker-<id>.scope`) and records `container_left_running: true` on the
  `task` event without attempting to stop the system slice.
- **Inner runner `SIGKILL` while `CMD` stays alive:** Even on sliced Linux, slice teardown runs
  when `CMD` exits or the wrapper disconnects, not while a parent shell `CMD` keeps running.

On non-sliced hosts (and for inner runner crashes), rely on testcontainers' reaper (Ryuk) or a
run-scoped label cleanup trap in the client script:

```sh
run_id="task-$$"
cleanup() {
  ids=$(docker ps -q --filter "label=client.run=$run_id")
  [ -n "$ids" ] && docker rm -f $ids >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM
docker run -d $NICELY_CONTAINER_ARGS --label "client.run=$run_id" my-service
```

## Enforcement by platform

The table describes the default path. [Measured Docker tasks](#measuring-running-containers) also sample labelled containers outside Linux slices and inside Colima.

Linux splits three ways. *Sliced* means `systemd-run` and `busctl` are present, the systemd user
bus is reachable, `NICELY_CGROUP` is not `0`, and the task is top-level. A top-level task with no
scope at all (`NICELY_CGROUP=0`, or no `systemd-run` or user bus) is *unscoped*: it still runs at
its grant, warns once unless `NICELY_CGROUP=0` asked for it, and is marked `unscoped` in status
and its record. nicely cannot tell rootless from rootful Docker, so a sliced
task under rootful Docker still emits `--cgroup-parent` and no `--memory`.

| Aspect | Linux, sliced, rootless Docker (systemd driver) | Linux, sliced, rootful Docker (systemd driver) | Linux, unsliced (`NICELY_CGROUP=0`, no `busctl`, or unscoped) | macOS (Docker VM) |
|---|---|---|---|---|
| Host memory booking | `client(w) + C(w)` | `client(w) + C(w)` | `client(w) + C(w)` | `client(w)` only; default host budget stays `75%` of host RAM while no container task is booked and switches to `⌊75% × (host_RAM − V)⌋` while a container task is booked (see [macOS VM budget](#lazy-docker-vm-probe-and-vm-budget-macos)) |
| VM container budget | None (host kernel) | None (host kernel) | None (host kernel) | `C(w)` booked against `75%` of VM `MemTotal` (lazy `docker info` probe); omitted when the VM is down or cold |
| Client CPU cap | `CPUQuota = cpus * 100%` on the slice (unless `NICELY_CPU_LIMIT=none`; no `CPUWeight`) | Same as rootless: `CPUQuota` on the slice | `CPUQuota` on the scope when `NICELY_CGROUP` is not `0` and `systemd-run` and the user bus are present (unless `NICELY_CPU_LIMIT=none`); none when unscoped | None |
| Container CPU cap | Shares the slice `CPUQuota` with `CMD` (cgroup v2 hierarchical `cpu.max`) | None (measured, not limited): rootful `dockerd` places containers in an unlimited root-level twin `/sys/fs/cgroup/nicely_<pid>.slice` | None (no `--cpus` emitted) | None (no `--cpus` emitted) |
| Client memory cap | Slice `MemoryMax = cap_mb(asked_client + C(w))`, `MemorySwapMax = 0` when **any** of `--mem`, `--mem-per-worker`, `--container-mem`, or `--container-mem-per-worker` is declared (bounded by the ancestor cgroup ceiling); none if no memory flag is declared | Same as rootless: slice `MemoryMax` on `CMD` | Scope `MemoryMax` (no `busctl`, `systemd-run` present) or the 200 ms watchdog (unscoped) at `cap_mb(asked_client)`, only when `--mem` or `--mem-per-worker` is declared (bounded by the ceiling) | 200 ms watchdog (`phys_footprint`) at `cap_mb(asked_client)`, only when `--mem` or `--mem-per-worker` is declared |
| Container memory cap | Shares the slice `MemoryMax` + `MemorySwapMax = 0` with `CMD` | None (measured, not limited): `$NICELY_CONTAINER_ARGS` carries `--cgroup-parent`, not `--memory`, and the root-level twin has no `MemoryMax`. Set `NICELY_CGROUP=0` to get per-container `--memory` instead | Per-container `--memory=<cap>m --memory-swap=<cap>m` via `$NICELY_CONTAINER_ARGS` (`cap_mb(C(w))` if container memory is declared, else `cap_mb(asked_client)`, bounded by the ceiling) | Per-container `--memory=<cap>m --memory-swap=<cap>m` via `$NICELY_CONTAINER_ARGS` (same figure). Each container gets that cap individually, not as a shared group cap |
| Container measurement | Included in slice `memory.peak`, `cpu.stat`, `memory.pressure`, and event `peak_mb`; when container memory is declared, history records `CMD`'s scope peak (`client_only`) plus telemetry-only [`cmb=`](how-it-works.md#memory-learning) | Measured through the root-level slice `/sys/fs/cgroup/nicely_<pid>.slice` (`≥ 0.9.3`): `nicely` takes `max(own memory.current + twin memory.current, own memory.peak)` per sample (keeping the run maximum) and adds the root-level slice's `cpu.stat` to the task's CPU time and governed CPU share, skipping any pre-existing scopes on a recycled PID. Events record `container_cgroup: "rootful-twin"` and history records `cg=rootful-twin`; when container memory is declared, history records `CMD`'s scope peak (`client_only`) plus [`cmb=`](how-it-works.md#memory-learning) | Not measured (book containers with `--container-mem*`; use `--unmeasured` only if container memory is not declared and containers do the real work; telemetry-only [`dmb=`/`danon=`/`dsh=`](how-it-works.md#memory-learning)) | Not measured inside the VM (client tree only; `cmb=`, `dmb=`, `danon=`, `dsh=` omitted) |
| Container cleanup on exit / wrapper `SIGKILL` | Killed via `cgroup.kill` and stopped via `systemctl --user stop` | Not stopped by `nicely` (system slice requires root; containers keep running past the task if `CMD` leaves them). On exit with processes still in the twin, prints a one-line warning naming remaining container ID(s) and sets `container_left_running: true` on the `task` event | Not stopped by `nicely` | Not stopped by `nicely` |

## What is not covered and known gaps

- **Image builds (`docker build`, `docker buildx`, BuildKit):** `--cgroup-parent` /
  `NICELY_CGROUP_PARENT` holds for `docker run` / `docker create` containers, **not** image builds.
  On rootless Docker with the systemd cgroup v2 driver and the embedded BuildKit (`docker`) driver,
  `docker build --cgroup-parent=$NICELY_CGROUP_PARENT` is ignored: `RUN` steps land in
  `user@<uid>.service/app.slice/<25-char-id>` (`memory.max=max`) and never in `nicely_<pid>.slice`
  (host-verified in 6/6 builds on rootless Docker 29.9.1 with containerd store: the task event
  recorded a 27 MB CLI peak while the `RUN` step used 286 MB). Task-slice non-reclaimable telemetry
  (`slice_nonreclaimable_peak_mb`, `slice_nonreclaimable_current_mb`, and
  `mem_ours_nonreclaimable_mb`) therefore covers `docker run` containers and processes inside
  `nicely_<pid>.slice`, not embedded BuildKit build steps. Govern image builds with `--unmeasured`
  stand-in declarations (`--cpus`, `--mem`) so admission accounts for their share, and get
  host-wide memory visibility in `daemon_anon_mb` via `0.9.6+`
  [`daemon_cgroups`](reference.md#opt-in-and-configuration-precedence) globs that match those
  cgroups (for example `user.slice/user-<uid>.slice/user@<uid>.service/app.slice/+([a-z0-9])`;
  default discovery reads only `docker.service`, see the `daemon_cgroups` gap below).
- **Docker daemon memory:** `dockerd`, `containerd`, and BuildKit cache overhead outside task
  containers are not booked by `nicely` (on macOS, the `25%` headroom outside the VM's `75%`
  container budget absorbs daemon and kernel overhead). On Linux, the server continuously reads
  non-reclaimable `memory.stat` `anon` (`daemon_anon_mb` on `sample` events, `status --json`,
  `/v1/status`, and `top`) every second across the cgroups listed in
  [`daemon_cgroups`](reference.md#opt-in-and-configuration-precedence) (or default `docker.service` discovery), and
  while `--unmeasured` tasks run it also records per-task `daemon_anon_*` / `danon=` and
  `memory.current` (`daemon_peak_mb` / `dmb=`) telemetry deltas (see
  [Memory learning](how-it-works.md#memory-learning) and
  [`task` event fields](analysis.md#task-one-per-task-when-it-ends)). Remaining gaps:
  - These readings are observation-only and are not used for admission or automatic sizing.
  - `dmb=` / `daemon_peak_mb` still reads total `memory.current` (anon plus page cache), so a
    cgroup full of page cache can show a near-zero `dmb=` delta; prefer `daemon_anon_mb` / `danon=`
    for non-reclaimable daemon footprint.
  - Default discovery (when `daemon_cgroups` is unset) reads only `docker.service`; BuildKit `RUN`
    steps and buildx containers that run in sibling cgroups (for example `system.slice:docker:<id>`,
    a 25-character id under the rootless user manager's `app.slice`, or `docker-*.scope`) are
    excluded unless matched via `daemon_cgroups` globs in `config.toml`.
- **Nested container-memory child under an older parent wrapper:** A nested wrapper (`NICELY_PARENT`
  set) skips the top-level server version check (`hand_off`). If a nested child passes
  `--container-mem-per-worker` (or `--container-mem`) under a parent wrapper older than `0.8.21`,
  the older parent ignores `cmem=` and `cmem_pw=`, books `0` container MB, and lets the child run
  and exit `0`. Upgrade wrappers on the host before nesting container-memory tasks.

## Sizing a container lane

For the general sizing workflow (day-one leaf wrapping, history sizing, when to declare memory,
`nicely bench`, and refining from telemetry), see [Sizing Tasks](sizing.md). This section covers the
container-specific steps: measuring on sliced Linux and separating client memory from container
memory.

Measure on a sliced Linux host (rootless Docker, or rootful Docker with the systemd cgroup driver)
so `nicely` sees both `CMD` and its containers in `peak_mb`.

### 1. Read measured whole-group peaks across widths

From `$XDG_STATE_HOME/nicely/events-YYYY-MM.jsonl` with DuckDB:

```sql
WITH ev AS (
  SELECT * FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true, sample_size = -1)
  UNION ALL BY NAME
  SELECT NULL::VARCHAR AS container_cgroup WHERE false
)
SELECT task, width, count(*) AS runs,
       max(peak_mb) AS max_peak_mb,
       round(median(peak_mb)) AS median_peak_mb,
       round(median(duration_ms) / 1000.0, 1) AS median_s
FROM ev
WHERE kind = 'task' AND ran AND exit::INT = 0 AND NOT oom
  AND task = 'web:e2e'
  -- On rootful Docker hosts upgraded to 0.9.3, uncomment to exclude pre-upgrade wrapper-only rows:
  -- AND container_cgroup = 'rootful-twin'
GROUP BY task, width
ORDER BY width;
```

On rootful Docker hosts upgraded to `0.9.3`, pre-upgrade rows in `events-*.jsonl` hold
wrapper-only `peak_mb` without `container_cgroup`, while post-upgrade rows set
`container_cgroup = 'rootful-twin'` (history drops pre-twin runs automatically; filter
`container_cgroup = 'rootful-twin'` in SQL so pre-upgrade rows do not skew medians).

You can also inspect live peaks in `nicely top` / `nicely top --once` or `nicely status --brief`,
check per-key rolling history in `$XDG_STATE_HOME/nicely/mem/` (lines without `client_only` on
sliced Linux hold whole-group peaks; lines with `client_only` hold `CMD`'s scope peak alone), or
run `nicely bench` on sliced Linux to sweep widths automatically and read `widths[].runs[].peak_mb`
and `mem` from its JSON output.

### 2. Fit base + per-worker and separate client from container memory

Fit a non-decreasing line `peak(w) = base + per_worker · w` lying on or above the per-width maxima:

- **Client `--mem` is optional alongside `--container-mem*`:** History learns `CMD`'s `client_only`
  memory (including undeclared ranged auto-fit) even when `--mem` is omitted. Add client `--mem` /
  `--mem-per-worker` only if you need a run-one client floor (remembering that on sliced Linux,
  declaring `--container-mem*` already turns on slice `MemoryMax = cap_mb(client_mem + C(w))`).
- **Avoid double-counting the client:** Whole-group `peak_mb` includes `CMD` plus containers, while
  `nicely` books `client(w) + C(w)` on Linux. Subtract `CMD`'s own scope peak (from `client_only`
  history lines or a client-only measurement) before fitting `Cfix` and `Cpw`.
- **Apply `1.25×` headroom:** Multiply both the fitted base and per-worker slope by `1.25` (rounded
  up) to match `nicely`'s `HEADROOM = 1.25`. For example, if container peaks are `1100 MB` at width
  `1` and `2900 MB` at width `4`:
  - `per_worker_raw = (2900 − 1100) / (4 − 1) = 600 MB`
  - `base_raw = 1100 − 600 × 1 = 500 MB`
  - With `1.25×` headroom: `--container-mem 625M --container-mem-per-worker 750M` (`C(1) = 1375M`,
    `C(4) = 3625M`).

### 3. Pick the width floor and ceiling

- **Floor (`A` in `--cpus A..B`):** Set `A` to the lowest width at which the suite passes reliably
  (typically `1`, or the narrowest width that avoids timeouts). A low floor lets `nicely` narrow the
  lane elastically to fit smaller hosts, tight macOS Docker VMs, and busy queues instead of turning
  the job oversize.
- **Ceiling (`B` in `--cpus A..B`):** Set `B` to the scaling knee measured from `nicely bench` or
  Query 1 in [docs/analysis.md](analysis.md#1-the-knee-per-task-width-against-duration).
