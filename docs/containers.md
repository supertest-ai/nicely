# Governing Containers

This guide describes how `nicely` books, enforces, and cleans up container workloads across Linux
and macOS, what a client repository must wire into its own commands and test harnesses, what each
platform enforces, what stays outside `nicely`'s scope, and how to size container task lines.

- Looking for the step-by-step sizing workflow across all tasks? See [Sizing Tasks](sizing.md).
- Looking for full CLI flags and environment variables? See [CLI, Config & Environment Reference](reference.md).
- Want scheduler, history, and backstop internals? See [How nicely Works](how-it-works.md).
- Want the rationale behind the current model, past approaches, and open proposals? See [Container Governing: Design History and Trade-offs](container-design-history.md).
- Auditing peaks and wait reasons from `events-YYYY-MM.jsonl`? See [Telemetry, Replay & OpenTelemetry](analysis.md).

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

A task that starts containers declares its own client memory (`--mem`, `--mem-per-worker`)
alongside its containers' memory:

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
more distinct widths, `nicely` fits a non-decreasing upper-envelope line `F + p·w` with 25%
headroom (`1.25×`) and never lowers bookings below the declaration.

When a task declares container memory (`Cfix > 0` or `Cpw > 0`), `nicely` keeps container memory
separate from `CMD`'s learned client memory:

- On a Linux task slice, the wrapper records `CMD`'s own scope peak (`nicely-<pid>.scope`) in
  history with a trailing `client_only` token and appends the approximate telemetry-only `cmb=<MB>`
  token (see [Memory learning](how-it-works.md#memory-learning)). The server's `events-YYYY-MM.jsonl`
  `task` record keeps the full slice `peak_mb` (client plus containers) alongside `container_peak_mb`.
  If the slice is OOM-killed, history floors the killed run at `2 × cap_mb(client_mem)` so container
  memory does not inflate future client bookings.
- Without a Linux task slice (macOS, or Linux without a slice), the wrapper's process-tree peak is
  already client-only and is marked `client_only`.
- Memory fitting, floors, and OOM-kill settlement read only history entries with the same
  `client_only` mark as the request. Requests with container memory ignore unmarked
  (container-inclusive) entries; requests without container memory ignore `client_only` entries.
  Duration and CPU-peak learning use all measured runs regardless of `client_only`.

### Linux task group and teardown

On Linux, when `systemd-run` and `busctl` are on `PATH`, `NICELY_CGROUP` is not `0`, and the
wrapper is top-level (not nested), `nicely` creates a transient systemd user slice
`nicely_<wrapper_pid>.slice` and launches `CMD` in `nicely-<wrapper_pid>.scope` inside that slice:

- **CPU limit:** `CPUQuota = cpus * 100%` (`CPUQuotaPerSecUSec = cpus * 1_000_000`) on the slice,
  unless `NICELY_CPU_LIMIT=none`. `nicely` does not set `CPUWeight`.
- **Memory limit:** `MemoryMax = cap_mb(host_grant)` and `MemorySwapMax = 0`, where
  `cap_mb(m) = max(1.5 × m, m + 256 MB)`, bounded by any Linux ancestor cgroup `memory.max`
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
  stop any `nicely_<pid>.slice` whose wrapper process is gone. Tasks that were queued when the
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
  driver (shared `CPUQuota`, `MemoryMax`, and teardown). Under **rootful** Docker with the systemd
  cgroup driver, `dockerd` resolves `nicely_<pid>.slice` in the system manager, placing the task's
  containers in a root-level slice of the same name (`/sys/fs/cgroup/nicely_<pid>.slice`). `nicely`
  **measures** that slice alongside the user slice—summing both slices' `memory.current` on each
  sample and taking the maximum of the sum, and adding the root-level slice's `cpu.stat` to both
  the task's CPU time and the server's governed CPU share—while ignoring any pre-existing
  `docker-*.scope` children present before task start if a PID was recycled. It records
  `container_cgroup: "rootful-twin"` on the `task` event and `cg=rootful-twin` in history, but
  **cannot limit or stop** the system slice (no `MemoryMax`, no `CPUQuota`, and any container `CMD`
  leaves behind keeps running past the task). Set `NICELY_CGROUP=0` on such hosts if you prefer
  per-container `--memory` caps instead of slice measurement.
- No form emits `--cpus`: `dockerd` rejects a `--cpus` value above its VM's CPU count, which the
  wrapper does not see.
- `NICELY_CGROUP_PARENT` (sliced Linux) and `NICELY_TASK_ID` (all governed tasks; see
  [CLI, Config & Environment Reference](reference.md#task-wrapper-nicely-flags----cmd) for the
  `nicely.task` ID) are exported alongside `NICELY_CONTAINER_ARGS` so Docker API callers (such as
  testcontainers) do not have to parse CLI flags.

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

### Linux ancestor cgroup memory ceiling

At startup on Linux, `nicely serve` walks `/proc/self/cgroup` to find the tightest ancestor cgroup
v2 `memory.max` (outermost ancestor wins ties). On every sample it re-reads `memory.max`,
`memory.current`, and `memory.stat` (discounting `inactive_file`, `active_file`, and
`slab_reclaimable`):

- Default `--mem-budget` is `75%` of `min(physical RAM, ceiling memory.max)`.
- Available memory is capped at `min(host MemAvailable, ceiling memory.max − non-reclaimable)`.
- Hard caps (slice `MemoryMax`, scope/watchdog cap, and non-sliced `NICELY_CONTAINER_ARGS --memory`)
  are bounded by the ceiling.
- Any task whose lowest-width host booking exceeds the ceiling is refused immediately with exit
  code `69`.

### Oversize run-alone, `alone_grace_s`, and exit codes

A task is **oversize** when its lowest-width booking exceeds `mem_budget_mb` or (on macOS) the
Docker VM container budget:

- **Grace period and draining:** While an oversize task waits within `alone_grace_s`, it does not
  block smaller tasks from running. Once it has waited `alone_grace_s` (and, for a macOS VM-only
  oversize task, host memory is helpable by draining), it becomes a draining head (`draining for an
  oversize job`): the server admits no new tasks or lease growth until every running task, pending
  kill, and live lease finishes, then runs the oversize task alone at its lowest width.
- **Run-alone caps:** A task running alone computes its client, slice, and container caps from what
  it **asked** for at its lowest width rather than the clamped host booking (bounded by any Linux
  hard cgroup ceiling).
- **`alone_grace_s` precedence (server-only):** Read by `nicely serve` at startup (wrappers ignore
  it):
  1. `--alone-grace SECS` on `nicely serve`
  2. `NICELY_ALONE_GRACE_S` in the server's environment (an invalid value exits `64`)
  3. `alone_grace_s` in `$XDG_CONFIG_HOME/nicely/config.toml`
  4. Default: `600` seconds (`0` drains immediately)

Relevant exit codes for container tasks:

| Exit code | Meaning |
|---|---|
| `69` | Linux hard cgroup `memory.max` ceiling is smaller than the task's lowest-width host booking (`ERR unavailable`); running alone would OOM-kill for certain. |
| `70` | Server refused the request (including an older wrapper receiving `ERR unavailable` from a newer server), server unreachable (`status`/`run`), socket path too long, or verified binary handoff failed. |
| `76` | Running server is older than a flag in the request requires (`--off-cpus` ≥ `0.8.6`, `--unmeasured` ≥ `0.8.9`, `--container-mem` ≥ `0.8.14`, `--container-mem-per-worker` ≥ `0.8.21`) and waiting to retire it is unsafe (supervised server, `supervised = true`, pre-`0.2.0` server without `SHUTDOWN_IF_IDLE`, or self-deadlocking nested/lease call). On an unsupervised, non-deadlocking older server, the wrapper instead waits to retire the server once idle. |

### `--unmeasured` and `nicely bench`

- **`--unmeasured` (requires server ≥ `0.8.9`):** Marks a task whose real work runs outside
  `nicely`'s measurement (such as `docker build` / BuildKit, or containers left outside a Linux
  slice). The task is granted the top of `--cpus` (rigid, waiting for all of it) and its declared
  memory with no learned memory, width cap, or fractional peak CPU charging (wall duration
  informs `est_ms`). Its runs are recorded with `unmeasured` so they never size measured runs. On
  Linux, when the server can read the Docker daemon cgroup's `memory.current` (`docker.service`
  rootless or system), it also records telemetry-only daemon memory deltas (`dmb=<MB>`, `dsh=<N>` in
  history; `daemon_peak_mb`, `daemon_shared`, `daemon_base_mb` in the `task` event).
- **`nicely bench`:** Sweeps rigid widths (`1, 2, 4, …` up to host cores plus host cores, or
  `--widths`), repeats `--repeat 3` times by default, bisects one midpoint where marginal
  efficiency drops below `--knee-eff` (`0.5`), tracks timing and memory validity separately
  (excluding outside load and missing samples from timing fits only, while failures, short grants,
  nested clamps, and memory pressure disqualify both), fits and verifies the upper memory envelope
  with `1.25×` headroom (exiting `1` with `mem.fit: "failed"` and `mem.advice` if a ranged fit
  fails), and prints a JSON report (`schema: 1`) with `knee`, `mem`, and `proposed` flags.
  - **Container caveat:** `nicely bench` accepts `--mem` and `--mem-per-worker`, not
    `--container-mem` or `--container-mem-per-worker`. On sliced Linux with rootless Docker or
    rootful Docker (systemd cgroup driver), it measures whole-group `peak_mb` and CPU (client plus
    containers combined, via the user slice or root-level twin) into a single combined memory
    proposal. Elsewhere it cannot see container memory: on macOS the containers run inside the VM,
    and on unsliced Linux they run outside the task's cgroup (when `nicely bench` detects an
    unmeasured container path, it reports `"container not measured on this host"` with no rerun
    advice).

## Client integration checklist

### 1. Pass `$NICELY_CONTAINER_ARGS` on every `docker run` / `docker create`

Pass `$NICELY_CONTAINER_ARGS` unquoted so its space-separated `--flag=value` arguments expand to
individual flags (and to nothing when governing is off):

```sh
nicely --cpus 1..4 --mem 512M --container-mem 512M --container-mem-per-worker 512M \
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
```

### 2. Forward the task slice from test harnesses (testcontainers)

Code that talks to the Docker API directly (such as testcontainers) cannot shell-split
`$NICELY_CONTAINER_ARGS`. Read `NICELY_CGROUP_PARENT` and set `HostConfig.CgroupParent` when it is
non-empty (optionally forwarding `NICELY_TASK_ID` as the `nicely.task` label for diagnostics or
cleanup):

With testcontainers-go, set it through `HostConfigModifier`:

```go
req := testcontainers.ContainerRequest{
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
nicely --cpus 1..6 --mem 500M --container-mem 1G --container-mem-per-worker 750M \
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
    command: nicely --cpus 1..6 --mem 500M --container-mem 1G --container-mem-per-worker 750M -- ./scripts/run-e2e.sh {cpus}
```

### 5. Use one leaf per implementation for native and container paths

When a task can run either natively (no containers) or in containers, split it into two wrapped
leaves behind an unwrapped dispatcher so neither path inherits the other's container-memory flags:

```yaml
tasks:
  test-native:
    command: nicely --cpus 1..8 --mem-per-worker 300M -- pytest -n {cpus}
  test-container:
    command: nicely --cpus 1..4 --mem 512M --container-mem 1G --container-mem-per-worker 500M -- ./scripts/test-in-docker.sh {cpus}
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

Linux splits three ways. *Sliced* means `systemd-run` and `busctl` are present, `NICELY_CGROUP`
is not `0`, and the task is top-level. nicely cannot tell rootless from rootful Docker, so a sliced
task under rootful Docker still emits `--cgroup-parent` and no `--memory`.

| Aspect | Linux, sliced, rootless Docker (systemd driver) | Linux, sliced, rootful Docker (systemd driver) | Linux, unsliced (`NICELY_CGROUP=0` or no `busctl`) | macOS (Docker VM) |
|---|---|---|---|---|
| Host memory booking | `client(w) + C(w)` | `client(w) + C(w)` | `client(w) + C(w)` | `client(w)` only; default host budget stays `75%` of host RAM while no container task is booked and switches to `⌊75% × (host_RAM − V)⌋` while a container task is booked (see [macOS VM budget](#lazy-docker-vm-probe-and-vm-budget-macos)) |
| VM container budget | None (host kernel) | None (host kernel) | None (host kernel) | `C(w)` booked against `75%` of VM `MemTotal` (lazy `docker info` probe); omitted when the VM is down or cold |
| Client CPU cap | `CPUQuota = cpus * 100%` on the slice (unless `NICELY_CPU_LIMIT=none`; no `CPUWeight`) | Same as rootless: `CPUQuota` on the slice | `CPUQuota` on the scope when `NICELY_CGROUP` is not `0` and `systemd-run` is present (unless `NICELY_CPU_LIMIT=none`); none with `NICELY_CGROUP=0` | None |
| Container CPU cap | Shares the slice `CPUQuota` with `CMD` (cgroup v2 hierarchical `cpu.max`) | None (measured, not limited): rootful `dockerd` places containers in an unlimited root-level twin `/sys/fs/cgroup/nicely_<pid>.slice` | None (no `--cpus` emitted) | None (no `--cpus` emitted) |
| Client memory cap | Slice `MemoryMax = cap_mb(asked_client + C(w))`, `MemorySwapMax = 0` when **any** of `--mem`, `--mem-per-worker`, `--container-mem`, or `--container-mem-per-worker` is declared (bounded by the ancestor cgroup ceiling); none if no memory flag is declared | Same as rootless: slice `MemoryMax` on `CMD` | Scope `MemoryMax` (no `busctl`, `systemd-run` present) or the 200 ms watchdog (`NICELY_CGROUP=0`) at `cap_mb(asked_client)`, only when `--mem` or `--mem-per-worker` is declared (bounded by the ceiling) | 200 ms watchdog (`phys_footprint`) at `cap_mb(asked_client)`, only when `--mem` or `--mem-per-worker` is declared |
| Container memory cap | Shares the slice `MemoryMax` + `MemorySwapMax = 0` with `CMD` | None (measured, not limited): `$NICELY_CONTAINER_ARGS` carries `--cgroup-parent`, not `--memory`, and the root-level twin has no `MemoryMax`. Set `NICELY_CGROUP=0` to get per-container `--memory` instead | Per-container `--memory=<cap>m --memory-swap=<cap>m` via `$NICELY_CONTAINER_ARGS` (`cap_mb(C(w))` if container memory is declared, else `cap_mb(asked_client)`, bounded by the ceiling) | Per-container `--memory=<cap>m --memory-swap=<cap>m` via `$NICELY_CONTAINER_ARGS` (same figure). Each container gets that cap individually, not as a shared group cap |
| Container measurement | Included in slice `memory.peak`, `cpu.stat`, `memory.pressure`, and event `peak_mb`; when container memory is declared, history records `CMD`'s scope peak (`client_only`) plus telemetry-only [`cmb=`](how-it-works.md#memory-learning) | Measured through the root-level slice `/sys/fs/cgroup/nicely_<pid>.slice`: `nicely` sums both slices' `memory.current` per sample (keeping the maximum of the sum) and adds the root-level slice's `cpu.stat` to the task's CPU time and governed CPU share, skipping any pre-existing scopes on a recycled PID. Events record `container_cgroup: "rootful-twin"` and history records `cg=rootful-twin`; when container memory is declared, history records `CMD`'s scope peak (`client_only`) plus [`cmb=`](how-it-works.md#memory-learning) | Not measured (use `--unmeasured` if containers do the real work; telemetry-only [`dmb=`/`dsh=`](how-it-works.md#memory-learning)) | Not measured inside the VM (client tree only; `cmb=`, `dmb=`, `dsh=` omitted) |
| Container cleanup on exit / wrapper `SIGKILL` | Killed via `cgroup.kill` and stopped via `systemctl --user stop` | Not stopped by `nicely` (system slice requires root; containers keep running past the task if `CMD` leaves them). On exit with processes still in the twin, prints a one-line warning naming remaining container ID(s) and sets `container_left_running: true` on the `task` event | Not stopped by `nicely` | Not stopped by `nicely` |

## What is not covered and known gaps

- **Image builds (`docker build`, `docker buildx`, BuildKit):** Builds execute inside `dockerd` /
  BuildKit outside any task slice and cannot be placed inside the task's cgroup by
  `NICELY_CONTAINER_ARGS`. Govern them with `--unmeasured` stand-in declarations (`--cpus`, `--mem`)
  so admission accounts for the machine's share even though usage is not measured.
- **Docker daemon memory:** `dockerd`, `containerd`, and BuildKit cache overhead outside task
  containers are not booked by `nicely` (on macOS, the `25%` headroom outside the VM's `75%`
  container budget absorbs daemon and kernel overhead). On Linux, the server samples the
  `docker.service` cgroup while `--unmeasured` tasks run and records telemetry-only deltas (see
  [Memory learning](how-it-works.md#memory-learning) and
  [`task` event fields](analysis.md#task-one-per-task-when-it-ends)); they are not used for sizing
  or admission, and are not suitable for sizing by hand either. The reading is total
  `memory.current` of `docker.service` (anon plus page cache), so a daemon whose cgroup is full of
  cache shows a delta near 0. BuildKit `RUN` steps run in their own cgroups next to
  `docker.service` (for example `system.slice:docker:<id>`, or a 25-character id under the rootless
  user manager's `app.slice`), so their memory is not in the reading at all.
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
SELECT task, width, count(*) AS runs,
       max(peak_mb) AS max_peak_mb,
       round(median(peak_mb)) AS median_peak_mb,
       round(median(duration_ms) / 1000.0, 1) AS median_s
FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true, sample_size = -1)
WHERE kind = 'task' AND ran AND exit::INT = 0 AND NOT oom
  AND task = 'web:e2e'
GROUP BY task, width
ORDER BY width;
```

You can also inspect live peaks in `nicely top` or `nicely status --brief`, check per-key rolling
history in `$XDG_STATE_HOME/nicely/mem/` (lines without `client_only` on sliced Linux hold
whole-slice peaks; lines with `client_only` hold `CMD`'s scope peak alone), or run `nicely bench`
on sliced Linux to sweep widths automatically and read `widths[].runs[].peak_mb` and `mem` from its
JSON output.

### 2. Fit base + per-worker and separate client from container memory

Fit a non-decreasing line `peak(w) = base + per_worker · w` lying on or above the per-width maxima:

- **Avoid double-counting the client:** Whole-slice `peak_mb` includes `CMD` plus containers, while
  `nicely` books `client(w) + C(w)`. When declaring both `--mem` / `--mem-per-worker` and
  `--container-mem` / `--container-mem-per-worker`, subtract `CMD`'s own scope peak (from
  `client_only` history lines or a client-only measurement) before fitting `Cfix` and `Cpw`.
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
