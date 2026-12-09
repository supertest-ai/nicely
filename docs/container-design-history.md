# Container Governing: Design History and Trade-offs

This page records how `nicely`'s container-governing model evolved across releases `v0.8.8` through
`v0.8.21`, alongside client-side experiments reported by a client repository, the trade-offs
currently accepted, and what would close each remaining gap.

- Looking for current behavior, flags, and integration steps? See [Governing Containers](containers.md).
- Looking for exact CLI and environment definitions? See [CLI, Config & Environment Reference](reference.md).
- Looking for the 0.6.0 server engine architecture record? See [ADR 0001: Pure-step server engine](adr/0001-pure-step-engine.md).

> [!NOTE]
> Statements about `nicely` releases, flags, and code behavior below are verified against `nicely`
> source and git history through `v0.8.21`. Client-side experiments, operational incidents, and
> BuildKit spikes that live outside `nicely`'s repository are explicitly marked **reported by a
> client**.

## The core problem and conflicting requirements

A single task definition committed to a client repository often has to run unchanged in three
different environments:

1. **A Linux host** (such as a shared CI or build host), where containers share the host kernel and
   can be placed inside a task's systemd cgroup slice where memory and CPU are visible and capped.
2. **A macOS host**, where containers run inside a fixed- or dynamic-memory Linux Docker VM whose
   internal container usage is invisible to host process-tree measurement.
3. **A native run with no containers** (for example, running the same test suite directly on a
   developer laptop without spinning up containers).

Trying to govern all three from one repository configuration creates six conflicting requirements:

| Requirement | Tension |
|---|---|
| **One portable task line** | A single declaration in `moon.yml` / `mise.toml` / `Makefile` must stay valid on Linux, macOS, and ungoverned CI hosts. |
| **Elastic sizing** | Tasks should scale up on idle wide hosts and shrink gracefully on smaller hosts or busy machines. |
| **Never block a developer** | A wide CI-sized task arriving on a developer machine must not stall the queue or lock out smaller interactive checks. |
| **Never overfill the Docker VM** | Concurrent container tasks on macOS must not OOM-crash the Docker VM. |
| **Govern image builds** | `docker build` / BuildKit consumes large amounts of CPU and RAM on build hosts and should not run unconstrained outside admission. |
| **Keep the build cache warm** | Isolating builds into per-task cgroups must not destroy layer or BuildKit caches and turn 1-second incremental builds into multi-minute rebuilds. |

## Shapes tried

### a. Fixed concurrency slot pool for container work

- **What it was (reported by a client):** A hard-coded client-side concurrency gate limiting a
  developer machine to a fixed number of container lanes at once (for example, two concurrent
  container lanes).
- **What was learned (reported by a client):** A fixed lane count is a constant that knows nothing
  about how much memory each lane's containers actually use. Two large lanes can still overfill a
  small VM while two small lanes underuse a large one.
- **Status:** Removed (client-side).

### b. Host-side Docker wrappers and build caps

- **What it was (reported by a client):** A host-side wrapper around `docker` paired with a fixed
  cap on concurrent builds (reported as an 8-build cap).
- **What was learned (reported by a client):** The wrapper bounded classic `docker build`
  invocations only. Buildx builders and test containers ran outside it, and one guard matched a CLI
  argument that Docker's builder never passes.
- **Status:** Removed (client-side).

### c. Containers in the task's group via container args (`v0.8.8`, `v0.8.12`, `v0.8.18`)

- **What it was:** Placing containers into the task's own Linux cgroup group and passing portable
  flags from the wrapper:
  - `v0.8.8` moved Linux task limits onto a per-task transient systemd user slice
    (`nicely_<pid>.slice`), exported `NICELY_CGROUP_PARENT`, and taught the server sampler to count
    the slice's `cpu.stat` and `memory.pressure`.
  - `v0.8.9` added `--unmeasured`, stopped history from adding a hard memory cap when no memory was
    declared, and added startup `sweep_stale_slices` for slices left by dead wrappers.
  - `v0.8.12` exported cross-OS `NICELY_CONTAINER_ARGS` (`--cgroup-parent` on sliced Linux,
    `--memory` / `--memory-swap` otherwise, plus `--label=nicely.task=<pid>`). An initial `--cpus`
    flag was dropped before release because `dockerd` rejects `--cpus` values larger than the
    Docker VM's core count, which the wrapper cannot see.
  - `v0.8.18` added immediate server-side slice reaping (`reap_task_slice`) on unclean wrapper
    disconnect (`SIGKILL`) instead of waiting for the next server restart.
- **What was learned:** On Linux with rootless Docker and the systemd cgroup driver, putting
  containers into the task's slice works well: container CPU and memory are capped and measured
  together with `CMD`, and slice teardown reaps leftover containers on exit or wrapper `SIGKILL`.
  Two limits remain: (1) task history becomes container-inclusive on sliced Linux, and (2) nothing
  in this mechanism bounds the macOS Docker VM or covers BuildKit image builds.
- **Status:** Kept.

### d. macOS VM budget options (A / B / C) and choosing Option C (`v0.8.14`)

- **What it was:** Designing how `nicely serve` on macOS should coordinate the host memory budget
  with the Docker Linux VM's memory budget:
  - *Up-front host subtraction (Option A / B context):* An initial implementation during `v0.8.14`
    development subtracted the Docker VM's `MemTotal` from the default host `--mem-budget` (and
    recomputed the host budget live when the VM started, resized, or stopped). In the broader A/B/C
    design comparison (not formally recorded in a prior repo ADR; option taxonomy and dynamic-VM
    context reported by a client), alternatives that reserve the whole VM ceiling up front or rely
    on live VM usage telemetry were compared against booking declared container memory.
  - *Option C — "book what is declared" (named explicitly in `v0.8.14` commit history):* Keep the
    default host `--mem-budget` unchanged at `75%` of host RAM on every OS, probe
    `docker info --format '{{.MemTotal}} {{.OSType}}'` lazily only when the first container-memory
    task arrives, set the VM budget to `75%` of VM `MemTotal`, and book each container-memory task
    against **both** budgets (`client(w) + C(w)` on host, `C(w)` on VM).
- **What was learned:**
  - Dynamic-memory VMs report a configured **ceiling** in `docker info`'s `MemTotal`, not active
    host RAM consumption (reported by a client). Subtracting `MemTotal` from default host
    `--mem-budget` up front penalizes non-container workloads on every machine with Docker
    installed, even when no containers are running.
  - Lazy probing plus Option C keeps behavior completely unchanged for machines and tasks that
    never declare container memory, while gating concurrent container tasks against the VM budget.
  - Booking `C(w)` against both host and VM produces a known **double count** on macOS hosts with
    fixed-memory VMs (where the VM's RAM is already deducted from host `mem_avail_mb`).
- **Status:** Option C shipped in `v0.8.14`; kept, with the macOS host+VM double count accepted as
  a temporary trade-off.

### e. Fixed `--container-mem` (`v0.8.14`, `v0.8.16`, `v0.8.19`, `v0.8.20`)

- **What it was:** `v0.8.14` added `--container-mem SIZE` so a single task line declares fixed
  container memory alongside `--mem` / `--mem-per-worker` for `CMD`.
- **What was learned:** Three concrete failure modes surfaced in practice:
  1. **Double counting with container-inclusive history:** On sliced Linux, tasks that had previously
     run without `--container-mem` had container-inclusive slice peaks in their rolling history
     ring. Adding `--container-mem` caused `nicely` to book `--container-mem` on top of those old
     slice peaks (reported by a client: one lane was granted `15.4 GB`). Fixed in `v0.8.16` by
     tagging container-memory history lines with `client_only` and filtering history by matching
     domain.
  2. **Inelastic single figure:** One fixed number applies at every width `w`, so a task cannot
     shrink its container memory booking when narrowed on a smaller host or tight VM.
  3. **Oversize VM declarations and head-of-line blocking:** Declarations sized for wide CI runs
     (reported by a client: `6.6 GB`–`9.5 GB` against a `~6 GB` developer VM budget) exceeded small
     developer VMs. Combined with head-of-line queue blocking, an unhelpable/oversize head held the
     entire queue and stopped developers' machines (reported by a client: rolled back client-side).
     Fixed in `v0.8.19` (an unhelpable head no longer blocks tasks behind it) and `v0.8.20`
     (oversize tasks wait non-blocking during `alone_grace_s`, then drain and run alone; Linux hard
     cgroup ceilings refuse impossible tasks immediately with exit `69`).
- **Status:** Kept (for containers whose memory does not scale with worker count; complemented by
  `--container-mem-per-worker`).

### f. `--container-mem-per-worker` (`v0.8.21`; elastic)

- **What it was:** `v0.8.21` added `--container-mem-per-worker SIZE` so container memory scales
  with granted width `w` as `C(w) = Cfix + Cpw · w`, enforced as a floor across `1..=hi` (including
  shrunk-pool clamps, nested clamps, and `--off-cpus` fallbacks), with nested container-memory
  metering under container-memory parents and server version gating at `0.8.21`.
- **What was learned and honest test status:**
  - `nicely`'s own unit and integration test suite covers width narrowing against host and VM
    budgets, EASY/group backfill guards, all floor paths, `client_only` history, Linux slice
    `MemoryMax`, oversize run-alone/ceiling refusal, deterministic replay, and exit `76` version
    gating.
  - Pre-adoption soak runs (reported outside the repository):
    - A staged soak on a macOS host with a Docker VM showed host and VM bookings of `C(w)` at
      widths `1` and `3` (`500 MB` and `1100 MB` for `--container-mem 200M
      --container-mem-per-worker 300M`) and non-sliced container caps of `756m` and `1650m`
      (matching `cap_mb(500) = max(750, 756) = 756` and `cap_mb(1100) = max(1650, 1356) = 1650`).
    - A real-load soak on a Linux host (`2,218` tasks, no `nicely`-caused failures) contained no
      container-memory tasks.
  - **No real-load evidence exists yet** for `--container-mem-per-worker` in production client
    workloads.
- **Status:** Shipped in `v0.8.21`; awaiting real-load client adoption.

### g. Splitting native and container implementations into separate leaves

- **What it was (reported by a client):** Refactoring tasks that can run either natively or in
  containers into two separate wrapped leaf tasks behind an unwrapped dispatcher.
- **What was learned (reported by a client):** Splitting cleanly eliminates the native-vs-container
  conflict (native leaves carry no container flags or VM reservations), at the cost of maintaining
  two leaf task definitions. It does not remove the Linux-vs-macOS container conflict on the
  container leaf itself.
- **Status:** Kept (client-side pattern).

### h. Governed image builds (five candidates tested)

All five candidates below were spiked outside `nicely` and are **reported by a client** (none are
recorded in `nicely`'s source or ADRs):

| Candidate | Result (reported by a client) |
|---|---|
| 1. Per-task builder with `cgroup-parent` option | Option silently dropped by the cgroup driver in use. |
| 2. `docker build --cgroup-parent` | Busts the entire build cache (warm build regressed from `1.3 s` to `123 s`) and is stripped on rootless Docker. |
| 3. Per-task builder sharing a state volume | Crashes on concurrent builds. |
| 4. Host-wide BuildKit parallelism limit | Bounds daemon concurrency globally, not a single build step's CPU or memory. |
| 5. Ephemeral BuildKit container in the task's group + host-local cache registry | Works in a spike, keeping the cache warm inside the task's slice, but requires a privileged builder container, a local cache registry, and shared networking on every host. |

- **Why no `--builder` flag exists yet:** Candidates 1–4 either fail to isolate the build, crash
  under concurrency, or destroy build cache performance. Candidate 5 works conceptually but
  requires host-level infrastructure (privileged builder, registry, shared network) that has not
  been built or proven operationally.
- **Status:** Not built. Image builds remain `--unmeasured` stand-in bookings.

## Trade-offs currently accepted and what would close each gap

### Accepted trade-offs today

- **macOS host + VM double booking:** `--container-mem` / `--container-mem-per-worker` books `C(w)`
  against both the Docker VM budget and host memory (`client(w) + C(w)`). On fixed-memory macOS VMs
  where VM memory is already subtracted from host `mem_avail_mb`, this double-counts container RAM
  and can prevent a VM-only oversize task from running while host `mem_avail_mb` is below
  `client(w) + C(w)` (though it does not block other tasks).
- **Client-side trade-offs (reported by a client):** Until hosts run `0.8.21` and the macOS double
  count is resolved, a client repository may leave macOS developer lanes without container
  reservations (choosing *never block a developer* over *never overfill the VM*), leave
  developer-run container lanes without a hard Linux memory cap (relying on history), keep fixed
  widths on some CI-only container lanes, and maintain two leaf definitions for split
  native/container tasks.
- **Unmeasured image builds and daemon memory:** Image builds book fixed `--unmeasured` stand-in
  figures rather than measured usage (reported by a client: over six hours on one build host, `55%`
  of booked memory went unused, mostly from build stand-ins, while build work ran across `22`–`30`
  cores outside any CPU limit). Docker daemon memory itself is unmeasured.

### What would close each gap

| Gap | Status | What closes it |
|---|---|---|
| **macOS VM + host double count** (and VM-only oversize waiting on `mem_avail_mb`) | **Planned fix** | Stop booking container memory against host RAM on macOS when a VM budget already accounts for it, so host admission tracks `client(w)` while VM admission tracks `C(w)`. |
| **Over-reserved `--unmeasured` stand-ins and invisible `dockerd` memory** | **Planned** | Docker daemon memory telemetry so the server can observe actual daemon/BuildKit memory rather than relying solely on static `--unmeasured` guesses. |
| **Governed image builds (`--builder` flag)** | **OPEN PROPOSAL (not a decision)** | Add a `--builder` flag only once an ephemeral-container + local-cache-registry approach (or upstream BuildKit cgroup isolation that preserves the build cache) is proven operationally across hosts. |
| **Task-line shape enforcement (`nicely lint`)** | **OPEN PROPOSAL (not a decision)** | A possible `nicely lint` command checking repository task definitions (leaf-only wrapping, `{cpus}` forwarding, container flag shape) so client repositories do not have to maintain bespoke policy checks of their own. |
