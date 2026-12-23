# ADR 0004 — Account for labelled Docker containers in the task wrapper

## Evidence

On Tuesday (12/22), 2026, a rootless Docker 29.10.2 engine using systemd and
cgroup v2 returned a running container by its exact `nicely.task` label.
Inspect identified its parent slice and init PID. Engine stats reported
35,377,000 ns of CPU, matching 35,377 µs in the container scope. Stats showed
29,966,336 bytes of current memory and omitted maximum usage. The scope's
`memory.peak` was 30,908,416 bytes. That scope already contributed to the
task slice. Adding its stats again would double the charge.

The embedded BuildKit containerd executor did not expose its step as an Engine
container. Two builds with distinct task IDs shared one execution. Neither
history supplied step resource usage. Image builds are a separate decision.

## Decision

Opt in with `--docker` on the outermost container leaf. The wrapper owns
the user's Docker context, even with a shared nicely server. Only that wrapper
samples the local Engine socket, filtering by its random task label. Keep I/O
off the scheduler and watchdog. Prefer verified Linux cgroups and retain
whole-slice accounting. Add only CPU outside the measured slice and its
rootful twin. Accumulate counters per container and take the highest
simultaneous memory sum, using individual kernel peaks as lower bounds.
Never sum peaks reached at different times.

Keep the client and container histories separate when booking the VM or
using container floors. Reuse the width fit and headroom. Linux without
container floors learns the combined task footprint. A Mac without evidence
or floors starts with the measured VM budget reserved for one learning run.
Task events keep their existing fields' meaning: the declared container
floors and the slice-based container peak. A `--docker` run adds a `docker`
marker, the learned booking and the labelled peak as new fields.
A minimum that can never fit the VM keeps today's default: it waits and runs
alone. `nicely serve --refuse-oversize-vm` opts in to rejecting it before
scheduling, even when the host is idle, so an impossible booking exits 69
instead of draining the queue. A fitting range can still narrow. Leave
host-only oversize behavior intact.

## Limits

Colima exposes guest counters over the API, not guest cgroup files. Polling
can miss short containers, final CPU increments and brief memory peaks.
Missing observations provide no new container sizing evidence. Forward the
label on every start and keep the Linux cgroup parent. Docker daemon overhead,
remote engines, cleanup outside the slice and image builds remain outside
this decision. See [container integration](../containers.md).
