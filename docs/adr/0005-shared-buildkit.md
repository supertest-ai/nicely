# ADR 0005 — Learn image build bookings from shared BuildKit

**Experimental.** The [dev-host trial](../experiments/buildkit-soak.md) gates adoption.
The first candidate is Supertest's image tasks. Existing task commands stay unchanged.

## Identify the solve

`nicely build --builder NAME --key KEY --cpus N --mem SIZE -- BUILDX_ARGS...`
runs one Buildx build. The wrapper owns a private metadata file and looks up only
its returned build reference on the nominated, single-node remote OCI builder.
It joins SLSA v1 execution steps to completed progress vertices by LLB digest.
No timestamp search, image label, build argument or cache-key change identifies
the task. [Container accounting](https://github.com/supertest-ai/nicely/pull/292)
can keep its `nicely.task` labels independently.

## Account once

A verified cached vertex contributes zero. For each executed RUN use the
kernel memory peak and maximum sampled CPU rate from successive cumulative
counters, starting at the vertex start. Sum peaks of overlapping intervals only.
This is a conservative envelope. It can exceed a whole-service CPU quota because
the peaks may not coincide. Host-wide `sysUsage` never enters the estimate.

Identical waiters can have different digest maps and only one full sample set.
Splitting would understate a subsequent solo build and the final waiter count
is unknown at completion. Charge the first complete observation. Reject any
execution predating the solve or repeating a final sample timestamp already
claimed under the same local state directory. Ambiguous and partial builds
leave no training sample. A locked atomic file retains 512 recent builds across
tasks, bounding both storage and duplicate detection. Independent users do
not share this ledger.

## Admit the next build

Keep the last ten complete observations per builder, task key and forced-cache-miss
mode (`--no-cache` or `--no-cache-filter`). Hits age ordinary estimates down.
An unexpected miss after eviction is still unknowable at admission. Declarations
are fallback values for this opt-in command. A normal task's memory floor,
the server protocol and the scheduler are unchanged.

Take the larger of the client's recent transfer peak and the RUN envelope plus
128 MiB for the client during execution, then add 25%. Book the larger of client
and RUN peak cores, rounded up, with 10% extra on forced RUNs. The estimates
become an ordinary fixed-width `--unmeasured` request. That keeps the remote
work out of client-only sizing and works through an older server's handoff.
The task's limits apply to the client. The service needs separate aggregate
limits. No live rebate or per-RUN limit is implied.

## Degrade visibly

A failed three-second builder probe selects Docker's default builder and the
supplied booking. With governing off, use the default without probing or learning.
After a build, allow five seconds for the history queries, each capped at 16 MiB.
Missing evidence logs a warning and selects the fallback next time. A failed
write logs a warning and leaves the previous file intact. Never automatically
repeat a submitted solve, including on service interruption. Preserve its status.

## Operate the pilot

Use a private Unix socket and persistent cache volume for one trusted Linux
user. In rootless Docker the privileged BuildKit container must run with
`--rootless=false --oci-worker-rootless=false`, OCI/runc enabled and containerd
disabled. Keep the socket inaccessible to other users. The [trial configuration](../experiments/buildkit-soak.md)
sets aggregate CPU and RAM limits, disk GC watermarks and bounded history.
GC targets are soft. Monitor free disk and include Docker's imported images
separately. Fleet service management and changes to image scripts require a
separate rollout decision.
