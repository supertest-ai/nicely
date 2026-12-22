# Shared BuildKit admission trial

## Criteria recorded before the first build, Tuesday (12/22), UTC

On supertest-dev-01 only, require all of the following before recommending rollout.

* Exercise at least 200 real builds over at least three hours, with successful cold,
  cached, edited, identical concurrent and mixed concurrent cases across the five
  requested images. Compare matched embedded runs. No image pushes.
* Every successful managed build has either attributable records or an explicit
  warning. No cross-task assignments, duplicate physical executions in accounting,
  silent drops, or cache hits recorded as fresh executions. Verify a mutable cache
  mount survives an edit and a service restart.
* Report each pre-admission booking against its subsequent measurement. After ten
  observations per key, require at least 95% coverage for both memory and CPU per
  image, no memory miss above 2x, no OOM, and lower aggregate idle memory bookings
  than existing declarations. Report CPU sampling limits separately.
* Median warm wall time within 20% of embedded for each image including output
  transfer. Check actual service memory independently of attributed RUN usage.
* A stopped service or missing evidence preserves the build outcome and fallback
  booking with a diagnostic. No automatic replay of an interrupted build. Verify
  recovery after restarting the service and isolated Nicely process, and after
  forcing GC on the private cache. Never fill the host disk.

## Verdict

**Fail. Keep this opt-in experiment off fleet hosts.** The first ordinary
build after an early cache-busting edit exceeded both grants on every image.
Three of five exceeded twice their memory grants even in independent samples.
The second cold build had sufficient memory, then the cache hit retained up
to nine times its demand. The local Docker import also dominated warm time.

| Criterion | Result | Evidence |
|---|---|---|
| Scale and case coverage | Pass | 695 real image attempts in the two measured series over 3 h 11 min 48 s, plus controls and probes |
| Attribution and cache retention | Pass within one shared state directory | No observed duplicate charges or wrong task, every missing record diagnosed, cache mount survived restart |
| Prediction and capacity | Fail | Memory coverage below 95% on interview-frontend, CPU below 95% on two images, worst memory demand 3.07 times booked, no OOM |
| Warm time | Fail | 2.7 to 8.7 times the matched embedded medians |
| Injected faults | Pass | Visible fallback, interrupted solve failed once, service and Nicely restarts recovered, cache rebuilt after forced eviction |

There were 804 attempts overall on Tuesday (12/22), UTC. The first timed
control started at 19:28:21. Calibration and the revised series ran from
19:35:35 to 22:47:23. The revised series alone ran from 20:05:17 to
22:47:23. Its scheduled 380 attempts ended at 22:36:19. After observing
the limitations of explicitly forced rebuilds we added 35 stress cases
without changing the algorithm or thresholds. The scheduled series already
failed warm time and backend CPU coverage (56 of 60 covered).

* The 415 revised attempts consisted of 285 solo, 70 identical and 60 mixed.
  They included 40 forced, 130 late edits, 230 normal requests, ten early
  edits and five repeats of the second early edit. All 35 identical pairs
  and 29 of 30 mixed pairs overlapped in BuildKit. One mixed pair serialized.
* Of 414 successful solves, 379 supplied complete observations. Each of the
  35 identical pairs produced one incomplete peer with a warning, even
  on warm hits. One warm platform-frontend import lost its Docker lease.
  All 415 task IDs matched the expected key, width and memory grant.
  All 414 successful build references were unique. The ledger contained
  462 distinct final execution timestamps and 36 fallback entries. We
  re-read progress and provenance by reference. Of 379 complete builds,
  229 had only cached RUNs and all were charged zero RUN usage. Across
  both series, 14 repeated raw timestamps were observed, none charged twice.
* The other 109 attempts covered 20 embedded baselines, 30 paired timing
  controls and 59 diagnostic or fault probes. One remote timing control
  lost its Docker lease. Three negative probes failed (invalid frontend
  selector, service interruption and evicted sentinel). Two exploratory
  edit probes accidentally replaced the command with an echo. We corrected
  and reran both before the measured series. No probe enters the coverage
  figures.

## Method

All work ran on supertest-dev-01, Tuesday (12/22), 2026, UTC. Use the
[read-only source snapshot](https://github.com/supertest-ai/supertest/tree/4d1a95424d27a8f45c79141469801392def2719f)
and the [trial daemon configuration](buildkitd.toml). No registry uploads.
Docker 29.10.2 was rootless. Buildx 0.39.1 used a private remote builder
over a Unix socket and [BuildKit 0.35.2](https://github.com/moby/buildkit/releases/tag/v0.35.2)
in a privileged container with `--rootless=false --oci-worker-rootless=false`.
The volume was mounted at `/var/lib/buildkit`. The container and service
grant were capped at four CPUs and 10 GiB, swap disabled. Each build also
went through Nicely. This deliberately reserves extra capacity during the
experiment. It does not measure scheduler throughput or uncapped fleet demand.

The images were interview frontend and backend at target `ci`, platform
frontend at `contract`, and the process-recording and transcribe-audio
functions at `runtime`. We used their real named contexts, manifest closures,
version arguments and CPU secret. An edit added an echo before an existing
late RUN in a private Dockerfile copy, keeping its real command intact.
Forced cold means `--no-cache`, with mutable cache mounts and base blobs
available. A normal solve can still miss. The timed series used `--load`,
private tags and the same Dockerfile frontend digest on both builders.

The pinned `docker/dockerfile:1.7` produced no usable execution samples on
a fresh transcribe-audio build, even after forcing its final stage with an
explicit cgroup parent. Switching only the frontend restored the records.
The trial passed `--build-arg BUILDKIT_SYNTAX=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183`.
Nicely never changes that pin for a caller.

## Calibration and decisions

Of 280 calibration builds, 269 completed. Eleven failed while Docker
imported the image with `lease does not exist`, across all five images.
Docker logged missing containerd leases. The first two errors followed
volume prune events by 3 and 19 ms. This is a correlation. We did not
prune the host daemon to reproduce it. A remote control without the
collector also failed this way. No failed solve was automatically replayed.

One rolling window let hits erase evidence of expensive forced builds.
After that happened, the interview backend booked 663 MiB for a forced
rebuild whose execution envelope was 3,392 MiB. Conversely, adding both
full peaks estimated 4,113 MiB of demand for an interview frontend
rebuild whose sampled joint peak was 2,833 MiB. During that RUN the client
peaked at 59 MiB. Its 1,331 MiB peak came later. These observations drove
the separate forced-miss estimates and transfer allowance in
[ADR 0005](../adr/0005-shared-buildkit.md). Ordinary unexpected misses
remain a risk after a long streak of hits.

## Faults and cache retention

* Removing the actual history record between completion and collection
  left exit zero, logged the loss and returned the next grant from
  1 CPU / 328 MiB to 2 CPUs / 1,536 MiB.
* Restarting an isolated two-core Nicely server between builds retained the
  learned 1 CPU / 302 MiB booking. The host server stayed running.
* Stopping the private builder during an instrumented RUN returned exit
  one on the original solve with no replay. A subsequent build while down
  logged fallback and loaded through the default builder. Restarting on
  the same volume recovered the service. A changed RUN verified the same
  cache-mount sentinel before and after restart.
* A forced prune on the private builder with a 16 GB target reclaimed
  25.68 GB, taking reported usage from 42.47 to 16.79 GB. A fresh probe
  failed its sentinel check as expected. A real build then repopulated
  the cache. This simulated space pressure without filling the host.
  Automatic GC later reduced 52.20 GB to 50.91 GB. The 48 GiB target
  is soft and excludes imported Docker images.

## How to read the measurements

The [per-build data](buildkit-holdout.csv) include the revised algorithm's
entire series and stress cases. Each row has the CPU and MiB grant seen
by Docker, the RUN envelope, and the client peak reported by Nicely.
A wave groups a pass over the five images. Slots identify parallel requests.
The ledger started empty. The first forced and first ordinary bookings each
use the declaration. Estimates update after every complete solve.

* Time starts at Docker launch inside the grant and ends when Nicely returns,
  including collection. The separate wait column includes preflight, admission
  and startup. A failed import has elapsed time through failure and no RUN
  estimate. Incomplete histories do not become zero-cost observations.
* Estimated demand takes the larger of client peak and RUN peak plus client
  memory observed during execution, rounded up to MiB. For CPU it takes the
  larger of client and RUN peak millicores. These are sizing estimates.
  The CPU record averages over intervals of about two seconds plus the final
  partial interval. A sum of overlapping step peaks can exceed the service
  quota when peaks are at different instants. Short bursts can be missed.
* For an independent check, samples about 100 ms apart sum live step and
  client cgroups in the same time bucket. The service CPU column comes
  from roughly half-second samples of the entire builder during a solve.
  Both are shown only for solo requests. Sampling can miss a short peak.
  Controls occasionally ran alongside the scheduled series. The independent
  columns include any such service activity. Neither client nor RUN figures
  capture all exporter, cache or Docker daemon work.
* Coverage and unused reservations exclude each image's first ten complete
  observations, pooling the two modes for scoring. The comparisons apply the
  original fixed declarations to the same measured runs. They cannot forecast
  how changing a CPU grant would change runtime. Idle means positive booked
  minus peak demand, so overshoots never cancel waste.

## Timing with local image output

Seconds per build, measured on this host. The warm managed median uses
the scheduled solo hits. Controls use three warm attempts per builder and
image at equal client widths (one core for transcribe, two for the backend,
three otherwise). The third remote platform import lost its Docker lease
and is excluded from the timing median. The two forced solo runs kept
mutable cache mounts. Embedded first builds had whatever layers the host
already held and an eight-core client grant. Cold timings are descriptive.

| Image | Managed warm | Remote control without collector | Embedded control | Managed forced solo | Embedded first |
|---|---:|---:|---:|---:|---:|
| transcribe-audio | 1.17 | 1.05 | 0.44 | 13.83, 11.91 | 16.40 |
| interview-frontend | 5.62 | 4.86 | 0.83 | 84.86, 87.67 | 107.79 |
| platform-frontend | 4.33 | 3.55 | 0.50 | 59.53, 62.54 | 63.39 |
| interview-backend | 2.74 | 2.01 | 0.54 | 64.42, 66.97 | 76.69 |
| process-recording | 2.17 | 1.82 | 0.48 | 83.81, 95.26 | 88.58 |

All five exceed the 20% limit, even without the collector. In the
interview-frontend remote controls, sending the tarball alone took
4.0, 5.1 and 4.4 seconds. This cost matters even for a fully cached solve.

## Bookings and convergence

All pairs in the next two tables are **MiB / cores**. The first two grants
are the declaration, first for forced and then for ordinary builds. The
third is the first learned ordinary grant. Warm figures are medians of
41 successful solo hits for platform-frontend and 42 for each other image.
Maxima are independent peaks across complete observations.

| Image | Declaration | Third grant | Warm grant | Warm measured | Max estimated | Max sampled solo memory / service CPU |
|---|---:|---:|---:|---:|---:|---:|
| transcribe-audio | 1536 / 2 | 219 / 1 | 328 / 1 | 129 / 0.77 | 1006 / 4.44 | 971 / 4.17 |
| interview-frontend | 1024 / 2 | 1395 / 2 | 1858 / 3 | 1127 / 1.79 | 3057 / 4.26 | 2996 / 4.41 |
| platform-frontend | 1536 / 2 | 1118 / 2 | 1667 / 3 | 904 / 1.86 | 2574 / 6.26 | 2468 / 4.48 |
| interview-backend | 1024 / 1 | 624 / 2 | 970 / 2 | 484 / 1.63 | 2902 / 6.35 | 2645 / 4.60 |
| process-recording | 1536 / 8 | 728 / 2 | 808 / 3 | 460 / 1.55 | 3335 / 6.92 | 2820 / 4.39 |

During the first ten observations per image there were eight memory and nine
CPU misses. One observation per mode was enough to change the next booking.
There was no stable estimate across cache states. The largest sampled client
during execution was 97 MiB. The client alone reached 1,627 MiB during
transfer. The service cgroup reached its 10 GiB limit including file cache,
with a maximum sampled anonymous footprint of 1,780 MiB. Neither service
lifetime recorded an OOM and no measured client reported one. Cache usage
ended at 51.87 GB.

### Early changes with no cache hint

A private Dockerfile copy added a build argument after each FROM. We changed
its default twice, then repeated the second input. Each cell gives grant
→ measured demand. The first edit exposes the cost of moving from a streak
of hits to a cold solve. A single update fixed memory coverage for the
second edit. The process-recording CPU envelope still exceeded the grant.

| Image | First edit | Second edit | Repeated input |
|---|---|---|---|
| transcribe-audio | 328 / 2 → 980 / 3.90 | 1329 / 4 → 885 / 3.79 | 1329 / 4 → 147 / 0.62 |
| interview-frontend | 1940 / 3 → 2540 / 4.04 | 3273 / 5 → 2540 / 4.05 | 3273 / 5 → 1170 / 1.73 |
| platform-frontend | 1765 / 3 → 1809 / 4.07 | 2339 / 5 → 1569 / 4.00 | 2339 / 5 → 1000 / 1.70 |
| interview-backend | 958 / 2 → 2156 / 4.04 | 2794 / 5 → 2174 / 4.00 | 2819 / 5 → 627 / 1.41 |
| process-recording | 762 / 2 → 2337 / 5.63 | 3033 / 6 → 2935 / 6.92 | 3777 / 7 → 481 / 1.48 |

### Coverage and waste after warm-up

The last three columns compare learned with declared, in that order.
Idle MiB and idle cores sum the positive excess per observation.
GiB·s weights the memory excess by measured wall time.

| Image | Scored | Memory misses | CPU misses | Worst memory / CPU ratios | Idle MiB | Idle cores | Idle GiB·s |
|---|---:|---:|---:|---:|---:|---:|---:|
| transcribe-audio | 66 | 1 | 2 | 2.99 / 1.95 | 16736 / 86315 | 38 / 70 | 53 / 223 |
| interview-frontend | 66 | 4 | 3 | 1.31 / 1.34 | 49024 / 3390 | 75 / 11 | 868 / 51 |
| platform-frontend | 65 | 2 | 3 | 1.61 / 3.13 | 43867 / 30625 | 64 / 8 | 653 / 224 |
| interview-backend | 66 | 1 | 5 | 2.25 / 2.02 | 33609 / 33690 | 42 / 0.15 | 565 / 144 |
| process-recording | 66 | 3 | 4 | 3.07 / 2.81 | 28118 / 63252 | 84 / 387 | 595 / 252 |

Across 329 scored builds, 11 exceeded memory and 17 exceeded CPU. Applying
the original declarations to the same demand would miss 67 and 128.
Unused memory fell 21% per observation in aggregate (171,354 versus
217,272 MiB), but longer cold jobs drove time-weighted excess to 2,735
versus 894 GiB·s. CPU excess was 303 versus 477 summed cores and 4,001
versus 3,034 core-seconds. The separate service reservation is excluded.
A live rebate could reduce waste after admission. It would not protect
against an unanticipated miss or repair the local import path.

## Before any fleet trial

Keep the existing image tasks in place. A subsequent experiment should
test an admission signal for unexpected misses, reconcile shared waiters
without falling back below recent measured demand, and resolve Docker
import latency and lease loss. Re-run the same thresholds before rollout.

If approved later, network-config would manage a version-pinned runc
builder per trusted user on build-01 and build-02, with private socket,
supervision, persistent volume, capacity limits, GC and free-space alerts.
Supertest would validate a recording-capable frontend pin and opt in one
image target at a time with a stable key, known-safe fallback and explicit
output. Start with one CI image and compare import success, hit latency,
coverage and idle capacity before adding contract and production targets.
Rollback means restoring the existing build invocation and draining the
private service. No fleet, Supertest or deployment changes were made.
