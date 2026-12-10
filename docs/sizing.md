# Sizing Tasks

An ordered workflow for picking `nicely` flags in a client repository and refining them from real
runs.

- Need flag syntax, defaults, or JSON schemas? See [CLI, Config & Environment Reference](reference.md).
- Want scheduler, history, and backstop internals? See [How nicely Works](how-it-works.md).
- Wrapping Docker or testcontainers tasks? See [Governing Containers](containers.md).
- Querying `events-YYYY-MM.jsonl` with DuckDB? See [Telemetry, Replay & OpenTelemetry](analysis.md).

Every step below describes released behavior only and notes the minimum `nicely` version it needs.

## 1. Day one: wrap the leaf and get a first line

*Requires `≥ 0.8.24` for `--provisional` and the one-run probe (`≥ 0.8.0` for `1..` / `1..all`,
`≥ 0.8.6` for `--off-cpus`, `≥ 0.8.9` for no-cap undeclared history).*

Wrap the **leaf** command that does the real work, never an orchestrator (`mise run`, `moon run`,
`npm run`) that calls other tasks. Give every non-moon task a stable `--key <project>:<task>`
(inside a moon task, leave `--key` out so `MOON_TARGET` names it).

1. **Declare `--cpus`:**
   - If the tool accepts a worker count, declare a range `--cpus A..N` and pass `{cpus}` to its
     worker flag. Set the floor `A` to the lowest width that passes reliably (almost always `1`).
     Set `N` to a reasonable ceiling, or use open-ended `--cpus 1..all` (`≥ 0.8.0`) when no lower
     ceiling is known.
   - If the tool has no worker knob, use `--cpus 1`.
   - If the task also runs on ungoverned CI hosts that need a different width than the ceiling, add
     `--off-cpus M` (`≥ 0.8.6`).
2. **Declare no memory.** Leave `--mem` and `--mem-per-worker` off at first. Without declared
   memory, `nicely` learns the task's booking charge from history without turning on a hard OOM kill
   cap (`≥ 0.8.9`), so a new task will not die on its first run from a bad guess.
3. **Add `--provisional` for a first-run sizing line (`≥ 0.8.24`):**

   ```sh
   nicely --provisional --cpus 1..8 --key api:test -- pytest -n {cpus}
   ```

   On a governed host, `--provisional` keeps any flags you declared and books conservative
   defaults for omitted ones: `--cpus 1..2` whenever `--cpus` is omitted, and, while the key has no
   measured history, `512M` fixed memory (with no kill cap) when neither `--mem` nor
   `--mem-per-worker` is declared. When `CMD` exits,
   `nicely` prints one paste-ready sizing line on stderr:

   ```text
   nicely: provisional sizing (confidence medium): --cpus 1..4 --mem 500M
   ```

   Pass `--probe-json` (or set `NICELY_PROBE_JSON=1`) for single-line JSON instead of text; set
   `NICELY_PROBE=0` to silence the probe.

   > [!NOTE]
   > The probe also fires automatically **without** `--provisional`, but only when **no** sizing
   > flag (`--cpus`, `--mem`, `--mem-per-worker`, `--container-mem`, `--container-mem-per-worker`)
   > is passed on a history-less named key (`--key` or `MOON_TARGET`). Because declaring
   > `--cpus 1..N` counts as a sizing flag, include `--provisional` whenever you declare `--cpus`
   > and want the probe line. Omitting both `--provisional` and `--cpus` defaults `--cpus` to `1`.

### Reading the probe line (`≥ 0.8.24`)

- **Confidence words:** The probe emits only **`medium`** (no caveats) or **`low`** (followed by
  reason codes). One run never produces `high`.
- **Low-confidence reasons:**
  - `short_run`: run lasted under `400 ms` (too short for the 200 ms memory sampler, so `--mem` and
    `--container-mem` are omitted).
  - `throttled`: Linux cgroup CPU throttling exceeded `20%` of wall time (`throttled_ratio > 0.2`) —
    the command likely spawned more threads than `{cpus}`.
  - `over_grant_peak`: on macOS or uncapped runs without `throttled_usec`, 1-second peak CPU
    exceeded `1.25 × granted_cpus`.
  - `noisy_host`: the server granted fewer CPUs than requested, outside host load exceeded
    `max(1, machine_cpus / 8)` cores, or host memory pressure was active.
  - `suspected_cache_hit`: run finished in under `2000 ms`, so peaks may reflect a cached run.
- **What the probe proposes:**
  - CPU: `1..hi` where `hi = max(ceil(cpu_ms / dur_ms), ceil(peak_mc / 1000))`, clamped to `2..=8`
    (if the raw ceiling exceeded `8`, the line adds `; cpu capped at 8`).
  - Memory: fixed `--mem` = `ceil(client_peak_mb × 1.25)`. The one-run probe never proposes
    `--mem-per-worker`. On sliced Linux, it also proposes `--container-mem` when the task slice peak
    exceeded the client scope peak; elsewhere it notes `; container-mem not observable here`.
- **Refusal (`containers_outside_slice`, sliced Linux only):** If a container CLI (`docker`,
  `podman`, `nerdctl`, `compose`) ran outside the task slice (`slice_peak == scope_peak` and
  `used_cores < 0.1`), the probe refuses to guess and tells you to pass `$NICELY_CONTAINER_ARGS`.

**Repeated flags (`≥ 0.8.24`):** Passing any value flag (`--cpus`, `--mem`, `--mem-per-worker`,
`--container-mem`, `--container-mem-per-worker`, `--off-cpus`, `--key`, `--class`) more than once
exits `64` without running `CMD`. Boolean flags (`--unmeasured`, `--provisional`, `--probe-json`)
are idempotent.

Once the first run looks sane, remove `--provisional`. For most tasks, you can stop here and let
history size the task.

## 2. Let history size it (the default)

*Requires `≥ 0.8.9` for no-cap undeclared history and `--unmeasured`, `≥ 0.8.16` for `client_only`
separation, `≥ 0.8.17` for multi-width upper-envelope fitting, and `≥ 0.6.0` for fractional peak
CPU charging.*

For most tasks, leaving memory undeclared and keeping `--cpus 1..N` is the right steady state. After
each run, `nicely` appends one line to `$XDG_STATE_HOME/nicely/mem/<key>-<hash>` and uses it on the
next run:

- **Window:** the last **10** runs per key (`KEEP = 10`).
- **Headroom:** **25%** (`HEADROOM = 1.25`, rounded up) above the **maximum** observed peak in the
  window (not a percentile, so a 1-in-10 spike still fits).
- **Undeclared memory:** without `--mem` or `--mem-per-worker`, `nicely` sizes bookings from
  history without enabling a hard OOM kill limit (`≥ 0.8.9`). Once the ring holds clean runs
  (`≥ 400 ms`) whose widths span at least **2×** (`widest ≥ 2 × narrowest`, which also requires at
  least two distinct widths), `nicely` fits the per-width upper envelope `F + p·w` (`F ≥ 0`,
  `p ≥ 0`) with `1.25×` headroom—narrow grants book less on tasks that grow with width, flat tasks
  stay flat, per-run floors still hold at every width `w`, bookings at `w ≥ W` never drop below the
  flat `max × 1.25` figure, and extrapolation past the widest observed clean width `W` is capped at
  `max(flat, fit(W)) + p·(w − W)`. With fewer than two distinct clean widths or a span under `2×`,
  it falls back to the flat charge `ceil(max(peak_mb) × 1.25)`. Auto-fitting a per-worker slope
  never enables `MemoryMax` or the watchdog kill cap.
- **Declared memory is a floor:** history raises bookings above your declared `--mem` /
  `--mem-per-worker` when measured peaks are higher, and never drops below your declaration.
- **CPU width cap and peak charging:** if runs with extra workers stay below their width over
  1-second windows, history caps future grants at `peak + 25%` (never below `--cpus` floor), and
  `v1_peak` (`≥ 0.6.0`) charges the CPU pool by learned 1-second peak millicores rather than full
  width.
- **`client_only` marks (`≥ 0.8.16`):** runs declaring `--container-mem` or
  `--container-mem-per-worker` record client-only peaks marked `client_only`. Memory fitting,
  floors, and kill settlement read only entries with the same `client_only` mark as the request, so
  container memory is neither double-counted nor dropped. Duration and CPU-peak learning use all
  measured runs regardless of `client_only`.

### What each run outcome contributes to history

| Run outcome | Memory booking & fit | Duration (`est_ms`) & CPU (`peak_mc`, `cap`) |
|---|---|---|
| **Clean run** (exit `0`, `≥ 400 ms`) | Feeds memory estimate and multi-width fit; settles older `killed` runs (at `≤ workers` for per-worker, any width for fixed). | Feeds duration, Amdahl model, `cores`, `peak_mc`, and width `cap`. |
| **Clean short run** (`< 400 ms`) | Excluded from multi-width fit points (200 ms sampler may miss its peak), but still enforces the `1.25 × peak` floor if its peak is high. | Same as clean run. |
| **OOM-killed run** (`killed`) | Excluded from multi-width fit points. Records `2 × max(peak, cap)` (or `2 × max(scope_peak, cap_mb(client_mem))` on sliced Linux with container memory) as a floor until a later clean run with the same `client_only` mark settles it. | Excluded from duration. Feeds `cores`, `peak_mc`, and `cap` only if no clean run is in the ring. |
| **Failed run** (`failed`, nonzero exit without OOM) | Excluded from multi-width fit points. Acts as a memory floor only (never lowers a declaration; when every run in the ring is `failed`, only raises above declared memory). | Excluded from duration and CPU metrics. |
| **Cancelled run** | Signal cancellation (`SIGINT`, `SIGTERM`, `SIGHUP`, `SIGQUIT`, or leader `SIGKILL`) is recorded as `failed` (memory floor only). Unclean wrapper `SIGKILL` or cancellation while queued writes no history entry (`reclaimed: true` or `ran: false` in `events-*.jsonl`). | Excluded. |
| **Unmeasured run** (`--unmeasured`, `≥ 0.8.9`) | Ignored by all measured memory sizing and floors; an `--unmeasured` task ignores measured memory history. | Ignored by CPU metrics; finished runs still inform wall duration (`est_ms`). |

## 3. When to declare memory

*Requires `≥ 0.8.17` for multi-width upper-envelope shape fitting and the `1..=hi` floor invariant,
and `≥ 0.8.20` for Linux ancestor cgroup ceiling bounds.*

Declare `--mem` and/or `--mem-per-worker` only when one of these applies:

1. **First runs must not overshoot.** On a fresh host or new key with no history, an undeclared task
   books `0 MB` (`512M` with `--provisional`). Declaring memory reserves its budget from run one.
2. **The lane needs a hard memory limit.** Undeclared tasks have no `MemoryMax` (Linux) and no
   watchdog kill limit (macOS). Only declaring memory enables the hard cap
   `cap_mb(m) = max(1.5 × m, m + 256 MB)` (bounded by any Linux ancestor cgroup `memory.max`
   ceiling, `≥ 0.8.20`).
3. **A ranged task needs width-proportional bookings from run one (or over a narrow width span).**
   Undeclared ranged tasks automatically fit `F + p·w` once clean history spans `≥ 2×` in width,
   but fall back to a flat charge before two widths spanning `≥ 2×` are observed (and fixed-only
   `--mem` declarations stay flat). Declaring base `--mem` + `--mem-per-worker` lets the server
   pick the widest width that fits free memory (`mem_fixed + w × mem_per_worker`) from run one and
   activates multi-width shape fitting (`≥ 0.8.17`) at any two distinct widths.
4. **The command reads `{mem}` / `NICELY_MEM_MB` when governing is off** (ungoverned `{mem}` is
   `mem_fixed + width × mem_per_worker`, which is `0` unless declared), or **starts containers**
   (`--container-mem` / `--container-mem-per-worker`; see Section 7).

### The `1.25 × peak` rule at every measured width (`≥ 0.8.17`)

Starting in `0.8.17`, when `--mem-per-worker` is declared and the 10-run ring holds clean runs
(`≥ 400 ms`) at two or more distinct widths, `nicely` fits the tightest non-decreasing upper
envelope `mem(w) = F + p·w` (`F ≥ 0`, `p ≥ 0`), applies `1.25×` headroom (`HEADROOM = 1.25`), and
combines it with your declaration. Undeclared tasks (neither `--mem` nor `--mem-per-worker`) run
the same upper-envelope fit once clean evidence spans at least `2×` in width (with extrapolation
past the widest observed clean width `W` capped at `max(flat, fit(W)) + p·(w − W)`, bookings at
`w ≥ W` never below `flat`, and no hard memory limit). At **every** width `w` in `1..=hi`
(including grants clamped below your floor `lo` and `--off-cpus` fallbacks), the resulting booking
satisfies both:

```text
F + p·w >= ceil(peak_mb(r) × 1.25)        for every active run r with workers <= w
F + p·w >= declared_fixed + declared_pw·w
```

Apply the same rule when writing a ranged declaration by hand: check that
`mem + mem_per_worker × w ≥ ceil(peak_mb × 1.25)` at every measured width `w`, not just at the top
width.

## 4. When to bench (`nicely bench`)

*Requires `≥ 0.8.12` for `nicely bench`, `≥ 0.8.13` for the `400 ms` memory threshold, `≥ 0.8.15`
for `--class` and separate run/queue timing, and `≥ 0.8.25` for separate timing vs. memory validity,
verified ranged fits, and exit `1` with rerun advice.*

`nicely bench` is the exception, not step one. Run it when:

- you are adding a ranged task and need a verified `--mem` + `--mem-per-worker` split; or
- normal runs have clustered at one width, leaving widths never observed in history.

```sh
nicely bench --key api:test --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
```

- Always pass `{cpus}` (or read `NICELY_CPUS`) in `CMD` so each width changes worker count; without
  it `nicely bench` warns on stderr, and on macOS there is no OS CPU cap to force narrower runs.
- Pass `--class gate` (`≥ 0.8.15`) so bench runs queue ahead of background CI.
- By default, `--widths auto` sweeps `1, 2, 4, …` up to host cores (always including `1` and host
  cores) with `--repeat 3`, then bisects one midpoint `(lo + hi) / 2` across the knee.
- `runs[].duration_ms` and `widths[].median_ms` exclude grant wait (`runs[].wait_ms` is tracked
  separately and broken out on stderr).
- Output is one JSON object (`schema: 1`) on stdout (`widths`, `knee`, `mem`, `proposed`, `notes`).

### What outside load invalidates — and what it doesn't (`≥ 0.8.25`)

Timing validity (`widths[].valid`) and memory validity (`widths[].mem_valid`) are checked
separately:

- **Disqualifies timing only:** `outside_load` (`cpus_outside_max > max(1, machine_cpus / 8)`) and
  `unsampled` (no covering server sample). Memory peaks barely move under outside CPU load, so
  `mem.fit` and `proposed.mem` / `proposed.mem_per_worker` can still succeed even when a busy host
  causes `knee.verdict: "INSUFFICIENT"`.
- **Disqualifies both timing and memory:** `failed` (nonzero exit or missing events), `short_grant`
  (`granted < width`), `nested_clamp` (an inner `nicely` declared a narrower CPU top than the bench
  width), and `mem_pressure` (`mem_backstop` true, macOS pressure above `normal`, or Linux PSI
  `≥ 10%`).
- Runs under `400 ms` (`MIN_MEM_EVIDENCE_MS`) contribute no memory evidence.

### Reading exit `1`, repeats, and nested-clamp advice (`≥ 0.8.25`)

`nicely bench` exits `1` if any run failed, events were missing, or a ranged sweep could not verify
`fixed_mb + per_worker_mb × w ≥ peak_mb × 1.25` at every memory-valid width (`mem.checks` or fewer
than 2 memory-valid widths with runs `≥ 400 ms`). It still prints the full JSON report on stdout
(`mem.fit: "failed"`, `proposed.mem: null`, `proposed.mem_per_worker: null`) and writes remediation
advice (`mem.advice`) to stderr:

- **Retryable failures** (`failed`, `short_grant`, `mem_pressure`, failed check): rerun the widths
  named in `mem.advice` with `--widths … --repeat N` (bench recommends at least `max(runs_seen, 2)`;
  increase `--repeat` further when timing steps are marked `"noisy": true`).
- **`nested_clamp`:** the command you benched already calls `nicely` internally with a smaller
  `--cpus` ceiling. `mem.advice` tells you to bench the **unwrapped inner leaf command** instead of
  the outer wrapper.

## 5. Picking the CPU knee

*Requires `≥ 0.8.12` for `nicely bench` (`≥ 0.6.0` for `v1_peak` peak charging).*

Most ranged tasks do not need a tight manual CPU ceiling: history's learned width cap (`peak + 25%`)
and `v1_peak` peak charging already prevent idle-core waste. Invest in finding an exact knee only
for **core-hour-heavy tasks** (especially contention-bound ones) or **fixed-width tasks**
(`--cpus N`).

In `nicely bench` JSON, read two distinct metrics per width:

- **`widths[].marginal_eff`:** marginal speedup per added core,
  `(speedup(w) - speedup(prev)) / (w - prev)`. `nicely bench`'s built-in `--knee-eff` default is
  **`0.5`** — that threshold governs `knee.width` and `proposed.cpus` based on marginal speedup, not
  core utilisation.
- **`widths[].util`:** mean core utilisation, `cpu_ms / (width × duration_ms)` across runs at that
  width. `nicely bench` compares `util` against `0.6` (`UTIL_PARALLELISM_THRESHOLD`) only to label
  `knee.reason` at the first width past the knee (`PARALLELISM` if `< 0.6`, meaning extra cores sat
  idle; `CONTENTION` if `≥ 0.6`, meaning cores stayed busy without speeding up). It does not cut off
  `proposed.cpus` on `util`.

If your repository enforces a core-hour efficiency policy on heavy tasks, read `widths[].util`
directly (or `cpu_ms / duration_ms / width` from production logs via
[Query 3 in docs/analysis.md](analysis.md#3-cpu-cores-used-against-cores-granted)). For example, a
client policy might cap `--cpus 1..N` at the widest width where `util >= 0.5` — treat that `0.5`
utilisation cut-off as an example client policy, not a `nicely` constant.

## 6. Refining over time

*Requires `≥ 0.6.0` for `events-YYYY-MM.jsonl` task records, `nicely status`, and `nicely top`;
`≥ 0.8.12` for `throttled_usec`; `≥ 0.8.14` for `container_mem` waits; `≥ 0.8.23` for
`container_peak_mb` and `daemon_peak_mb`.*

Watch four signals across `$XDG_STATE_HOME/nicely/events-YYYY-MM.jsonl` (`kind: "task"` records),
`nicely status --brief` / `--json`, and `nicely top`:

| Signal | Where to read it | What to change |
|---|---|---|
| **Waits labelled `mem` (or `container_mem`)** | `wait_by.mem` / `wait_by.container_mem` in `events-*.jsonl` ([Query 4](analysis.md#4-where-the-waiting-went)); `blocked by mem` / `container_mem` in `nicely status --brief` (`--json` `blocked`/`why`) and `nicely top` Queue pane. | Find tasks over-booking memory (row 3 below); split fixed `--mem` or `--container-mem` into base + per-worker on ranged tasks; lower a high `--cpus` floor (`A`) so tasks can start narrower. |
| **OOM at its own cap** | Wrapper stderr (`nicely: killed, exceeded memory grant …`); `oom: true` in `events-*.jsonl`; trailing `killed` token in `$XDG_STATE_HOME/nicely/mem/<key>-<hash>`; `oom` entries in `nicely top` Events pane. *(An undeclared task hit by host OOM logs `no memory declared, so no cap` and sets `oom: false`.)* | Remember `cap_mb(m) = max(1.5 × m, m + 256 MB)`. Locally, history already doubles the killed run (`2 × max(peak, cap)`) until settled. If kills recur on fresh hosts/keys (or under `--unmeasured`), raise `--mem` / `--mem-per-worker`, bench a ranged task for base + per-worker, or drop declared memory if a hard cap is unnecessary. |
| **Booking far above peak** | `mem_mb` vs `peak_mb` in `events-*.jsonl` ([Query 2](analysis.md#2-memory-estimate-and-grant-against-what-was-used)), plus `container_mem_*` vs `container_peak_mb` (sliced Linux) or `daemon_peak_mb` (Linux `--unmeasured`); live `peak_mb` vs `mem_mb` under `running` in `nicely status --json`, and `mem` (now) and `peak/grant` in the `nicely top` Running pane. | History raises declarations and never lowers them. If `peak_mb` stays far below `mem_mb` (after ruling out a single spike in the last 10 runs), lower the declared `--mem` / `--mem-per-worker`, remove it so history sizes it, or re-bench a ranged task to move fixed memory into `--mem-per-worker`. |
| **High throttled time** | Linux cgroup slice/scope runs only (`≥ 0.8.12`, absent on macOS and non-cgroup runs): `throttled_usec` in `events-*.jsonl` (`throttled_usec / (duration_ms * 1000) > 0.2` indicates overthreading), `throttled_ratio` / `"warning": "overthreaded"` in `nicely bench`, and `observed.throttled_ratio` / `throttled` in `--probe-json`. *(Not shown in `nicely status` or `nicely top`.)* | The command is spawning more threads than `{cpus}`. Wire `{cpus}` or `NICELY_CPUS` into the tool's thread/worker flag (e.g. `RAYON_NUM_THREADS={cpus}`, `-j {cpus}`), or raise `--cpus` if the tool has no knob. |

Released `wait_by` labels (through `0.8.26`) are `cpu`, `mem`, `container_mem`, `reservation`,
`backstop` (CPU feedback or OS memory pressure), `priority`, `unknown`, and `parent` (nested
tasks). From `0.9.0`: `cpu_feedback` splits out of `backstop` (leaving `backstop` for OS
memory-pressure pauses only), and queued tail tasks that cannot fit the current room charge their
own shortfall (`mem`, `cpu`, `cpu_feedback`, `container_mem`, `backstop`) instead of `reservation`
or `priority`.

## 7. Containers and image builds

**Containers** (*requires `≥ 0.8.12` for `NICELY_CONTAINER_ARGS`, `≥ 0.8.14` for `--container-mem`,
`≥ 0.8.21` for `--container-mem-per-worker`, `≥ 0.8.23` for `container_peak_mb` telemetry*):
declare client memory (`--mem` / `--mem-per-worker`) alongside container memory (`--container-mem` /
`--container-mem-per-worker`), pass `$NICELY_CONTAINER_ARGS` unquoted (or `NICELY_CGROUP_PARENT` for
Docker API callers such as testcontainers), and forward `{cpus}` to the container's worker count.
Container usage can only be measured on **sliced Linux with rootless Docker and the systemd cgroup
driver**; on **macOS** (Docker VM), **rootful Docker on Linux**, and **unsliced Linux**
(`NICELY_CGROUP=0` or missing `busctl`), containers run outside the task's cgroup and cannot be
measured by history, `nicely bench`, or the one-run probe (`container-mem not observable here`).
Measure container lanes on sliced Linux and split client from container memory following
[Governing Containers — Sizing a container lane](containers.md#sizing-a-container-lane).

**Image builds** (*requires `≥ 0.8.9` for `--unmeasured`, `≥ 0.8.23` for Linux daemon telemetry*):
`docker build`, `docker buildx`, and BuildKit execute inside the Docker daemon outside any task
slice and cannot be placed inside the task's cgroup via `NICELY_CONTAINER_ARGS`. Wrap them with
`--unmeasured` and explicit stand-in `--cpus` and `--mem` declarations so admission books their
share without letting near-zero CLI measurements shrink future runs (`--unmeasured` suppresses
`--provisional` and the one-run probe, and its runs never feed measured memory/CPU history; on
Linux, `daemon_peak_mb` and `daemon_shared` record telemetry-only `docker.service` deltas for
observation only). See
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
