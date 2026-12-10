# Sizing Tasks

Why `nicely` exists, how to wrap a task in two minutes, and how to tune or monitor tasks later if you need to.

## Why nicely

Without a shared governor, every layer in a build sizes itself as if it owned the whole machine. When those layers nest, their guesses multiply on both a big build host and a laptop:

| Layer (each guessing on its own) | 32-core host | 10-core laptop |
|---|---:|---:|
| Task runner or agents run 4 jobs at once | 4 jobs | 4 jobs |
| Each job's test tool defaults to all cores (`4 × cores`) | 128 workers | 40 workers |
| Each job triggers a nested `-j all` build (`4 × cores` more) | +128 build threads | +40 build threads |
| **Total demand fighting for CPU and RAM** | **256 threads on 32 cores** | **80 threads on 10 cores** |

There is a maintenance cost, too. Today each layer holds its own hand-picked number in its own config file, tuned for one machine by whoever last touched it; those numbers drift, contradict each other, and nobody can say what the right value is. With `nicely`, there is one line per task and it is the same on every machine:

```sh
nicely --cpus 1..8 --key web:e2e -- playwright test --workers={cpus}
```

On the 32-core host, all 4 jobs run at 8 cores each (`4 × 8 = 32`). On the 10-core laptop, `nicely` narrows each job to fit inside 10 cores and queues overflow, while any nested `nicely` build subdivides its parent's grant instead of grabbing the whole box.

`nicely` puts one admission point in front of every heavy task on the machine. Each task states only what it is — a worker range, and optionally memory — never the size of the host. The machine decides how much width it gets right now, and history corrects sizing from real runs.

**A real before/after from `supertest` (`recording-worker:check`):**

```yaml
# Before: golangci-lint and inner Go build workers grabbed every core on the box
command: 'bash scripts/ci/check-go.sh apps/recording-worker'

# After: expose --concurrency (wired to golangci-lint, GOMAXPROCS, and GOFLAGS=-p) and wrap the leaf
command: 'nicely --cpus 1..8 -- bash scripts/ci/check-go.sh apps/recording-worker --concurrency={cpus}'
```

Over 48 hours on two 32-core build hosts (9 clean runs), `nicely` granted `recording-worker:check` widths of 1, 3, and 4 depending on load. Runs peaked at 288–360 MB, and history booked 450 MB automatically with no `--mem` flag.

<a id="1-day-one-wrap-the-leaf-and-leave-memory-undeclared"></a>
## Base case: get governed in two minutes

Wrap the **leaf** command that does the real work, never an orchestrator (`mise run`, `moon run`, `npm run`) that invokes other tasks.

### Understand the command and expose its knob first

1. **Inspect what the command runs.** Find where its parallelism comes from: worker flags (`-j`, `-n`, `--workers`), thread-pool env vars (`RAYON_NUM_THREADS`, `GOMAXPROCS`, `OMP_NUM_THREADS`), or nested build tools.
2. **Expose any missing knob.** Wire that flag to `{cpus}` or have the script read `NICELY_CPUS` so the granted width reaches the work. Do not settle for `--cpus 1` on parallel work, and do not hand out a wide `--cpus` grant the command ignores.
3. **Wrap the leaf with `--cpus` and no memory flags.** Use a range `--cpus 1..N` with floor `1` so the task can narrow under load (or `--cpus 1..all` when no ceiling is known; keep `--cpus 1` only for genuinely serial work). Omit `--mem` so history learns memory with no hard OOM kill cap.

### Intrinsic declarations only

Declare only the workload's intrinsic cores and MB — never encode host capacity (`$(nproc)`, `sysctl -n hw.ncpu`, or one machine's core count) into `--cpus` or the command.
Remove or override hardcoded worker counts in tool configs, scripts, or `.env` files so `{cpus}` / `NICELY_CPUS` controls concurrency end-to-end.

<a id="quick-decision-guide"></a>
### Pick your starting line

| Task shape | Copy-paste line | Notes |
|---|---|---|
| Parallel with a knob | `nicely --cpus 1..N --key <project>:<task> -- CMD {cpus}` | Default for parallel tests, linters, and builds; history and [auto-fit](#undeclared-ranged-auto-fit) learn memory without a hard kill cap. |
| Parallel missing a knob | Wire its worker flag or `NICELY_CPUS`, then wrap with `--cpus 1..N` | Expose the knob first so the grant controls the work ([above](#understand-the-command-and-expose-its-knob-first)). |
| Genuinely serial | `nicely --cpus 1 --key <project>:<task> -- CMD` | Only after confirming no hidden thread pools or inner parallelism; history learns memory. |

Starts containers or builds images? See [Containers and image builds](#containers-and-image-builds). For task naming (`--key` and `MOON_TARGET`) and ungoverned CI widths (`--off-cpus`), see [Task wrapper flags](reference.md#task-wrapper-nicely-flags----cmd).

**You can stop here — nothing below is required.** For most tasks, wrapping the leaf with `--cpus` and leaving memory undeclared is the right steady state.

## Optional: tuning and monitoring

Come back to this track only when a host is queueing, a task OOM-kills, or you want to verify a heavy task's scaling curve or memory split.

<a id="5-checking-and-refining-sizing-from-events-and-live-views"></a>
<a id="reading-events-yyyy-mmjsonl"></a>
### Finding mis-sized tasks

Start with the built-in reports and live views instead of reading raw logs:

1. **`nicely report --tasks` (from the next release):** Flags over-booked, under-sized, and throttled task keys directly from your event logs and tells you when nothing needs tuning.
2. **`nicely report`:** Shows the host view — what caused queue waits, booked vs. real memory, and how often the machine sat idle while tasks waited. See [`nicely report`](reference.md#nicely-report).
3. **Live views:** Use `nicely top` (or `nicely top --once` in scripts and agent shells) and `nicely status --brief` to watch running tasks, peaks against grants, and queue reasons in real time. See [Watching and status](reference.md#watching-and-status).
4. **Raw logs:** For custom per-task SQL queries or field-by-field event log definitions, see [Telemetry, Replay & OpenTelemetry](analysis.md#queries-duckdb).

#### Symptom-to-action guide

| What you see | What to do |
|---|---|
| **Tasks waiting on memory** | Find which tasks book far more memory than they use. Remove guessed fixed `--mem` so history auto-fits, split declared memory into base + per-worker, or lower a high `--cpus` floor so tasks can narrow. |
| **A task OOM-killed at its own cap** | Measured tasks automatically double the killed run in history until a clean run settles it. If kills repeat on fresh hosts or under `--unmeasured`, raise the declaration, bench for base + per-worker, or drop declared memory if a hard cap is unnecessary. |
| **Booked memory far above peak** | History raises declarations and never lowers them. After ruling out a recent spike, remove declared `--mem` / `--mem-per-worker` so history sizes it, lower the declaration, or bench to move fixed memory into `--mem-per-worker`. |
| **Heavy CPU throttling on Linux** | The command is spawning more threads than `{cpus}`. Wire `{cpus}` or `NICELY_CPUS` into its worker flag ([above](#understand-the-command-and-expose-its-knob-first)); raise `--cpus` only if the tool genuinely cannot be constrained. |

For the exact event fields, DuckDB queries, and cap formulas behind these signals, see [Queries (DuckDB)](analysis.md#queries-duckdb), [Memory learning](how-it-works.md#memory-learning), and [Troubleshooting](troubleshooting.md).

<a id="2-how-history-and-auto-fit-learn"></a>
### How history and auto-fit learn

After each run, `nicely` records a compact per-key entry and sizes future bookings with 25% headroom above the highest recent peak, ignoring very short runs that a sampler can miss. It also caps future CPU widths when a command never keeps its granted workers busy, charges the pool by learned peak CPU instead of full width, and isolates container-task client history automatically.

For most tasks there is nothing to configure — just give every non-moon task a stable `--key` so its runs accumulate under one history. See [History, learned limits, and peak charging](how-it-works.md#2-history-learned-limits-and-peak-charging) for the window size, headroom rules, and CPU charging mechanics.

#### Undeclared ranged auto-fit

When a ranged task leaves memory undeclared, `nicely` starts with a flat memory estimate and automatically switches to a base + per-worker line once clean runs span at least double in width (for example widths 2 and 4). Bookings then scale down when the task narrows under load, stay capped past twice the widest observed run until a wider run arrives, and never turn on a hard OOM kill limit.

Nothing extra is needed on your part; only declare memory or run `nicely bench` if wide runs happen too rarely to stay in the rolling window. See [Memory learning](how-it-works.md#memory-learning) for the upper-envelope fit and extrapolation cap.

#### What each run outcome contributes

Clean runs teach memory, duration, and CPU width; very short clean runs skip multi-width fitting but still protect against high memory spikes. OOM-killed runs double the failed booking as a temporary floor until a clean run settles them, while non-zero failures and signal cancellations act only as a memory floor without skewing duration or CPU estimates. Unmeasured runs stay separate from measured memory and CPU history.

For the complete per-outcome matrix (including settlement widths and wrapper crashes), see [Run outcomes and history](how-it-works.md#run-outcomes-and-history).

<a id="3-when-to-declare-memory"></a>
### When to declare memory

Leave memory undeclared unless one of these four situations applies:

1. **First runs must not overshoot.** On a fresh host or new key with no history, an undeclared task books zero memory on run one; declaring memory reserves its budget immediately.
2. **The lane needs a hard memory limit.** Undeclared tasks are never killed by `nicely`; only declaring memory enables the hard kill cap.
3. **A ranged task needs width-proportional bookings from run one** (or its natural widths stay too narrow for undeclared auto-fit to activate). Declare both `--mem` and `--mem-per-worker` together; fixed `--mem` alone always stays flat.
4. **The command reads `{mem}` when governing is off, or starts containers** needing `--container-mem` / `--container-mem-per-worker` (see [Containers and image builds](#containers-and-image-builds)).

See [Task wrapper flags](reference.md#task-wrapper-nicely-flags----cmd) for flag syntax and [Memory learning](how-it-works.md#memory-learning) for how declarations combine with history.

#### Floors, hard caps, and `--unmeasured`

- **Declarations are floors:** History raises bookings above declared memory and never drops below them. When writing a ranged declaration by hand, verify that your base + per-worker total with headroom covers peaks at every width, not just the top width (never hand-fit around a failed `nicely bench` run; see [No hand-fit fallbacks around a failed memory fit](#no-hand-fit-fallbacks-around-a-failed-memory-fit)).
- **Hard kill cap:** Declaring memory turns on a hard kill limit with headroom above the grant (systemd memory limits with swap off on Linux, a polling watchdog on macOS).
- **`--unmeasured` is not exempt:** Declaring memory alongside `--unmeasured` still enforces the hard kill limit and CPU quota on the wrapped command itself. Because `--unmeasured` ignores history, an OOM kill repeats on the next run until you raise the declaration.

For the exact cap formula and platform enforcement details, see [Enforcement and crash recovery](how-it-works.md#1-enforcement-and-crash-recovery).

#### Using `--provisional` and reading the probe

Add `--provisional` when onboarding a new task if you want conservative defaults for omitted flags and a one-run peak reading printed to stderr:

```sh
nicely --provisional --cpus 1..8 --key api:test -- pytest -n {cpus}
```

> [!WARNING]
> **Do not blindly paste `--mem` from the probe onto a ranged task.** The one-run probe only emits fixed `--mem`, never `--mem-per-worker`. Pasting fixed `--mem` onto a ranged task disables undeclared ranged auto-fit, locks in a flat floor across all widths, and turns on hard OOM kills from a single run.

Remove `--provisional` once the first run looks reasonable, and treat low-confidence readings from very short, throttled, or noisy runs as advisory only. For exact defaults, trigger rules, reason codes, and the JSON probe schema, see [One-run advisory probe](reference.md#one-run-advisory-probe).

<a id="4-when-to-run-nicely-bench-and-picking-cpu-knees"></a>
### Benchmarking with `nicely bench`

`nicely bench` is optional, not step one. Run it when you need a verified `--mem` + `--mem-per-worker` split from run one, want a measured CPU scaling knee for a heavy or fixed-width task, or want to sweep widths that normal runs never hit.

```sh
nicely bench --key web:e2e --class gate -- playwright test --workers={cpus}
```

Pass `{cpus}` (or read `NICELY_CPUS`) so each width changes worker count, and pass `--class gate` so bench runs queue ahead of background CI. `nicely bench` sweeps widths, excludes queue wait from timings, and writes a JSON report to stdout. See [`nicely bench`](reference.md#sizing-tasks-nicely-bench) for flags, sweep rules, and the full output schema.

#### Timing vs. memory validity and exit `1`

`nicely bench` checks timing validity and memory validity separately. Outside CPU load or missing samples can disqualify the CPU knee while still yielding a valid memory fit, whereas command failures, short grants, nested clamps, or memory pressure disqualify both; very short runs contribute no memory evidence.

Whenever any swept run fails or a ranged memory fit cannot be verified, `nicely bench` still prints its JSON report, writes remediation advice to stderr, and exits `1`. Follow that advice — fix failing runs, rerun transient widths, or bench the unwrapped inner leaf for a nested clamp — rather than guessing. See [`nicely bench`](reference.md#sizing-tasks-nicely-bench) for the exact validity rules and fields.

#### Fix non-zero failures before sizing

If `nicely bench` exits non-zero because the command failed at any swept width, **fix the failure before sizing the task**. A failing command can exit early, skip whole test or build phases, or break only at wider concurrency, so neither its peaks nor the remaining passing widths are reliable. Fix the underlying bug or harness until every swept width exits `0`, then rerun `nicely bench`.

#### No hand-fit fallbacks around a failed memory fit

When `nicely bench` exits `1` because it could not verify a memory fit, **never hand-fit a partial declaration or invent a fixed-only `--mem` fallback** from the surviving widths. A guessed fixed `--mem` on a ranged task disables [undeclared ranged auto-fit](#undeclared-ranged-auto-fit), locks in an unverified floor, and turns on hard OOM kills. Resolve the cause printed on stderr until `nicely bench` exits `0`, or leave memory undeclared so history learns without a hard kill cap.

<a id="reading-cpu-knees-marginal_eff-vs-util"></a>
#### Reading CPU knees

Most ranged tasks do not need a tight manual CPU ceiling because history trims idle widths and charges by learned peak CPU automatically. Spend time finding a tight knee mainly for fixed-width tasks or heavy suites that contend for shared resources.

`nicely bench` chooses its proposed CPU ceiling from marginal speedup per added core, and separately reports average core utilization to distinguish parallelism limits from contention. If your repository enforces a stricter utilization floor on heavy tasks, read utilization directly from the bench report or production logs ([Query 3](analysis.md#3-cpu-cores-used-against-cores-granted)); see [`nicely bench`](reference.md#sizing-tasks-nicely-bench) for the exact fields and thresholds.

#### Container caveat

`nicely bench` does not accept `--container-mem` or `--container-mem-per-worker`.

##### Container memory in bench

Whether `nicely bench` observes container memory depends on the host and Docker cgroup driver (assuming the command passes `$NICELY_CONTAINER_ARGS` or `NICELY_CGROUP_PARENT`). On sliced Linux with the systemd cgroup driver (rootless or rootful Docker), `nicely bench` measures containers alongside the command and folds their combined peak into one memory proposal, so you split client and container memory manually when declaring `--container-mem*`. On macOS and unsliced Linux (or rootful Docker without the systemd driver), `nicely bench` cannot observe container memory.

See [Sizing a container lane](containers.md#sizing-a-container-lane) and [`nicely bench`](reference.md#sizing-tasks-nicely-bench) for platform details and how to separate client from container memory.

<a id="6-containers-and-image-builds"></a>
### Containers and image builds

- **Containers:** Pass `$NICELY_CONTAINER_ARGS` unquoted on `docker run` / `docker create` (or `NICELY_CGROUP_PARENT` for Docker API callers such as testcontainers) and forward `{cpus}` into the container's worker count. Declare `--container-mem` and/or `--container-mem-per-worker` for cross-OS and macOS Docker VM budgeting; client `--mem` is optional because history learns client memory separately. **Never add `--unmeasured` to ranged `--container-mem*` tasks** — it disables elastic narrowing and client history. See [Governing Containers](containers.md#sizing-a-container-lane) for platform enforcement and measurement details.
- **Image builds (`docker build`, `docker buildx`, BuildKit):** `--cgroup-parent` applies to runtime containers, not image builds — embedded BuildKit ignores it and runs build steps outside `nicely`'s task slice. Wrap image builds with `--unmeasured` and stand-in `--cpus` + `--mem` bookings so admission reserves their share without shrinking bookings from tiny CLI measurements (hard caps still apply to the client command; see [Floors, hard caps, and `--unmeasured`](#floors-hard-caps-and---unmeasured)). For host-wide BuildKit memory visibility on Linux, configure [`daemon_cgroups`](reference.md#opt-in-and-configuration-precedence); see [What is not covered and known gaps](containers.md#what-is-not-covered-and-known-gaps) for the mechanics and host evidence.

### When to stop tuning

Stop tuning once `nicely report --tasks` (from the next release) says `"nothing needs tuning"` or `"Savings here are small; tuning is optional."` — and until then, once `nicely report` looks boring: no repeated OOM kills at task caps, no heavily throttled parallel commands, and no long stretches of queued work sitting behind over-booked declarations. Do not chase decimals between booked and peak memory; history's built-in headroom exists so ordinary drift corrects itself without hand-editing flags.

## Planned, not released

> [!NOTE]
> The features below are **planned, not yet released** in any version of `nicely` — do not look for
> them in the CLI or docs yet:
>
> - **`nicely report --tasks` (from the next release):** per-task summary flagging over-booked,
>   under-sized, and throttled task keys directly from your event logs, and telling you when nothing
>   needs tuning.
> - **macOS container measurement by label:** measuring per-task container memory inside the macOS
>   Docker VM via the `nicely.task=<id>` label.

## Where to go next

- Need exact flag syntax, defaults, or JSON schemas? See [CLI, Config & Environment Reference](reference.md).
- Want scheduler, hull-fit, and backstop internals? See [How nicely Works](how-it-works.md).
- Wrapping Docker or testcontainers workloads? See [Governing Containers](containers.md).
- Querying event logs with DuckDB? See [Telemetry, Replay & OpenTelemetry](analysis.md).
- Running against an older server binary? See [Versions, Handoff & Troubleshooting](troubleshooting.md#how-a-wrapper-handles-version-differences).
