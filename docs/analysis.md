# Telemetry and Replay

`nicely serve` writes two complementary local JSONL logs under `$XDG_STATE_HOME/nicely/` (default
`~/.local/state/nicely/`):

- **Monthly event record (`events-YYYY-MM.jsonl`, UTC):** append-only summary of every server
  start, run start/finish, completed task (including nested tasks), and 10-second machine sample.
  Use this for DuckDB performance analysis and knee discovery.
- **Checkpointed input segments (`inputs-YYYY-MM-DD-<instance>-<seq>.jsonl`, `0600`):** exact wire
  packets and batches fed into the pure-step engine, retained for 14 days. Use this for
  byte-for-byte deterministic offline replay (`nicely replay`).

Event files rotate monthly. Delete old `events-*.jsonl` months when you no longer need them.
Every event line is a JSON object with `t` (Unix epoch milliseconds) and `kind`.

## How telemetry and replay fit together

During live operation, the server records both raw engine inputs (`inputs-*.jsonl`) and emitted
outcomes (`events-YYYY-MM.jsonl`). Optionally, setting `NICELY_LOG` writes live debug events
(`want`, `grant`, `grant_end`, `oom`, `resize`, `state`). Offline, you can query
`events-*.jsonl` with DuckDB, or replay either `inputs-*.jsonl` (exact) or `events-*.jsonl` (approximate) through `nicely replay`.

```mermaid
flowchart LR
    server["nicely serve"] --> events["events-YYYY-MM.jsonl (monthly summary)"]
    server --> inputs["inputs-YYYY-MM-DD-instance-seq.jsonl (0600, 14d)"]
    server -. "optional NICELY_LOG" .-> debug["Live debug event log"]

    events --> duckdb["DuckDB SQL queries"]
    events --> replayEv["nicely replay FILE --events (approximate)"]
    inputs --> replayIn["nicely replay FILE (deterministic)"]
```

## Event record kinds (`events-YYYY-MM.jsonl`)

### `task`: one per task, when it ends

Nested tasks (a `nicely` wrapper started inside an already-governed task) are recorded as `kind:
"task"` too, with `parent` set to their enclosing task's label. The parent wrapper schedules them
from its own grant and forwards their record (`NESTED <json>`) up to the server, which stamps `t`,
forces `kind: "task"`, and null-fills missing top-level decision fields.

| Field | Meaning |
|---|---|
| `run`, `task`, `thread`, `group` | Labels: `run` (`NICELY_LABEL`, else git branch, else directory basename), `task` (`MOON_TARGET`, else `--key`, else command basename), `thread` (`T3CODE_THREAD_ID` if set; stays local), and `group` (`NICELY_GROUP`, else nearest `moon` ancestor PID, else wrapper PID). |
| `uid` | The kernel-verified uid (`SO_PEERCRED`) of the user who asked. Also on `run_start` and `run_finish`, where runs from `NICELY_GROUP` are scoped by it. Omitted by older servers. |
| `task_id` | Optional unique per-task identifier matching `NICELY_TASK_ID`, `--label=nicely.task=<id>`, and `nicely status --json` (`task_id`). Nested tasks carry their parent's `task_id`. Omitted when sent by an older wrapper. |
| `tags` | Optional object of the `NICELY_TAGS` pairs the wrapper ran with (see [reference](reference.md)), e.g. `{"job": "123", "pr": "45"}`. Nested tasks inherit their parent's. Omitted when unset or invalid. Nothing schedules, sizes or learns from it. |
| `repo` | Optional lowercase `owner/name` of the checkout the task ran in, read by the wrapper from `.git/config` (no git process): the `origin` remote, else the only remote. Taken from the URL's path after its host, so the URL, its credentials and its host are never recorded; omitted outside git, with no usable remote, for a remote that names no host (`file:` or a local path, which could name a user's home directory), or when that path isn't exactly two plain segments (`[a-z0-9._-]`). A submodule records its own remote (from `.git/modules/<sub>/config`), not its superproject's. Nothing schedules, sizes or learns from it. A shipper can use it to upload one repository's records and leave the rest on the machine. |
| `parent` | Nested tasks only: the task label of the wrapper whose grant it ran inside. Absent on top-level tasks. |
| `class` | `interactive`, `gate`, or `background`. |
| `cpus_min`, `cpus_max`, `mem_per_worker_mb`, `mem_fixed_mb`, `mem_cap_mb`, `container_mem_mb`, `container_mem_per_worker_mb`, `container_mem_host_mb`, `container_mem_vm_mb` | The request after task history was applied (`--cpus A..B`, `A..`, or `A..all`, with open-ended ceilings resolved to the machine's available CPUs, at least `A`, plus `--mem-per-worker` / `--mem` with measured history raising bookings above any declared floor and never lowering it, optional `mem_cap_mb`, the booking ceiling in MB sent via the additive `mem_cap_mb=` `WANT` key for undeclared ranged auto-fits when `p > 0` and `2·W < hi`—omitted when uncapped, never enabling a hard kill limit—declared `--container-mem` (`Cfix`) and `--container-mem-per-worker` (`Cpw`) in MB, `0` when omitted, `container_mem_host_mb`, how much container memory was booked on the host—`C(w_mem)` clamped to `mem_budget_mb` on Linux, `0` on macOS or when undeclared/unrun—and optional `container_mem_vm_mb`, how much container memory was booked against the macOS Docker VM budget, omitted when `0`). |
| `est_ms`, `est_mem_mb` | History estimates when requested: expected duration in ms (`0` = unknown) and memory estimate in MB (per worker when the sized request has a per-worker term (declared, or fitted for an undeclared ranged task), else whole task; `null` = no history). |
| `enforce` | `cgroup` (Linux systemd user scope) or `watchdog` (polling on macOS, Linux with `NICELY_CGROUP=0`, or nested tasks). `null` only if omitted by an older wrapper. |
| `unscoped` | Optional boolean (`true` only): a top-level Linux task ran without a systemd scope (no `systemd-run`, no user bus, or `NICELY_CGROUP=0`), so no cgroup held it to its grant. Omitted otherwise, and on macOS. |
| `ran` | `true` if granted and started; `false` if the wrapper exited or was killed while queued. |
| `width`, `mem_mb`, `mem_cap_bound` | Granted worker width (`{cpus}`) and booked client memory (`{mem}`, MB, reflecting `min(mem_fixed_mb + width * mem_per_worker_mb, mem_cap_mb)` when `mem_cap_mb` is set); `null` when `ran` is `false`. Optional `mem_cap_bound` is `true` only when `mem_cap_mb` strictly lowered `mem_mb` at the granted width (omitted otherwise), so reports and sizing tools can spot tasks waiting for a wider run. Natural load variation in `width` vs `duration_ms` lets you measure scaling knees. |
| `charge_mc`, `charge_rule` | Millicores charged against the CPU pool (`1000` = 1 core) and the rule used (`v0_whole` or `v1_peak`; CLI flags are `--charge-rule whole` or `peak`). Under `v1_peak` (default), tasks with learned `peak_mc` are charged `clamp(ceil_50(peak_mc), 50, width * 1000)` (otherwise `width * 1000`), ratcheted upward immediately if a live burst exceeds the charge, and for measured tasks decayed after a warm-up (see [how-it-works](how-it-works.md#fractional-peak-cpu-charging-v1_peak)). `null` for nested or unrun tasks. |
| `pool_at_grant`, `free_at_grant`, `behind`, `room_cpus`, `mem_room_mb`, `share`, `cap`, `cap_reason` | Core grant-time sizing context (`cap_reason` in `declared`, `history_peak`, `memory_funded`, `pool`, `none`). Populated for granted top-level tasks **and** nested tasks (nested tasks report their parent grant's capacity and emit `declared` or `none`, with `mem_room_mb` `null` when the parent was unmetered). `null` for unrun tasks. |
| `free_mc_at_grant`, `room_mc`, `mem_budget_mb`, `mem_floor_cpus`, `backfill_kind`, `head_reserved_ms`, `hist_peak_mc`, `pred_ms`, `pred_knee` | Additional server-level scheduling context at grant time (`backfill_kind` in `on_time`, `spare`, `unused`; `head_reserved_ms` is the wall-clock epoch ms of the head's reservation when backfilling). `null` for nested or unrun tasks. |
| `decision` | Exact `DecideInput` struct passed to `pool::decide_mc` so the granted width and memory can be reproduced from the record alone. `null` for nested or unrun tasks. |
| `model` | Per-run Amdahl duration triples `[[serial_ms, parallel_cpu_ms, spread_cores], ...]` (up to 10 finished runs) sent by the wrapper on `WANT`. `null` when absent or nested (may still be present on an unrun top-level task if sent on `WANT`). |
| `backfill` | `true` if started ahead of the queue head via EASY backfilling. |
| `arrival_ms`, `wait_ms`, `wait_by` | Arrival timestamp (epoch ms) and queued wait time (ms), total and split by blocking reason: `cpu`, `cpu_feedback` (waiting because CPU `--feedback` shrank the pool below nominal), `mem`, `container_mem` (waiting on the macOS container VM memory budget), `reservation` (fits in the current room, but held for the head's reservation or no-backfill rule), `backstop` (OS memory-pressure backstop), `priority` (fits in the current room, but held for a higher-class head), `unknown` (before the first scheduling pass), and `parent` (nested task waiting on its parent's grant). For a task with `reattached: true`, `arrival_ms` is its original arrival on the server that went away and `wait_ms` counts the whole wait from it, while `wait_by` splits only the part spent on the recording server. |
| `reattached` | Optional `true` when the task queued on a server that was replaced (a supervisor restart or upgrade) and re-asked the replacement with its original arrival, which the replacement honoured ([Server restarts](how-it-works.md#server-restarts)); omitted otherwise. |
| `start_ms`, `duration_ms` | Grant start timestamp (epoch ms) and wall duration holding the grant (ms). `null` when `ran` is `false`. |
| `peak_mb` | Measured peak memory in MB (`memory.peak` of a Linux task's slice or scope, or `max(own_slice_peak, max_sample(own_current + twin_current))` when `container_cgroup` is `"rootful-twin"` on `≥ 0.9.3`, else process-tree `phys_footprint`/RSS). Always an integer on top-level tasks (`0` if no peak was observed, including `--unmeasured` tasks when `CMD` itself reports no peak); `null` on a nested task if no positive whole-MB peak was reported. |
| `slice_nonreclaimable_peak_mb` | Optional (Linux cgroup slice/scope runs only): high-water mark (MB) of the server's 1-second `memory.stat` non-reclaimable memory readings (`anon + shmem + (kernel − slab_reclaimable) + sock`, where `kernel` already holds the zswap pool, falling back to `anon + shmem + slab_unreclaimable + kernel_stack + pagetables + sec_pagetables + percpu + sock + vmalloc` on kernels before 5.18; excluding reclaimable page cache `file` and `slab_reclaimable`) across the task's user slice and any rootful-twin container slice (not embedded BuildKit `docker build` steps, which run outside the slice; see [containers.md](containers.md#what-is-not-covered-and-known-gaps)). Also recorded per running task at 1 s in `inputs-*.jsonl` (`per_root[*].slice_nonreclaimable_kb`). Omitted on macOS, unsliced runs, when `memory.stat` is unavailable, or for short runs that finish before a 1 s sample. Telemetry-only (no scheduling or booking effect); stays local. |
| `container_peak_mb` | Optional (Linux task slices with declared container memory only): mirrors the approximate telemetry-only [`cmb=`](how-it-works.md#memory-learning) value (MB; user-slice `memory.peak` minus client scope peak, or combined own + root-level slice `memory.current` max minus client scope peak for rootful Docker). Omitted on macOS and unsliced Linux. Stays local. |
| `container_cgroup` | Optional string (`"rootful-twin"`): present when Linux containers were measured through rootful Docker's root-level slice (`/sys/fs/cgroup/nicely_<pid>.slice`); omitted otherwise. See [Governing Containers](containers.md#container-environment-variables-nicely_container_args-nicely_cgroup_parent). |
| `container_left_running` | Optional boolean (`true` only): present when a task's rootful Docker containers were still running in `/sys/fs/cgroup/nicely_<pid>.slice` after the wrapped command exited (the wrapper prints their container IDs to stderr without stopping the system slice; see [Governing Containers](containers.md#6-reap-containers-on-runner-crash-where-nicely-does-not-stop-them)). Omitted when false. |
| `daemon_peak_mb`, `daemon_anon_peak_mb`, `daemon_shared`, `daemon_base_mb`, `daemon_anon_base_mb` | Optional (Linux `--unmeasured` tasks when daemon cgroups are readable): `daemon_peak_mb` / `daemon_base_mb` record the maximum positive MB delta and baseline of `memory.current` (sampled only while an `--unmeasured` task runs; includes reclaimable page cache and is [not a sizing signal](containers.md#what-is-not-covered-and-known-gaps)). `daemon_anon_peak_mb` / `daemon_anon_base_mb` record the maximum positive MB delta and pre-task baseline of non-reclaimable `memory.stat` `anon` summed across `daemon_cgroups` (or default `docker.service`). `daemon_shared` is the maximum concurrent `--unmeasured` tasks (`1` = single-task attribution, `> 1` = upper bound). Mirrors [`dmb=`, `dsh=`, and `danon=`](how-it-works.md#memory-learning). Telemetry-only; omitted on macOS or when no daemon cgroup is readable. Stay local. |
| `cpu_ms`, `peak_mc` | Task tree user + system CPU time in ms (`cpu.stat` of a Linux task's slice or scope, summing both the user slice and root-level slice when `container_cgroup` is `"rootful-twin"` on `≥ 0.9.3`, else process tree including reaped children) and measured 1-second peak CPU in millicores (`peak_mc`). `cpu_ms / duration_ms` is average cores used. `null` when not measured. |
| `throttled_usec` | Optional (Linux cgroup slice/scope runs only): cumulative `throttled_usec` from `cpu.stat`. Absent on macOS and non-cgroup runs. |
| `exit` | Command exit code (`128 + signal` if killed by a signal); `null` if the wrapper vanished without reporting. |
| `oom` | `true` if killed for exceeding its memory cap. |
| `clean`, `reclaimed` | `clean` is `true` if the wrapper sent `DONE`; `reclaimed` is `true` if the wrapper disconnected after a grant without `DONE` so the server reclaimed the grant and signalled the process group. |
| `stopped_sig` | Optional string (`"SIGTTIN"`, `"SIGTTOU"`, `"SIGSTOP"`, or `"SIGTSTP"`): present when the wrapper terminated a stopped child to avoid holding a grant indefinitely (`clean: true`, `reclaimed: false`, `exit: 128 + stop_sig`); omitted on normal runs. Mirrored on `grant_end` and shown in `nicely top`'s Events pane. |

### `run_start` and `run_finish`

A run corresponds to a scheduling group (one `moon run` or one `NICELY_GROUP`):

- **`run_start`:** `t`, `kind`, `group`, `uid`, `run`, `class`, `thread`.
- **`run_finish`:** adds `tasks` (how many ran), `start_ms`, `finish_ms` (its last task's end), and
  `duration_ms`. Emitted when nothing in the run is queued or running and either its `moon` PID has
  exited or the run has been idle for 10 minutes.

### `sample`: machine telemetry every 10 seconds

| Field group | Fields |
|---|---|
| Pool & controller | `cpus_nominal`, `cpus_pool`, `cpus_granted` (rounded committed millicore charge across tasks and top-level leases), `pool_target`, `pool_reason` (`nominal`, `competing_share`, `floor`, `band_hold`), `pool_dwell` |
| CPU load | `cores_busy` (machine-wide), `cores_ours` (governed trees), `cores_outside`, `cores_yielding` (macOS background/maintenance QoS outside governed trees, not held against the pool), `cores_competing_ema` (smoothed competing load fed to the pool controller, gated by host saturation or CPU PSI; the same value `/v1/status` reports as `cpus_competing`; see [how-it-works](how-it-works.md#4-machine-backstops)), `unmeasured_credit` (cores the running `--unmeasured` bookings offered against outside load on the last sample, before clamping: booked cores minus the wrapper's own measured CPU, `0` with none running; the amount actually removed is `min(unmeasured_credit, max(cores_outside - cores_yielding, 0))`; telemetry only, absent from older servers' logs) |
| Memory & pressure | `mem_budget_mb`, `mem_reserved_mb`, `mem_avail_mb`, `mem_ours_nonreclaimable_mb` (optional, Linux with the memory controller delegated to the user's systemd manager: sum of running tasks' non-reclaimable slice memory in MB, `0` when idle, omitted while any running task has no slice reading such as a `NICELY_CGROUP=0` run; telemetry-only, stays local), optional local replay helpers `mem_budget_base_mb`, `mem_budget_explicit`, `mem_phys_mb` (written when relevant so replaying a log that starts with a `sample` record rather than `server_start` reconstructs the exact base budget), `container_budget_mb`, `container_reserved_mb`, `container_vm_mem_mb` (macOS once a `--container-mem` task activates the probe and a Docker VM is reachable, omitted before then and when off), `daemon_anon_mb` (optional, Linux when configured `daemon_cgroups` or default `docker.service` is readable: non-reclaimable `memory.stat` `anon` in MB, sampled continuously and staying local), `swap_used_bytes`, `swap_in_bytes_per_sec`, `swap_out_bytes_per_sec` (optional host swap telemetry on Linux and macOS; see below), `load1`, `psi_cpu_pct` (Linux PSI `cpu some avg10`, else `null`), `pressure` (`normal`/`warn`/`critical`/`unknown` on macOS, `psi N%` on Linux), `mem_backstop` |
| Queue counts | `running`, `queued` |
| Retire | `retire_requested_ms`: when `nicely retire --when-idle` asked the server to leave at its first idle moment (Unix ms). Present only while that is pending; absent from older servers. |
| Leases | `leases` holds one object per top-level `nicely run` lease holding tokens, oldest first. Each object has `id`, `uid`, `task`, `class`, `tokens`, `want`, `mem_mb`, `mem_per_worker_mb`, `elapsed_s` and `pid`. `task` is `MOON_TARGET`, or else the command's name. `tokens` counts the jobserver tokens the lease holds, including the implicit slot. The implicit slot is the one job a jobserver client may run without holding a token. `want` is `-n`. `mem_mb` is the memory booked at `tokens`. That memory is `--mem` + `--mem-per-worker` × `tokens`. `elapsed_s` is the seconds since the lease asked. A lease's `tokens` over successive samples show how the lease grew and shrank. `leases` is omitted when no lease holds tokens. Older servers' logs lack `leases`. |

**Swap telemetry semantics and compatibility:** `swap_used_bytes` (integer bytes),
`swap_in_bytes_per_sec` (bytes/s), and `swap_out_bytes_per_sec` (bytes/s) are optional aggregate
host metrics also mirrored on `nicely status --json`, `GET /v1/status`, and `inputs-*.jsonl`
`sampled` packets, read directly from native kernel counters with no subprocesses:

- **Linux:** `swap_used_bytes` is `(SwapTotal - SwapFree) × 1024` from `/proc/meminfo` (includes
  `SwapCached`, since those pages occupy swap space). `swap_in_bytes_per_sec` and
  `swap_out_bytes_per_sec` differentiate cumulative `pswpin` and `pswpout` page counts from
  `/proc/vmstat` scaled by runtime `sysconf(_SC_PAGESIZE)` over monotonic elapsed time between
  consecutive ~1 s sampler ticks.
- **macOS:** `swap_used_bytes` is `xsw_usage.xsu_used` (bytes) from `sysctlbyname("vm.swapusage")`.
  `swap_in_bytes_per_sec` and `swap_out_bytes_per_sec` differentiate cumulative
  `vm_statistics64.swapins` and `vm_statistics64.swapouts` page counts from
  `host_statistics64(HOST_VM_INFO64)` scaled by runtime `sysconf(_SC_PAGESIZE)` (16 KiB on Apple
  Silicon, 4 KiB on Intel) over monotonic elapsed time.
- **Omission vs. real zero:** rates are omitted (never `null` or fake `0.0`) on startup before a
  prior baseline exists, on counter reset/decrease, on non-positive monotonic elapsed time, when
  counters or page size are unavailable, or on non-finite values; `swap_used_bytes` is omitted when
  unreadable or inconsistent (`SwapFree > SwapTotal`). A real measured zero is emitted as `0` /
  `0.0` (for example `SwapTotal == SwapFree` or zero counter delta over a positive interval).
- **Telemetry-only and backwards compatible:** swap fields do not affect `mem_backstop`, `pressure`,
  pool sizing, or scheduling. They are purely additive optional fields (no schema or wire-protocol
  bump); legacy `events-*.jsonl`, `inputs-*.jsonl`, checkpoints, `nicely replay`, `nicely report`,
  and older status consumers ignore or omit them cleanly.

Optional local-only measured memory fields `mem_ours_mb` and `daemon_mem_mb` are also recognised by
`nicely report` when present on `sample` records (`nicely report` prefers
`mem_ours_nonreclaimable_mb` and `daemon_anon_mb` when present and falls back to `mem_ours_mb` and
`daemon_mem_mb`); `nicely serve` does not emit `mem_ours_mb` or
`daemon_mem_mb` yet.

### `server_start`: once when the server starts

Records the server's frozen configuration: `version`, `protocol`, `pid`, `sched` (`fifo`, `easy`,
`group`), `charge_rule` (`v0_whole` or `v1_peak`), `feedback`, `reserve`, `baseline`,
`mem_budget_mb`, `cpus_nominal`, `cpus_pool`, `pool_reason`, `governed_share_floor`,
`idle_exit_s`, `shrink_dwell`, `grow_dwell`, `band`, and `ema_alpha`. The optional boolean
`queue_aware_growth` appears when the daemon opts into the trial rule, `supervised` when it runs
as `nicely serve --supervised` (it then never idle-exits, whatever `idle_exit_s` says), `status_http_error` when an unsupervised server asked for `--status-http`
and binding failed so it keeps governing without HTTP status (omitted otherwise), `args_source` (`config`, `env_fallback`, `built_in`, or `explicit_argv`) records where the server got its arguments, and on Linux `mem_ceiling_cgroup`
and `mem_ceiling_mb` when an ancestor cgroup v2 sets `memory.max`.
Container VM fields
(`container_budget_mb`, `container_reserved_mb`, `container_vm_mem_mb`) are omitted at server start
because `docker info` is probed lazily on the first `--container-mem` task.

## Offline replay

`nicely replay` steps recorded traffic back through the pure engine (`src/engine/`) offline and
prints a JSON `ReplayReport` summarizing packet/batch/effect counts, determinism, and world
invariants.

### Native replay (`inputs-*.jsonl`)

The server writes input segments with `0600` permissions:

```text
$XDG_STATE_HOME/nicely/inputs-YYYY-MM-DD-<instance>-<seq>.jsonl
```

Each segment opens with a JSON `checkpoint` holding the engine state before its first batch.
The server rotates between batches after one hour or 64 MiB of packet data. Every subsequent
line is a `WirePacket` stamped with `seq`, `batch_id`, `mono_ms`, and `wall_ms`. Packets larger
than 64 KiB get an explicit `{"input_log_gap": "oversized_packet", ...}` marker. The server prunes
input files older than 14 days at startup and hourly while running, preserving its active segment.
In the same pass, at startup and then hourly, it gzips (`inputs-*.jsonl.gz`)
plain segments unmodified for over an hour that are its own or belong to a server whose process
has exited, with the system `gzip` under `nice`; if `gzip` is missing or fails, the segment stays
plain. A live server's segments are left plain, since it may still be writing one. `nicely replay`
reads a `.gz` segment directly.

Replay a native trace:

```sh
nicely replay ~/.local/state/nicely/inputs-2026-12-04-12345-1796340000000-1.jsonl
```

What native replay checks:

- Loads the segment checkpoint (or a legacy `ServerStartHeader`) and steps packets grouped by
  `batch_id`. Keep the producing binary for replay if a newer build rejects the checkpoint schema.
- Runs the trace twice and verifies that serialized `Vec<Effect>` outputs match byte-for-byte
  (`"deterministic": true`).
- Checks `WorldState` conservation invariants after every batch (`"invariant_violations": []`).
- Counts `input_log_gaps`, `malformed_lines`, and `seq_gaps`; if any are nonzero, sets
  `"approximate": true` and exits `1`.
- Exits `0` only when `deterministic == true`, `invariant_violations` is empty, and
  `approximate == false`. (Note: `--charge-rule` applies only with `--events`; native replay always
  uses the recorded charge rule.)

### Historical replay (`events-*.jsonl --events`)

To inspect historical monthly event logs (including logs from v0.4.x / v0.5.0) or compare how
`whole` vs `peak` charging would size tasks on past traffic:

```sh
nicely replay ~/.local/state/nicely/events-2026-12.jsonl --events
nicely replay ~/.local/state/nicely/events-2026-12.jsonl --events --charge-rule whole
```

How `--events` differs from native replay:

- Always sets `"approximate": true` (and does **not** fail exit status solely for being
  approximate—only for non-determinism or invariant violations).
- Skips nested task records (`parent != null`), reconstructs task arrivals from `start_ms - wait_ms`
  (or `t - duration_ms - wait_ms`), uses 10-second `sample` records, and defaults missing server
  settings to 8 CPUs, 16,000 MB memory budget, and `group` scheduling.
- Keeps original finish timestamps (`t`) fixed, so it reports `width_matches` / `width_total`
  against recorded grants and checks invariants, but **cannot** compare end-to-end wait times across
  policies (for closed-loop policy comparisons, run the simulator in `src/sim.rs`:
  `cargo test sim_ -- --nocapture`).

## Queries (DuckDB)

Start `duckdb` and define one view over every month:

```sql
CREATE VIEW ev AS
SELECT * FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true,
                            sample_size = -1)
UNION ALL BY NAME
SELECT NULL::DOUBLE AS cores_yielding,
       NULL::BIGINT AS container_mem_host_mb,
       NULL::BOOLEAN AS mem_cap_bound,
       NULL::VARCHAR AS container_cgroup
WHERE false;
```

A column that is `null` on every line so far is typed `JSON`; the casts below (`::INT`, `::DOUBLE`)
keep the queries working from day one. `sample_size = -1` scans every line so fields introduced
mid-month after an upgrade are still discovered, and the `UNION ALL BY NAME` declares optional
newer fields (`cores_yielding`, `container_mem_host_mb`, `mem_cap_bound`, `container_cgroup`) so
older logs read them as `NULL`.

### 1. The knee per task: width against duration

The knee is the narrowest width within 10% of the task's best median time—wider buys little.
Natural variation means you need several runs per width; filter to quiet periods (or join to
`sample`) to compare like with like.

```sql
WITH runs AS (
  SELECT task, width, duration_ms / 1000 AS secs
  FROM ev WHERE kind = 'task' AND ran AND exit::INT = 0 AND NOT oom
),
by_width AS (
  SELECT task, width, count(*) AS n, median(secs) AS secs FROM runs GROUP BY ALL
),
best AS (SELECT task, min(secs) AS best FROM by_width GROUP BY task)
SELECT task, width, n, round(secs, 2) AS median_s,
       round(first(secs) OVER (PARTITION BY task ORDER BY width) / secs, 2) AS speedup,
       secs <= best * 1.1
         AND width = min(width) FILTER (secs <= best * 1.1) OVER (PARTITION BY task) AS knee
FROM by_width JOIN best USING (task)
ORDER BY task, width;
```

Use the resulting knee as the ceiling of `--cpus A..KNEE`.

### 2. Memory: estimate and grant against what was used

```sql
WITH booked AS (
  SELECT task,
         peak_mb,
         mem_mb + coalesce(container_mem_host_mb, 0) AS host_booked_mb,
         coalesce(mem_cap_bound, false) AS mem_cap_bound,
         container_cgroup,
         oom
  FROM ev
  WHERE kind = 'task' AND ran
    AND (mem_mb + coalesce(container_mem_host_mb, 0)) > 0
)
SELECT task, count(*) AS runs,
       round(median(peak_mb)) AS peak_mb,
       round(median(host_booked_mb)) AS booked_mb,
       round(median(peak_mb::DOUBLE / host_booked_mb), 2) AS used_of_grant,
       round(max(peak_mb::DOUBLE / host_booked_mb), 2) AS worst,
       count(*) FILTER (WHERE mem_cap_bound) AS cap_bound,
       string_agg(DISTINCT container_cgroup, ',') AS container_cgroup,
       count(*) FILTER (WHERE oom) AS oom_kills
FROM booked
GROUP BY task
ORDER BY used_of_grant;
```

Comparing `peak_mb` against total host booking `mem_mb + coalesce(container_mem_host_mb, 0)` keeps
sliced-Linux container tasks accurate (their `peak_mb` is whole-group while `mem_mb` is
client-only). A low `used_of_grant` means reserved memory sits unused, reducing concurrency. Any
`oom_kills`, or a `worst` approaching the cap (`max(⌊1.5·grant⌋, grant + 256)` MB), means the
25% history margin is thin for that task. Nonzero `cap_bound` flags undeclared ranged auto-fits that
ran wider than `2·W` at `mem_cap_mb`, and `container_cgroup = 'rootful-twin'` confirms rootful
Docker container measurement.

### 3. CPU: cores used against cores granted

```sql
SELECT task, count(*) AS runs,
       round(median(width), 1) AS granted,
       round(median(cpu_ms::DOUBLE / duration_ms), 2) AS used,
       round(median(cpu_ms::DOUBLE / duration_ms / width), 2) AS used_of_grant
FROM ev
WHERE kind = 'task' AND ran AND cpu_ms IS NOT NULL AND duration_ms > 0
GROUP BY task
ORDER BY used_of_grant;
```

A low `used_of_grant` means CPUs sit granted and idle (serial phases or fewer workers than `{cpus}`).

### 4. Where the waiting went

```sql
WITH w AS (
  SELECT task, to_json(wait_by) AS j, unnest(json_keys(to_json(wait_by))) AS reason
  FROM ev WHERE kind = 'task'
)
SELECT task, reason, count(*) AS tasks,
       round(sum(CAST(json_extract_string(j, '$.' || reason) AS BIGINT)) / 1000, 1) AS waited_s
FROM w
WHERE json_extract_string(j, '$.' || reason) IS NOT NULL
GROUP BY ALL
ORDER BY waited_s DESC;
```

How to read it:

- Mostly `cpu` or `reservation`: the CPU pool is the bottleneck (`reservation` is specifically wait time where the task fit the current room but was held for the queue head).
- `cpu_feedback`: competing outside CPU load shrank the governed pool (`--feedback`), and the task would have fit at nominal. When the pool shrink and the memory backstop apply at once, the wait is charged to `cpu_feedback` (CPU is checked first).
- `mem`: the memory budget or overestimated memory grants (check Query 2).
- `container_mem`: the macOS Docker VM memory budget (75% of the VM's `MemTotal`).
- `backstop`: OS memory pressure paused new memory grants (`mem_backstop`).
- `priority`: higher classes held the head while a lower-class task fit the current room.

### 5. The machine by hour: our cores against everyone else's

```sql
SELECT date_trunc('hour', make_timestamp(t * 1000)) AS hour,
       round(avg(cores_ours), 1) AS ours,
       round(avg(cores_outside), 1) AS outside,
       round(avg(cores_yielding), 1) AS yielding,
       -- Per sample: an hour can mix samples from before cores_yielding with samples after.
       round(avg(cores_outside - least(coalesce(cores_yielding, 0), cores_outside)), 1) AS competing,
       round(max(load1), 1) AS peak_load,
       round(avg(mem_reserved_mb) / 1024, 1) AS reserved_gb,
       round(min(mem_avail_mb) / 1024, 1) AS min_avail_gb,
       count(*) FILTER (WHERE pressure <> 'normal' OR mem_backstop) AS pressured_samples,
       round(avg(queued), 1) AS avg_queued
FROM ev WHERE kind = 'sample'
GROUP BY hour ORDER BY hour;
```

When both `competing` and `avg_queued` are high, outside work is crowding out governed tasks—the
exact case `--feedback` is built for.
