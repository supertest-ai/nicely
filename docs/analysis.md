# Analysing the event record

The server appends what happened to JSON lines, one file per month (UTC):

```
$XDG_STATE_HOME/nicely/events-YYYY-MM.jsonl     (default ~/.local/state/nicely/)
```

The files are append-only, and only the server writes them. There's no database and no rotation
beyond the monthly file: delete old months when you no longer want them. Every line is an object
with `t` (epoch ms) and `kind`.

## Record kinds

The OpenTelemetry recipe sends only the fields listed here ([below](#shipping-with-opentelemetry)):
a new field or kind needs adding to its allowlist in `docs/otel/collector.yaml` and
`tests/otel/check.py`.

### `task`: one per task, when it ends

Nested tasks (a `nicely` inside a governed task, such as a gate run's `moon run`) are recorded too.
They're scheduled by the wrapper they run under, which sends their record up to the server.

| Field | Meaning |
|---|---|
| `run`, `task`, `thread`, `group` | Labels: the run (`NICELY_LABEL`, else the git branch, else the directory), the task (`MOON_TARGET`, else `--key`, else the command's name), the T3 Code thread id if set, and the group the scheduler ordered it by (`NICELY_GROUP`, else the nearest `moon` ancestor's pid, else the wrapper's pid). |
| `parent` | A nested task's parent: the task label of the wrapper whose grant it ran in. Absent for a top-level task. |
| `class` | `interactive`, `gate` or `background`. |
| `cpus_min`, `cpus_max`, `mem_per_worker_mb`, `mem_fixed_mb` | The request after history was applied: `--cpus A..B`, plus `--mem-per-worker` or `--mem`, replaced by the measured history when there is one. A nested task's as its wrapper took it: CPUs cut to its parent's grant, and no memory (0) if its parent's couldn't fund its minimum. |
| `est_ms`, `est_mem_mb` | The history's estimates when it asked: expected duration (0 = unknown), and memory (per worker if it asked per worker, else for the whole task; null = no history). |
| `ran` | It was granted and started. False: it gave up (or was killed) while queued. |
| `width`, `mem_mb` | **The width it actually ran at** (the `{cpus}` it got) and the memory granted. Width varies naturally with the load, so `width` against `duration_ms` is how speedup curves can be learned. |
| `enforce` | `cgroup` (Linux systemd scope) or `watchdog` (polling; macOS, or nested tasks). |
| `backfill` | It started ahead of the queue's head (EASY backfill). |
| `wait_ms`, `wait_by` | Time queued, total and split by what held it: `cpu`, `mem`, `reservation` (waiting for the head), `backstop` (CPU feedback shrank the pool, or memory pressure), `priority` (a higher class held the head), `unknown` (before the first scheduling pass, a few ms), `parent` (a nested task, waiting for room in its parent's grant). |
| `start_ms`, `duration_ms` | When it was granted (epoch ms) and how long it held the grant. |
| `peak_mb` | Measured peak memory: the scope's `memory.peak` on Linux, else the process tree's footprint. A nested task without a reported positive whole-MB peak records `null`. |
| `cpu_ms` | The task tree's user + system CPU time: the scope's `cpu.stat` on Linux, else the process tree (own time plus reaped children's), never less than the kernel's count for the reaped command and the descendants it waited for. `cpu_ms / duration_ms` is the cores it used on average. Null in records written before it was measured, or for a nested task whose wrapper didn't report it. |
| `exit` | The command's exit code (128 + signal if a signal killed it); null if the wrapper died without saying. |
| `oom` | Killed for exceeding its memory cap. |
| `clean`, `reclaimed` | The wrapper said DONE; or it vanished, and the server took the grant back and stopped the task's process group. |
| `arrival_ms` | When it asked (epoch ms), on the same clock as `start_ms`. |
| `peak_mc` | The most milli-cores its tree kept busy at once (over a short window), as the wrapper measured it and its history keeps it. Null if the wrapper didn't report it (an older wrapper, or one that died). |
| `model`, `hist_cap` | The history the scheduler predicted from: per recent run `[serial_ms, work_cpu_ms, spread]` (the time no parallelism shortens, the CPU time that spreads over workers, and the cores it spread over), and the most cores the task may use at once (its peak plus a quarter). Null without them. |

#### The decision

Every task record has these fields, so a record alone says how its width was chosen, and a
simulator can replay it. They are null for a task that never ran, and where the scheduler doesn't
know them (noted below for nested tasks). The width is a pure function of `cpus_min`, `cap`,
`room_cpus`, `room_mem_mb`, `mem_fixed_mb`, `mem_per_worker_mb`, `mem_budget_mb` and
`mem_floor_cpus` (`pool::decide` in the source): the widest from `min(cpus_min, cap)` up to `min(cap, room_cpus)`
whose memory fits `room_mem_mb`. A width's memory is that many workers' (never fewer than
`cpus_min`, up to `mem_floor_cpus`) plus the fixed part, clamped to the budget; only the narrowest
width may be clamped.

| Field | Meaning |
|---|---|
| `free_at_grant`, `pool_at_grant` | The pool's free CPUs (negative: owed after the pool shrank) and its size (after the CPU backstop) when it was granted. A nested task: its parent's free CPUs and grant. |
| `share` | FIFO's even share of the free CPUs: free over the tasks still waiting, this one included. Also a nested task's (its wrapper shares the same way). Null under `easy` and `group`, which compute no share, and for a minimum FIFO clamped (to the pool, or to the memory budget), which gets its clamp rather than a share. |
| `cap`, `cap_reason` | The widest it could run at (never wider than the pool, with the reserve for an interactive task), and why that's the limit on its width: `history_peak` (its history's limit, `hist_cap` rounded up, below its declared maximum; `easy` and `group` only, as FIFO takes no history), `declared` (its declared maximum, below the machine), `pool` (the pool, shrunk by the CPU backstop below the machine; or, under FIFO, a minimum wider than the pool clamped to it), `memory_funded` (the room's memory funded fewer workers than its CPUs and the cap allowed; or, under FIFO, a minimum whose memory the budget can't fund, held to that minimum with the budget's memory), `none` (only the machine, or a nested task's parent grant). |
| `room_cpus`, `room_mem_mb` | The bounds its grant was chosen within, not what anything leaves later: the CPUs and MB free when it was granted (with the reserve for an interactive task); for a backfill whose widest would have delayed the head, those narrowed to the most it could take without delaying any placement of the head it runs past; under FIFO, the share of the free CPUs (at least the minimum) and the free MB, or what was free for a minimum it clamped. `room_mem_mb` is null where memory isn't metered (a nested task under a parent that declared none). |
| `mem_budget_mb`, `cpus_nominal` | The server's memory budget and machine size. Null for a nested task. |
| `mem_floor_cpus` | The most workers whose memory a width below `cpus_min` keeps: `cpus_nominal`, plus the reserve for an interactive task whose minimum FIFO clamped (a command that ignores its width still starts its minimum's workers). Null for a nested task. |
| `pred_ms_at_width`, `pred_ms_at_min` | How long the scheduler expected it to take at the width it got and at its effective minimum, `min(cpus_min, cap)`: a clamped minimum is the clamp (from `model`, else from `est_ms` whatever the width). Null without history, and for a nested task. |
| `knee` | A prediction: the narrowest width the `model` predicted, when it was granted, to take within 10% of its best predicted time on this machine. Null without a `model`. Query 1's knee is a different measurement, the same rule over the median durations that runs at each width actually took, so the two can disagree (a model from few runs, or runs on a loaded machine). |
| `head_reserved_ms`, `backfill_kind` | For a backfill, when the queue's head was reserved to start (epoch ms), as the placement that decided `backfill_kind` has it: the soonest it ends before, or the soonest it runs past (null: it runs past only a moment nobody knows; the scheduler weighs two placements, one honouring earlier backfills that run past the head and one not), and how it fitted: `ends_before_head` (expected to end by then), `in_head_minimum_spare` (runs on past it, in what the head's minimum leaves: a task of the head's run or an older one), `unusable_by_head` (runs on past it, in what the head can't use even at its widest: a younger run's or a lower class's). `none` for a task that wasn't a backfill. |

### `run_start`, `run_finish`

A run is a group: everything one `moon run` (or one `NICELY_GROUP`) asked for. `run_start` has
`group`, `run`, `class` and `thread`. `run_finish` adds `tasks` (how many ran), `start_ms`,
`finish_ms` (its last task's end) and `duration_ms`. A run finishes when nothing of it is queued or
running and either its `moon` has exited or it has been idle for 10 minutes.

### `sample`: the machine, every 10 seconds

`cpus_nominal`, `cpus_pool` (after the CPU-feedback backstop), `cpus_granted`; `cores_busy`
(machine-wide), `cores_ours` (our tasks' trees) and `cores_outside`; `cores_yielding` (the
part of the outside that ran at background or maintenance QoS, macOS only, not counted against the
pool); `mem_budget_mb`,
`mem_reserved_mb`, `mem_avail_mb`; `load1`; `psi_cpu_pct` (Linux PSI cpu some avg10, else null);
`pressure` (the OS memory pressure level); `mem_backstop` (new memory grants are paused);
`running` and `queued`.

The pool controller's decision (computed with or without `--feedback`; only with it does the pool
follow):
- `pool_target`: the size it wants the pool to be. It moves the pool there once the target has
  stayed beyond the band long enough.
- `pool_reason`: why. `band_hold`: the target is within the band of the pool (2 to shrink, more
  than 2 to grow, unless it is the floor or the whole machine), so the pool stays where it is.
  Otherwise what set the target: `floor` (the outside would leave less than the governed share's
  floor, half the machine; on one CPU the floor is the whole machine), `nominal` (the rounded
  target is the whole machine: no competing load, or under half a core of it), or
  `competing_share` (nominal minus the competing load).
- `cores_competing_ema`: the competing outside load (busy, neither ours nor yielding, less
  `--baseline`), smoothed. The target is `cpus_nominal` minus it, rounded, never under the floor.
- `pool_dwell`: how many one-second steps the target has stayed beyond the band in one direction
  (it moves the pool at 5 to shrink, 15 to grow).

### `server_start`: once per start

`version`, `protocol`, `pid`; the settings it serves with: `sched` (`fifo`, `easy` or `group`),
`feedback`, `reserve`, `baseline`, `mem_budget_mb`, `cpus_nominal`, `governed_share_floor`,
`idle_exit_s` (null: never); and the controller's constants: `shrink_dwell_s`, `grow_dwell_s`,
`band`, `ema_alpha`; and the pool it starts with, `cpus_pool`, with its `pool_reason` (as in a sample).

## Queries (DuckDB)

Start `duckdb` and define one view over every month:

```sql
CREATE VIEW ev AS
SELECT * FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true,
                            sample_size = -1)
UNION ALL BY NAME
SELECT
  -- Added after 0.4.1: null over logs that predate them.
  NULL::DOUBLE AS cores_yielding, NULL::BIGINT AS pool_target, NULL::VARCHAR AS pool_reason,
  NULL::DOUBLE AS cores_competing_ema,
  NULL::BIGINT AS arrival_ms, NULL::BIGINT AS pred_ms_at_width, NULL::BIGINT AS knee,
  NULL::VARCHAR AS cap_reason, NULL::VARCHAR AS backfill_kind,
  -- What the queries read of a task, for a log with samples and no tasks yet (a fresh install's).
  NULL::VARCHAR AS task, NULL::BOOLEAN AS ran, NULL::BIGINT AS width, NULL::BIGINT AS duration_ms,
  NULL::BIGINT AS exit, NULL::BOOLEAN AS oom, NULL::BIGINT AS peak_mb, NULL::BIGINT AS mem_mb,
  NULL::BIGINT AS mem_per_worker_mb, NULL::BIGINT AS est_mem_mb, NULL::BIGINT AS cpu_ms,
  NULL::BIGINT AS wait_ms, NULL::BIGINT AS start_ms, NULL::JSON AS wait_by,
  -- And of a sample, for a log with tasks and no samples.
  NULL::BIGINT AS cpus_nominal, NULL::BIGINT AS cpus_pool, NULL::DOUBLE AS cores_ours,
  NULL::DOUBLE AS cores_outside, NULL::DOUBLE AS load1, NULL::BIGINT AS mem_reserved_mb,
  NULL::BIGINT AS mem_avail_mb, NULL::VARCHAR AS pressure, NULL::BOOLEAN AS mem_backstop,
  NULL::BIGINT AS queued
WHERE false;
```

A column that is null on every line so far is typed `JSON`; the casts below (`::INT`, `::DOUBLE`)
keep the queries working from the first day. `sample_size = -1` reads every line to find the
columns, not just the first ones, so a field that first appears deep in a month file (after an
upgrade) is still found. A field added since the oldest logs would be missing altogether over logs
that predate it; the `UNION ALL BY NAME` declares the ones the queries use (`cores_yielding`, and
the pool controller's and decision fields, all added after 0.4.1), so they read as null there. It
also declares every field the queries read of each kind, so they all run over a log with only one
kind: a fresh install's first log has samples and no tasks yet.

### 1. The knee per task: width against duration

The knee is the narrowest width within 10% of the task's best median time. Wider than that buys
little. This is the observed knee, from durations; a task record's `knee` is the one its model
predicted when it was granted, and the two can disagree. Natural variation means you need several runs per width, and runs on a loaded machine are
slower at every width, so compare like with like (filter on a quiet period, or join to `sample`).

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

The knee is the width to declare as the task's ceiling (`--cpus A..KNEE`).

### 2. Memory: estimate and grant against what was used

```sql
SELECT task, count(*) AS runs,
       round(median(peak_mb)) AS peak_mb,
       round(median(mem_mb)) AS granted_mb,
       round(median(peak_mb / mem_mb), 2) AS used_of_grant,
       round(max(peak_mb / mem_mb), 2) AS worst,
       round(median(peak_mb / CASE WHEN mem_per_worker_mb > 0
                                   THEN est_mem_mb::DOUBLE * width
                                   ELSE est_mem_mb::DOUBLE END), 2) AS actual_over_estimate,
       count(*) FILTER (WHERE oom) AS oom_kills
FROM ev
WHERE kind = 'task' AND ran AND mem_mb > 0
GROUP BY task
ORDER BY used_of_grant;
```

A low `used_of_grant` means memory sits reserved and unused, so fewer tasks are admitted. Any
`oom_kills`, or a `worst` near the cap (1.5× the grant, at least 256 MB over it), means the
history's 25% margin is too thin for that task.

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

A low `used_of_grant` means CPUs sit granted and idle: the task's real parallelism is below its
declared width, through serial phases or fewer workers than `{cpus}`.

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
- Mostly `cpu` or `reservation`: the pool is the limit.
- `mem`: the memory budget, or memory estimates that are too high (query 2).
- `backstop`: competing outside load or memory pressure.
- `priority`: higher classes kept lower ones waiting.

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

When `competing` is high and `avg_queued` is high, other work is crowding out
governed tasks. That's the case the CPU-feedback backstop is for: it shrinks the pool to no less
than half the machine.

### 6. The pool controller's state while tasks waited, against backstop waiting

Each sample taken while a task waited, by what the pool controller wanted then and whether the
memory backstop was on, with the pool's actual size, against how much of those tasks' waiting was
the backstop's:

```sql
WITH s AS (
  SELECT t, pool_reason, mem_backstop, cpus_pool::DOUBLE AS pool,
         pool_target::DOUBLE AS target, cpus_nominal - cpus_pool AS shrunk_by,
         CASE WHEN pool_target > cpus_pool THEN 'above' WHEN pool_target < cpus_pool THEN 'below'
              ELSE 'at' END AS target_vs_pool,
         cores_competing_ema::DOUBLE AS competing, cores_yielding::DOUBLE AS yielding
  FROM ev WHERE kind = 'sample' AND pool_reason IS NOT NULL
),
w AS (
  SELECT arrival_ms::BIGINT AS arrived, start_ms::BIGINT AS started, wait_ms,
         coalesce(json_extract_string(to_json(wait_by), '$.backstop')::BIGINT, 0) AS backstop_ms
  FROM ev WHERE kind = 'task' AND ran AND wait_ms > 0 AND arrival_ms IS NOT NULL
)
SELECT pool_reason, target_vs_pool, mem_backstop,
       count(DISTINCT s.t) AS samples, count(*) AS task_samples,
       round(avg(pool), 1) AS pool, round(avg(target), 1) AS pool_target,
       round(avg(shrunk_by), 1) AS pool_shrunk_by,
       round(avg(competing), 1) AS competing_cores,
       round(avg(yielding), 1) AS yielding_cores,
       round(avg(backstop_ms::DOUBLE / wait_ms), 2) AS backstop_share_of_wait
FROM s JOIN w ON s.t BETWEEN w.arrived AND w.started
GROUP BY pool_reason, target_vs_pool, mem_backstop
ORDER BY task_samples DESC;
```

This is an association, not a cause. `task_samples` counts a sample once per task waiting through
it, and the averages weigh it that way. `backstop_share_of_wait` is each such task's share of its
whole wait that the backstop held it, given to every sample its wait spans. So it doesn't say that
the backstop held anything during the samples in a row, or whether it held for CPU or for memory: a
task held by the CPU backstop early in its wait, then waiting in a whole pool, gives the same share
to the samples of both. Compare rows for where backstop waiting goes with which controller state,
and read each row with its other columns:
- `mem_backstop`: whether memory pressure was on at those samples.
- `target_vs_pool`: whether the target was `above`, `below` or `at` the pool, so samples on either
  side of it don't average out into one row.
- `pool`, `pool_target` and `pool_shrunk_by`: the pool's actual size then, the size the controller
  wanted, and how far below the machine the pool was. With
  feedback off (`server_start`'s `feedback`) the pool never moves, and `pool_reason` says only what
  the controller would want.
- `band_hold`: the target sat within the band of the pool, so the pool didn't move;
  `target_vs_pool` says which way it would have.
- `nominal` with `pool_shrunk_by` above 0: the pool was still growing back (growth waits its
  dwell).

The record keeps only each task's totals, not when in its wait each reason held it.

To judge a decision rather than its luck, compare `pred_ms_at_width` with `duration_ms`, and
`width` with `knee`, per `cap_reason` and `backfill_kind`.

## Shipping with OpenTelemetry

[`docs/otel/collector.yaml`](otel/collector.yaml) is an OpenTelemetry Collector config
(tested with otelcol-contrib 0.166.0) that tails the event files and sends every line as an OTLP log
record, with no change to nicely. CI runs it against a pinned otelcol-contrib
(`tests/otel/check.py`). Refusing to start without a salt relies on how 0.166.0 treats an empty
value, so pin that version and run the check against any other version before upgrading. It reads `$XDG_STATE_HOME/nicely` (default `~/.local/state/nicely`), and
each record's timestamp is `t`. The attributes are an allowlist of exact keys, and a value of the
wrong type is dropped too, so no field can carry a label:

- For `task`, `run_start`, `run_finish`, `sample` and `server_start`, the fields listed above,
  except `thread`, `parent` and `model` (a list). Numbers are kept only as numbers and booleans
  only as booleans. `class`, `enforce`, `pressure`, `cap_reason`, `backfill_kind`, `pool_reason` and
  `sched` are kept only with their documented values, and `version` only as `MAJOR.MINOR.PATCH`, optionally with `-alpha.N`, `-beta.N` or `-rc.N`.
  `wait_by` keeps only the reasons listed, with numeric values. A null field is left out.
- `kind` is kept for those kinds. Any other kind is sent as `kind: other` with only `t`.
- `task`, `run` and `group` are kept only as strings, replaced by the SHA-256 of a salt followed by
  the label.
- Anything else is dropped before it's queued: new fields, nested maps and lists, and the body
  (the raw line). A new field, value or kind isn't sent until it's added to the allowlist.

The resource has `os.type`, and `host.name` (the OS's name, not looked up in DNS) hashed with the
same salt. A line that isn't JSON, or has no valid `t`, is dropped without being logged.

The Collector logs at `warn`: at `info`, resource detection logs the plain host name. **Never run
it at `debug`**, which logs the host name, raw lines with their labels, and the OTTL statements
with the salt expanded. A salt that has appeared in a debug log must be replaced. If it's a shared
salt, every installation using it is exposed, and they all need the new one.

File offsets and the export queue are kept in `~/.local/state/otelcol/storage`. The queue holds
records that are already hashed. Each file is recognised by its first 16 bytes. nicely's server
always starts a line with `{"t":` and the timestamp, so for files it writes those bytes hold no
label. A file whose first line was written by something else could leave up to 16 bytes of that
line there. The directory is created `0700`; if it existed before, `chmod 700` it.

### The salt

An unsalted hash of a guessable name is reversible, so the salt is mandatory: with `NICELY_SALT`
unset or empty the Collector refuses to start. Make one per install, as hex (it's placed inside
OTTL strings, so no `"` or `\`), and keep it in a file of environment variables:

```sh
mkdir -p ~/.config/nicely
(umask 077 && printf 'NICELY_SALT=%s\n' "$(openssl rand -hex 32)" > ~/.config/nicely/otel-env)
chmod 600 ~/.config/nicely/otel-env  # an older file keeps its mode when overwritten
```

The `umask` creates the file private before the salt is written. If the file already existed with
a wider mode, the salt it held may have been read: make a new one.

With a salt per install, the same task hashes differently on each machine. A team that wants to
compare tasks across machines may opt in to one shared salt. Anyone who has it can test guesses
against every installation's hashes, so never write it to disk: keep it in a secret store and
pass it to the Collector's environment at start, for example with 1Password's
`op run --env-file` and an `op://` reference in place of the value.

A per-install salt is fine in the `0600` file above: the plain labels it protects already sit in
the event files, readable by the same user.

### Where it goes

`OTEL_EXPORTER_OTLP_ENDPOINT` (in the same file) is the OTLP/HTTP base URL; the default is
`http://localhost:4318`. With no endpoint, merge [`local.yaml`](otel/local.yaml) over the config
to keep everything on the machine: it writes OTLP JSON lines to
`~/.local/state/otelcol/nicely.jsonl` instead, through the same privacy transform.

To run it by hand, in a POSIX shell (`set -a` exports what the file sets):

```sh
(set -a; . ~/.config/nicely/otel-env; exec otelcol-contrib --config=collector.yaml --config=local.yaml)
```

### As a user service

Put `otelcol-contrib` in `~/.local/bin` and the two configs in `~/.config/nicely/otel/`. Drop the
`local.yaml` argument when there's an endpoint.

Linux: `~/.config/systemd/user/nicely-otel.service` (`%h` is the home directory), then
`systemctl --user enable --now nicely-otel`.

```ini
[Unit]
Description=Ship nicely's event record as OTLP logs

[Service]
EnvironmentFile=%h/.config/nicely/otel-env
ExecStart=%h/.local/bin/otelcol-contrib --config=%h/.config/nicely/otel/collector.yaml --config=%h/.config/nicely/otel/local.yaml
Restart=on-failure

[Install]
WantedBy=default.target
```

macOS: `~/Library/LaunchAgents/nicely-otel.plist`, then
`launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/nicely-otel.plist`. launchd doesn't
expand `$HOME`, so a shell does.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>nicely-otel</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/sh</string><string>-c</string>
    <string>set -a; . "$HOME/.config/nicely/otel-env"; exec "$HOME/.local/bin/otelcol-contrib" --config="$HOME/.config/nicely/otel/collector.yaml" --config="$HOME/.config/nicely/otel/local.yaml"</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
</dict>
</plist>
```
