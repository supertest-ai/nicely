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
| `cpus_min`, `cpus_max`, `mem_per_worker_mb`, `mem_fixed_mb` | The request after history was applied: `--cpus A..B`, plus `--mem-per-worker` or `--mem`, replaced by the measured history when there is one. |
| `est_ms`, `est_mem_mb` | The history's estimates when it asked: expected duration (0 = unknown), and memory (per worker if it asked per worker, else for the whole task; null = no history). |
| `ran` | It was granted and started. False: it gave up (or was killed) while queued. |
| `width`, `mem_mb` | **The width it actually ran at** (the `{cpus}` it got) and the memory granted. Width varies naturally with the load, so `width` against `duration_ms` is how speedup curves can be learned. |
| `charge_mc`, `charge_rule` | Millicores charged against the CPU pool (`1000` = 1 core) and the rule used (`v0_whole` or `v1_peak`). Under `v1_peak` (default), a task with learned CPU peak is charged `clamp(ceil_50(peak_mc), 50, width * 1000)` and ratcheted upward if a live burst exceeds its charge; otherwise it is charged `width * 1000`. `null` for nested or unrun tasks. |
| `pool_at_grant`, `free_at_grant`, `free_mc_at_grant`, `behind`, `room_cpus`, `room_mc`, `mem_room_mb`, `mem_budget_mb`, `mem_floor_cpus`, `share`, `cap`, `cap_reason`, `backfill_kind`, `head_reserved_ms`, `hist_peak_mc`, `pred_ms`, `pred_knee` | Scheduling decision context at grant time (`cap_reason` in `declared`, `history_peak`, `memory_funded`, `pool`, `none`; `backfill_kind` in `on_time`, `spare`, `unused`). `null` for nested or unrun tasks. |
| `decision` | Exact CPU and memory inputs to admission, including the history cap and backfill limits. This field stays in the local event log and reproduces the granted width and memory. It is null for nested and unrun tasks. |
| `enforce` | `cgroup` (Linux systemd scope) or `watchdog` (polling; macOS, or nested tasks). |
| `backfill` | It started ahead of the queue's head (EASY backfill). |
| `arrival_ms`, `wait_ms`, `wait_by` | Arrival timestamp (epoch ms) and time queued, total and split by what held it: `cpu`, `mem`, `reservation` (waiting for the head), `backstop` (CPU feedback shrank the pool, or memory pressure), `priority` (a higher class held the head), `unknown` (before the first scheduling pass, a few ms), `parent` (a nested task, waiting for room in its parent's grant). |
| `start_ms`, `duration_ms` | When it was granted (epoch ms) and how long it held the grant. |
| `peak_mb` | Measured peak memory: the scope's `memory.peak` on Linux, else the process tree's footprint. A nested task without a reported positive whole-MB peak records `null`. |
| `cpu_ms`, `peak_mc` | The task tree's user + system CPU time (`cpu.stat` on Linux, else the process tree including reaped children), and its measured peak CPU utilization in millicores (`peak_mc`). `cpu_ms / duration_ms` is the cores it used on average. Null when not measured. |
| `exit` | The command's exit code (128 + signal if a signal killed it); null if the wrapper died without saying. |
| `oom` | Killed for exceeding its memory cap. |
| `clean`, `reclaimed` | The wrapper said DONE; or it vanished, and the server took the grant back and stopped the task's process group. |

### `run_start`, `run_finish`

A run is a group: everything one `moon run` (or one `NICELY_GROUP`) asked for. `run_start` has
`group`, `run`, `class` and `thread`. `run_finish` adds `tasks` (how many ran), `start_ms`,
`finish_ms` (its last task's end) and `duration_ms`. A run finishes when nothing of it is queued or
running and either its `moon` has exited or it has been idle for 10 minutes.

### `sample`: the machine, every 10 seconds

`cpus_nominal`, `cpus_pool` (after the CPU-feedback backstop), `cpus_granted`, `pool_target`,
`pool_reason` (`nominal`, `competing_share`, `floor`, `band_hold`), `pool_dwell`; `cores_busy`
(machine-wide), `cores_ours` (our tasks' trees), `cores_outside`, `cores_yielding` (the
part of the outside that ran at background or maintenance QoS, macOS only, not counted against the
pool), and `cores_competing_ema`; `mem_budget_mb`,
`mem_reserved_mb`, `mem_avail_mb`; `load1`; `psi_cpu_pct` (Linux PSI cpu some avg10, else null);
`pressure` (the OS memory pressure level); `mem_backstop` (new memory grants are paused);
`running` and `queued`.

### `server_start`: once when the server starts

`version`, `protocol`, `pid`, `sched` (`easy`, `fifo`, `group`), `charge_rule` (`v0_whole` or
`v1_peak`), `feedback`, `reserve`, `baseline`, `mem_budget_mb`, `cpus_nominal`, `cpus_pool`,
`pool_reason`, `governed_share_floor`, `idle_exit_s`, `shrink_dwell`, `grow_dwell`, `band`, and
`ema_alpha`.

### Replaying historical records

`nicely replay FILE --events` reconstructs an approximate input stream from monthly event records. It
uses the original finish timestamps, so policy changes can grant a different set of tasks. Use it
to inspect grants and invariants. Comparing wait time requires a simulation that finishes the same
work under each policy.

## Queries (DuckDB)

Start `duckdb` and define one view over every month:

```sql
CREATE VIEW ev AS
SELECT * FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true,
                            sample_size = -1)
UNION ALL BY NAME
SELECT NULL::DOUBLE AS cores_yielding WHERE false;
```

A column that is null on every line so far is typed `JSON`; the casts below (`::INT`, `::DOUBLE`)
keep the queries working from the first day. `sample_size = -1` reads every line to find the
columns, not just the first ones, so a field that first appears deep in a month file (after an
upgrade) is still found. A field added since the oldest logs would be missing altogether over logs
that predate it; the `UNION ALL BY NAME` declares it (`cores_yielding`, added after 0.4.1), so it
reads as null there.

### 1. The knee per task: width against duration

The knee is the narrowest width within 10% of the task's best median time. Wider than that buys
little. Natural variation means you need several runs per width, and runs on a loaded machine are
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

## Shipping with OpenTelemetry

[`docs/otel/collector.yaml`](otel/collector.yaml) is an OpenTelemetry Collector config
(tested with otelcol-contrib 0.166.0) that tails the event files and sends every line as an OTLP log
record, with no change to nicely. CI runs it against a pinned otelcol-contrib
(`tests/otel/check.py`). Refusing to start without a salt relies on how 0.166.0 treats an empty
value, so pin that version and run the check against any other version before upgrading. It reads `$XDG_STATE_HOME/nicely` (default `~/.local/state/nicely`), and
each record's timestamp is `t`. The attributes are an allowlist of exact keys, and a value of the
wrong type is dropped too, so no field can carry a label:

- For `task`, `run_start`, `run_finish` and `sample`, the fields listed above, except `thread` and
  `parent`. Numbers are kept only as numbers and booleans only as booleans. `class`, `enforce` and
  `pressure` are kept only with their documented values. `wait_by` keeps only the reasons listed,
  with numeric values. A null field is left out.
- `kind` is kept for those kinds and `server_start` (which keeps its version, scheduler,
  charge rule, pool/memory settings, and idle timeout, while dropping free-form fields like
  `model`). Any other kind is sent as `kind: other` with only `t`.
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
