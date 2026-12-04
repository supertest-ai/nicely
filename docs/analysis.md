# Analysing the event record

The server appends what happened to JSON lines, one file per month (UTC):

```
$XDG_STATE_HOME/nicely/events-YYYY-MM.jsonl     (default ~/.local/state/nicely/)
```

The files are append-only, and only the server writes them. There's no database and no rotation
beyond the monthly file: delete old months when you no longer want them. Every line is an object
with `t` (epoch ms) and `kind`.

## Record kinds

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
| `held` | CPUs its grant took from the pool: `width`, plus the cores its history used beyond its widest width (its own threads). Null in records written before it was counted, and for a nested task: it runs inside its parent's grant, which the parent's `held` already counts. |
| `enforce` | `cgroup` (Linux systemd scope) or `watchdog` (polling; macOS, or nested tasks). |
| `backfill` | It started ahead of the queue's head (EASY backfill). |
| `wait_ms`, `wait_by` | Time queued, total and split by what held it: `cpu`, `mem`, `reservation` (waiting for the head), `backstop` (CPU feedback shrank the pool, or memory pressure), `priority` (a higher class held the head), `unknown` (before the first scheduling pass, a few ms), `parent` (a nested task, waiting for room in its parent's grant). |
| `start_ms`, `duration_ms` | When it was granted (epoch ms) and how long it held the grant. |
| `peak_mb` | Measured peak memory: the scope's `memory.peak` on Linux, else the process tree's footprint. A nested task without a reported positive whole-MB peak records `null`. |
| `cpu_ms` | The task tree's user + system CPU time: the scope's `cpu.stat` on Linux, else the process tree (own time plus reaped children's), never less than the kernel's count for the reaped command and the descendants it waited for. `cpu_ms / duration_ms` is the cores it used on average. Null in records written before it was measured, or for a nested task whose wrapper didn't report it. |
| `exit` | The command's exit code (128 + signal if a signal killed it); null if the wrapper died without saying. |
| `oom` | Killed for exceeding its memory cap. |
| `clean`, `reclaimed` | The wrapper said DONE; or it vanished, and the server took the grant back and stopped the task's process group. |

### `run_start`, `run_finish`

A run is a group: everything one `moon run` (or one `NICELY_GROUP`) asked for. `run_start` has
`group`, `run`, `class` and `thread`. `run_finish` adds `tasks` (how many ran), `start_ms`,
`finish_ms` (its last task's end) and `duration_ms`. A run finishes when nothing of it is queued or
running and either its `moon` has exited or it has been idle for 10 minutes.

### `sample`: the machine, every 10 seconds

`cpus_nominal`, `cpus_pool` (after the CPU-feedback backstop), `cpus_granted`; `cores_busy`
(machine-wide), `cores_ours` (our tasks' trees) and `cores_outside`; `mem_budget_mb`,
`mem_reserved_mb`, `mem_avail_mb`; `load1`; `psi_cpu_pct` (Linux PSI cpu some avg10, else null);
`pressure` (the OS memory pressure level); `mem_backstop` (new memory grants are paused);
`running` and `queued`.

## Queries (DuckDB)

Start `duckdb` and define one view over every month:

```sql
CREATE VIEW ev AS
SELECT * FROM read_json_auto('~/.local/state/nicely/events-*.jsonl', union_by_name = true);
```

A column that is null on every line so far is typed `JSON`; the casts below (`::INT`, `::DOUBLE`)
keep the queries working from the first day.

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
- `backstop`: outside load or memory pressure.
- `priority`: higher classes kept lower ones waiting.

### 5. The machine by hour: our cores against everyone else's

```sql
SELECT date_trunc('hour', make_timestamp(t * 1000)) AS hour,
       round(avg(cores_ours), 1) AS ours,
       round(avg(cores_outside), 1) AS outside,
       round(max(load1), 1) AS peak_load,
       round(avg(mem_reserved_mb) / 1024, 1) AS reserved_gb,
       round(min(mem_avail_mb) / 1024, 1) AS min_avail_gb,
       count(*) FILTER (WHERE pressure <> 'normal' OR mem_backstop) AS pressured_samples,
       round(avg(queued), 1) AS avg_queued
FROM ev WHERE kind = 'sample'
GROUP BY hour ORDER BY hour;
```

When `outside` is high and `avg_queued` is high, other work is crowding out governed tasks. That's
the case the CPU-feedback backstop is for: it shrinks the pool to no less than half the machine.
