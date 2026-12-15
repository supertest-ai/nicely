# CLI, Config, and Environment Reference

This page documents every command, flag, configuration option, environment variable, and file path
in `nicely`.

- Want the quickstart? Start with [README.md](../README.md).
- Picking and refining task flags step by step? See [Sizing Tasks](sizing.md).
- Want to understand scheduling, enforcement, and the pure-step engine? See [How nicely Works](how-it-works.md).
- Diagnosing a problem or version mismatch? See [Versions, Handoff & Troubleshooting](troubleshooting.md).

## Opt-in and configuration precedence

`nicely` wrappers are **off by default** so task definitions can live in shared repositories without
affecting machines that have not opted in.

Per-user config lives at:

```text
$XDG_CONFIG_HOME/nicely/config.toml   (default: ~/.config/nicely/config.toml, on macOS too)
```

Relative or empty `XDG_CONFIG_HOME` values are ignored per XDG rules, falling back to
`~/.config/nicely/config.toml`.

Example `config.toml`:

```toml
govern = true                                     # wrappers ask the server when NICELY is unset
serve = "--idle-exit 0"                           # host flags for auto-started servers (beats NICELY_SERVE_ARGS)
supervised = true                                 # a supervisor runs `nicely serve --supervised`
alone_grace_s = 600                               # seconds an oversize job waits before draining
daemon_cgroups = ["system.slice/docker.service", "system.slice/containerd.service"]  # Linux daemon cgroups summed for telemetry
```

### Precedence rules

**Whether a task wrapper governs:**

| Priority | Condition | Result | `nicely status --json` `governing` |
|---|---|---|---|
| 1 | `NICELY=1` | Governing **on** (`config.toml` is not consulted for this decision) | `{"on": true, "from": "env"}` |
| 2 | `NICELY` set to anything else (for example `NICELY=0` or `NICELY=""`) | Governing **off** (`execv` directly) | `{"on": false, "from": "env"}` |
| 3 | `NICELY` unset, `govern = true` in `config.toml` | Governing **on** (wrapper exports `NICELY=1` to `CMD` so nested and older wrappers govern too) | `{"on": true, "from": "config"}` |
| 4 | `NICELY` unset, `govern = false` in `config.toml` | Governing **off** | `{"on": false, "from": "config"}` |
| 5 | `NICELY` unset, `govern` omitted or file missing/malformed | Governing **off** | `{"on": false, "from": "default"}` |

**Server auto-start flags:**

1. If `serve` is set in `config.toml` (even if empty), it is split on whitespace and used as
   `nicely serve` arguments. When `NICELY_SERVE_ARGS` is also set and differs after whitespace
   splitting, one stderr warning line is printed per server start
   (`nicely: NICELY_SERVE_ARGS ignored; config.toml serve = wins (<path>)`); identical token lists
   stay silent.
2. Otherwise, if `NICELY_SERVE_ARGS` is set in the environment (even if empty), it is split on
   whitespace and used as a fallback.
3. Otherwise, `nicely serve` starts with its built-in defaults (`--sched group --feedback --idle-exit 600`).

Each server start records the winner as `args_source` (`config`, `env_fallback`, `built_in`, or
`explicit_argv` for a `nicely serve` run by hand) and ends its `nicely: serving ...` stderr line
(in `serve.log` for an auto-started server) with `args "<argv>" from <args_source>`.

**Oversize run-alone grace (`alone_grace_s`):**

1. `--alone-grace SECS` on `nicely serve`, if passed.
2. Otherwise `NICELY_ALONE_GRACE_S` in the server's environment, if set (an invalid value is a usage error and exits `64`).
3. Otherwise `alone_grace_s` in `config.toml`, if set.
4. Otherwise `600` seconds (10 minutes).

**Supervised** (`NICELY_SUPERVISED`, when set, wins: `1` is on, anything else off; else
`supervised` in `config.toml`; else off): this host has a supervisor running
`nicely serve --supervised` (see the README's "Running nicely supervised"). Wrappers and
`nicely ensure` then never start a server, and wrappers never ask one to retire. A governed wrapper
that finds no server waits up to 30 s for the supervisor to bring it back, then runs ungoverned at
its off width. For compatible requests, it still runs the server's own binary when that differs from
its own; if a request uses a flag the supervised server predates, the wrapper refuses to run it and
exits [`76`](#exit-codes).

**System mode** (`/etc/nicely/config.toml`): a host-wide server, run by a system service, serves
every user of the host. The file sets `socket` (an absolute path, for example
`"/run/nicely/nicely.sock"`) and may set `supervised = true`. It is read before the per-user
config, and nothing a user sets overrides it: every command uses its `socket`, `NICELY_SOCK` and
`NICELY_SUPERVISED` are ignored with a one-line warning, and wrappers and `nicely ensure` behave as
supervised. A wrapper judges the server alive only by connecting to the socket, and its "running
ungoverned" warning names the socket and the system config. The server shares its runtime
directory (`0750`) and socket (`0660`) with its group, writes its identity beside the socket, and
deletes its monthly event files older than 90 days when it starts. It never uses an XDG path: its
event record and replay input log go to the unit's `StateDirectory=` (`$STATE_DIRECTORY`, else
`/var/lib/nicely`). It makes no jobserver FIFO: each `nicely run` makes its own. It writes no legacy
`server.json`. Its memory budget is the host's (`--mem-budget`, default 75% of `MemTotal`), never
capped by its own cgroup ancestors, and one user may be granted all of it: there is no per-user
cap, so a host must not set `MemoryMax` on developers' user slices. Clients (`nicely report`,
`nicely bench`, a wrapper's load probe) look for the record
in `/var/lib/nicely`, so the unit should name `StateDirectory=nicely`. Members of the group can
read it: the documented unit makes the directory `0750`, and the server writes the event and input
files `0640` whatever its umask. A system config without an
absolute `socket`, or one that can't be read, is warned about and ignored.

**Daemon telemetry cgroups (`daemon_cgroups`, Linux only):**

Optional array of Linux cgroup v2 directory paths or single-segment glob patterns summed by
`nicely serve` for daemon memory telemetry (`daemon_anon_mb` from `memory.stat` `anon` every
second, plus `daemon_mem_mb` from `memory.current` while an `--unmeasured` task runs). Paths are
relative to `/sys/fs/cgroup` and may carry a leading `/` or `/sys/fs/cgroup/` prefix (for example
`"system.slice/docker.service"`, `"/system.slice/containerd.service"`,
`"user.slice/user-900.slice/user@900.service/app.slice/+([a-z0-9])"`, or
`"user.slice/user-900.slice/user@900.service/user.slice/docker-*.scope"`).

- **Omitted (default):** keeps the built-in Docker discovery order — rootless user
  `app.slice/docker.service`, then rootless user `docker.service`, then
  `system.slice/docker.service` (first readable wins).
- **Non-empty list:** expands any glob entries against child cgroup directories (caching directory
  listings for 2 s), keeps only top-most unique matches (never double-counting duplicates or child
  cgroups sitting beneath another matched cgroup, since cgroup v2 `memory.stat` and
  `memory.current` are already hierarchical), and sums bytes across all readable cgroups before
  converting to MB (`>> 20`). Vanished or absent units are skipped; if none are readable, the
  daemon fields are omitted (never `0`).
- **Single-segment glob syntax:** within any path segment, `*` matches zero or more characters,
  `?` matches one character, `[...]` / `[!...]` matches a character class, `+([...])` matches one
  or more characters from a class, and whole-segment `!(pat1|pat2|...)` matches any directory name
  not matching any listed pattern. Wildcards never cross `/`, and `**` is rejected.
- **Empty list (`daemon_cgroups = []`):** disables daemon cgroup sampling completely.
- **Validation:** entries are validated once when `nicely serve` starts. Empty strings, leading or
  trailing whitespace, control characters or `\`, empty segments (`//`), `.` or `..` traversal
  segments, the root cgroup (`/` or `/sys/fs/cgroup`), file suffixes (`memory.current` /
  `memory.stat`), recursive `**` or malformed glob syntax, and duplicate normalized entries are
  each reported once to stderr and ignored. If every entry in a non-empty list is invalid,
  `nicely serve` warns once and falls back to the default discovery. Ignored on macOS.

**Config file resilience:** Unknown keys in `config.toml` are ignored so older binaries can read
newer config files. A malformed or unreadable file prints a single warning line to stderr (including
the line number on syntax errors) and is treated as absent, so a broken config never breaks a build.

> [!NOTE]
> Setting `NICELY=1` only in a project `mise.local.toml` works only in shells that load `mise`'s
> `[env]`. Putting `govern = true` in `~/.config/nicely/config.toml` covers every shell, IDE, and
> agent subprocess on the machine.

## Task wrapper: `nicely [flags] -- CMD...`

```sh
nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class C] [--key K] [--unmeasured] [--provisional] [--probe-json] -- CMD...
```

The task-side syntax and `{cpus}`, `{workers}`, `{mem}` placeholders are not yet frozen; after a
declared stabilisation point they become additive-only (any break before then is listed under
**Breaking** in the release notes — see
[CONTRIBUTING.md](../CONTRIBUTING.md#the-compatibility-rule)). For the ordered workflow of choosing
and refining these flags, see [Sizing Tasks](sizing.md).

| Flag | Default | Meaning |
|---|---|---|
| `--cpus N\|A..B\|A..\|A..all` | `1` (`1..2` with `--provisional`) | Whole CPU count (`4`, rigid), bounded work-conserving range (`2..6`), or open-ended range (`1..`, `1..all`) whose ceiling resolves to the machine's available CPUs (at least `A` when `A` exceeds available CPUs, matching `A..A`). Choose a bounded top near a known scaling knee, or use an open-ended range when the task scales to the machine. |
| `--off-cpus N` | the `--cpus` ceiling | Width when nicely isn't governing (governing off, or no server reachable), capped at the machine's available CPUs. Use it when a task also runs on ungoverned hosts such as CI and its width there should differ from the governed ceiling (`--cpus 1..all --off-cpus 2`). It may exceed the ceiling. Ignored when governed; never sent to the server. |
| `--mem-per-worker SIZE` | `0` | Memory per worker. Granted workers are bounded by `min(CPUs, (free_mem − mem_fixed) / mem_per_worker)` (accounting for any `mem_cap_mb` ceiling and container memory budgets; see [Memory learning](how-it-works.md#memory-learning)). Measured history raises bookings above the declared floor at every width (including clamped `< lo` grants and `--off-cpus` fallbacks) and never lowers them. |
| `--mem SIZE` | `0` (`512M` with `--provisional` and no history) | Fixed memory for the whole task. Combined with `--mem-per-worker`, it represents the fixed portion alongside per-worker memory. Measured history raises bookings above the declared floor and never lowers them. When both `--mem` and `--mem-per-worker` are omitted, history sizes bookings without enabling a hard memory cap, automatically fitting base + per-worker for ranged tasks (`lo < hi`, `≥ 0.9.2`) once clean runs span `≥ 2×` in width (sending the additive `mem_cap_mb=N` `WANT` key to hold bookings flat past `2·W` when `p > 0` and `2·W < hi`; older servers ignore it and remain uncapped) and falling back to flat `max × 1.25` otherwise (see [Memory learning](how-it-works.md#memory-learning)). |
| `--container-mem SIZE` | `0` | Fixed memory (`Cfix`) of the containers the task starts (same `SIZE` syntax as `--mem`, requires server ≥ `0.8.14`). Combines with `--container-mem-per-worker` (`Cpw`) as `C(w) = Cfix + Cpw·w` at the granted width `w`; either may be given alone. On Linux, books `CMD`'s memory `client(w)` plus `C(w)` on the host budget. On macOS, books `client(w)` on the host budget and `C(w)` against the Docker VM budget (probed lazily on the first container-memory task; see [macOS VM budget](containers.md#lazy-docker-vm-probe-and-vm-budget-macos)). `{mem}` and `NICELY_MEM_MB` stay `CMD`'s own memory, and history learns `CMD`'s memory separately (see [Memory learning](how-it-works.md#memory-learning)). |
| `--container-mem-per-worker SIZE` | `0` | Per-worker memory of the containers the task starts (same `SIZE` syntax as `--mem`, requires server ≥ `0.8.21`). Adds a slope to `--container-mem` so container memory scales with the granted width `w`: `C(w) = Cfix + Cpw·w`, acting as a floor at every width `1..=hi` (including clamped grants and `--off-cpus` fallbacks). Either flag may be given alone; on an older server the wrapper waits to replace it or exits `76` when waiting is unsafe (see [Exit codes](#exit-codes)). |
| `--class C` | `NICELY_CLASS` or `background` | Queue priority class: `interactive`, `gate`, or `background`. Acts only in the server queue; never lowers OS priority (`nice` / QoS). |
| `--unmeasured` | off | Marks daemon-only work whose real work runs outside `nicely`'s measurement (such as `docker build` / BuildKit, or containers without `--container-mem*` outside a Linux slice; do not pair with ranged `--container-mem*` tasks, which already book `C(w)` elastically). Granted the top of `--cpus` (rigid, waiting for all of it) and its declared memory, with no learned memory, width cap, or peak charging from history. While running, its booked CPUs (minus the thin wrapper's own measured CPU) offset `cores_outside` in `--feedback` so daemon work within booked cores is not double-counted, while daemon CPU bursts above booked cores still shrink `cpus_pool` (raw `cores_outside` and `cpus_outside` telemetry stay unchanged). Hard limits still apply to `CMD` when memory is declared (see [Floors, hard caps, and `--unmeasured`](sizing.md#floors-hard-caps-and---unmeasured)). Runs are recorded as `unmeasured` and never size measured runs. On Linux, when a `docker.service` cgroup is readable, the server records telemetry-only daemon deltas (not a sizing signal; see [`task` event fields](analysis.md#task-one-per-task-when-it-ends)). Takes precedence over `--provisional` if both are set. |
| `--provisional` | off | Marks a declaration as an initial estimate (requires server ≥ `0.8.24`; on an older server the wrapper waits to replace it or exits `76` when waiting is unsafe). On a governed host (unless `--unmeasured` is set), the wrapper keeps any declared sizing flags and applies conservative defaults for omitted ones: `--cpus 1..2` whenever `--cpus` is omitted (regardless of whether history exists), and `512M` fixed memory without a hard kill cap when neither `--mem` nor `--mem-per-worker` is declared and no history estimate applies. Prints a one-run sizing proposal on stderr at exit unless `--unmeasured` or `NICELY_PROBE=0` is set. Combined with `--unmeasured`, `--unmeasured` wins. No effect when governing is off or no server is reachable. |
| `--probe-json` | off | Emits the one-run advisory sizing proposal on stderr as a single compact JSON line instead of text (requires server ≥ `0.8.24`). Equivalent to setting `NICELY_PROBE_JSON=1` in the environment. Silenced when `NICELY_PROBE=0` is set. |
| `--key K` | unset | Explicit history key (used for `$XDG_STATE_HOME/nicely/mem/`). For display/event labels (`task`), `MOON_TARGET` takes precedence if set, then `--key`, then the command's basename. For the history file key, `--key` takes precedence, then `MOON_TARGET`, then the full command string. |

**Repeated flags:** Passing `--cpus`, `--mem`, `--mem-per-worker`, `--container-mem`,
`--container-mem-per-worker`, `--off-cpus`, `--key`, or `--class` more than once (in the task
wrapper, `nicely bench`, or `nicely run`, including `=` forms) is a usage error: `nicely` exits
`64` and names both values without running `CMD`. Boolean flags (`--unmeasured`, `--provisional`,
`--probe-json`) are idempotent.

### One-run advisory probe

*(Reference details below; see [Sizing Tasks — Using `--provisional` and reading the probe](sizing.md#using---provisional-and-reading-the-probe)
for how to use the probe when onboarding a task.)*

When connected to a server (governed), not `--unmeasured`, and `NICELY_PROBE` is not `0`, `nicely`
prints one advisory sizing line on stderr after `CMD` exits if either:

1. `--provisional` was passed, or
2. no sizing flag (`--cpus`, `--mem`, `--mem-per-worker`, `--container-mem`,
   `--container-mem-per-worker`) was passed, a named key is set (`--key` or `MOON_TARGET`), and
   that key had no prior measured history.

Keyless undeclared invocations (neither `--key` nor `MOON_TARGET`, whose implicit history key is
the full command string) do **not** auto-probe, so commands with varying arguments stay quiet; pass
`--provisional` or `--key` to probe them. Set `NICELY_PROBE=0` to silence the probe completely
(including for `--provisional`, `--probe-json`, and `NICELY_PROBE_JSON=1`). When governing is off
or no server is reachable, the probe never runs.

The probe never writes to stdout and never changes `CMD`'s exit code. Pass `--probe-json` or set
`NICELY_PROBE_JSON=1` to emit the structured JSON form instead of text.

**Text line format (stable; proposed flags follow `): `; see [Sizing Tasks](sizing.md#using---provisional-and-reading-the-probe)
before copying `--mem` onto a ranged task):**

```text
nicely: provisional sizing (confidence medium): --cpus 1..4 --mem 500M --container-mem 1000M
nicely: provisional sizing (confidence medium; cpu capped at 8): --cpus 1..8 --mem 500M --container-mem 1000M
nicely: provisional sizing (confidence medium; container-mem not observable here): --cpus 1..4 --mem 640M
nicely: provisional sizing (confidence low: short_run, suspected_cache_hit; container-mem not observable here): --cpus 1..2
nicely: provisional sizing refused (containers_outside_slice): pass $NICELY_CONTAINER_ARGS so containers run inside the task slice
```

- CPU proposes `1..hi` where `hi = max(ceil(cpu_ms / dur_ms), ceil(peak_mc / 1000))`, floored at
  `2` and capped at `8`. When the raw ceiling exceeds `8`, the text line adds `cpu capped at 8`
  and the JSON sets `bounds.cpu_capped: true`.
- Memory proposes fixed `--mem` from the client process-tree peak (`scope_peak` on sliced Linux,
  or the process-tree peak elsewhere) × `1.25` (rounded up); it never proposes `--mem-per-worker`.
  On sliced Linux, when the whole-group peak (`slice_peak`, covering the client scope and containers
  measured in the user slice or rootful Docker's root-level slice, `≥ 0.9.3`) exceeds `scope_peak`,
  it also proposes `--container-mem` from `(slice_peak − scope_peak)` × `1.25`. Outside sliced
  Linux (macOS or unsliced Linux), container memory is reported as `not observable here` and never
  proposed as `0`. Runs shorter than `400 ms` omit `--mem` and `--container-mem`.
- Low-confidence reasons: `short_run` (`dur_ms < 400`), `throttled` (Linux cgroup
  `throttled_ratio > 0.2`), `over_grant_peak` (macOS or uncapped run with
  `peak_mc > grant × 1.25`), `noisy_host` (grant below requested ceiling, covering server sample
  with outside cores `> max(1, machine_cpus / 8)`, or memory pressure), `suspected_cache_hit`
  (`dur_ms < 2000`), and `containers_outside_slice` (refusal on sliced Linux only, when the command
  word is `docker`, `docker-compose`, `podman`, `podman-compose`, or `nerdctl` — or `docker`/
  `compose` at a command position in a `sh -c`/`bash -c` script — with `slice_peak == scope_peak`
  and `used_cores < 0.1`; macOS and unsliced Linux never refuse and instead report
  `container-mem not observable here`).

**JSON format (`schema: 1`, single compact line on stderr):**

```json
{"schema":1,"kind":"sizing_proposal","source":"probe","key":"api:test","runs":1,"confidence":"medium","reasons":[],"refused":false,"refusal_reason":null,"advice":null,"proposed":{"cpus":"1..4","mem":"500M","mem_per_worker":null,"container_mem":"1000M","container_mem_per_worker":null,"flags":"--cpus 1..4 --mem 500M --container-mem 1000M"},"container_mem_observable":true,"container_mem_note":null,"bounds":{"cpu_floor":2,"cpu_cap":8,"cpu_capped":false,"headroom":1.25},"observed":{"granted_cpus":4,"dur_ms":5000,"cpu_ms":12000,"used_cores":2.4,"peak_mc":3600,"client_peak_mb":400,"slice_peak_mb":1200,"container_peak_mb":800,"throttled_usec":0,"throttled_ratio":0.0}}
```

- `source`: `"probe"` for a one-run advisory probe (`runs: 1`).
- `confidence`: `"low"` or `"medium"`.
- `refused`, `refusal_reason`, `advice`: when `refused` is `true`, `refusal_reason` gives the code
  (such as `"containers_outside_slice"`) and `advice` carries a human-readable remediation hint
  (for example, telling the author to pass `$NICELY_CONTAINER_ARGS`); otherwise `refusal_reason`
  and `advice` are `null`.
- `proposed`: `null` when `refused` is `true`; otherwise carries `cpus`, optional `mem`,
  `mem_per_worker` (always `null` from the one-run probe), `container_mem`,
  `container_mem_per_worker`, and the formatted `flags` string.
- `container_mem_observable`: `true` on sliced Linux when client scope peak is observed; `false`
  elsewhere, with `container_mem_note: "not observable here"` and `observed.container_peak_mb: null`.
- `bounds`: clamping and headroom parameters (`cpu_floor`, `cpu_cap`, `headroom`) plus
  `bounds.cpu_capped` (`true` when the raw CPU ceiling exceeded `cpu_cap` and was clamped, `false`
  otherwise).

**Memory size syntax (`SIZE`):** `1.5G`, `450M`, `1024K`, or plain MB (`450`). Suffixes are
case-insensitive (`G`/`g` = 1024 MB, `M`/`m` = 1 MB, `K`/`k` = 1/1024 MB), rounded to whole MB.

**Placeholders in `CMD`:**

- `{cpus}` and `{workers}` — replaced anywhere in an argument with the granted CPU/worker count.
- `{mem}` — replaced with the granted memory in MB.

`nicely` executes `CMD` directly without invoking a shell (`nicely ... -- a && b` governs only `a`).
To govern a compound shell pipeline, wrap the shell explicitly: `-- sh -c 'a -j{cpus} && b'`.

**Environment exported to `CMD`:**

- Always (both governed and off paths): `NICELY_CPUS`, `NICELY_WORKERS`, `NICELY_MEM_MB`.
- When governed: `NICELY=1`, `NICELY_GROUP`, `NICELY_PARENT`, `NICELY_PARENT_START`,
  `NICELY_TASK_ID`, and `NICELY_CONTAINER_ARGS` (below).
- When governed on Linux in a systemd slice: `NICELY_CGROUP_PARENT` (below).

**Docker and other daemons:** a governed top-level task exports `NICELY_CONTAINER_ARGS` (Docker
flags in `--flag=value` form to pass unquoted), `NICELY_TASK_ID` (its 16-character lowercase hex ID,
matching `--label=nicely.task=<id>` and `task_id` in status and `events-YYYY-MM.jsonl`), and
`NICELY_CGROUP_PARENT` (sliced Linux only, for `docker run` / `docker create` and Docker API callers
such as testcontainers):

```sh
docker run $NICELY_CONTAINER_ARGS ...   # or docker create
```

`--cgroup-parent` and `NICELY_CGROUP_PARENT` apply to `docker run` / `docker create` containers,
**not** `docker build` / BuildKit: on rootless Docker with the systemd cgroup v2 driver, the
embedded BuildKit (`docker`) builder ignores `docker build --cgroup-parent=$NICELY_CGROUP_PARENT`
and runs `RUN` steps under `user@<uid>.service/app.slice/<25-char-id>` (`memory.max=max`) outside
`nicely_<pid>.slice` (host-verified in 6/6 builds on rootless Docker 29.9.1 with containerd store:
27 MB CLI peak vs. 286 MB step usage). Govern image builds with `--unmeasured` stand-in bookings
plus host-wide visibility through `0.9.6+` [`daemon_cgroups`](#opt-in-and-configuration-precedence) (for example
`user.slice/user-<uid>.slice/user@<uid>.service/app.slice/+([a-z0-9])`).

All three are unset when governing is off or no server is reachable, and inherited by nested tasks.
Do not pair `--unmeasured` with ranged `--container-mem*` tasks. For per-platform flag forms,
enforcement, teardown, and macOS Docker VM budgeting, see
[Governing Containers](containers.md#container-environment-variables-nicely_container_args-nicely_cgroup_parent)
and [Enforcement by platform](containers.md#enforcement-by-platform).

**Process group, signals, and controlling terminal:** when governing is on, `nicely` normally runs
`CMD` in its own process group, or in the caller's when it cannot take the terminal foreground.
See
[Enforcement and crash recovery](how-it-works.md#1-enforcement-and-crash-recovery) and
[Troubleshooting](troubleshooting.md#task-stopped-by-sigttou-sigttin-sigstop-or-sigtstp-exits-145150).

**When governing is off:** `{cpus}` and `{workers}` become `min(max_cpus, available_cpus)` (or
`available_cpus` for open-ended `A..` / `A..all`; `min(off_cpus, available_cpus)` with `--off-cpus`), `{mem}` becomes `mem_fixed + width * mem_per_worker`,
and `nicely` calls `execv` directly (same PID, signals, exit code; no socket, server, output, or history).

## Server: `nicely serve`

Wrappers start `nicely serve` automatically when needed, `nicely ensure` starts it for a supervisor,
or you can run it directly (for example in a terminal):

```sh
nicely serve [--pool N] [--reserve R] [--feedback|--no-feedback] [--queue-aware-growth] [--baseline B] \
  [--mem-budget MB] [--alone-grace SECS] [--sched fifo|easy|group] [--charge-rule whole|peak] \
  [--idle-exit SECS] [--status-http ADDR] [--supervised]
```

| Flag | Default | Meaning |
|---|---|---|
| `--pool N` | Available CPUs | Nominal CPU pool size (must be `>= 1`). |
| `--reserve R` | `max(pool / 8, 1)` | Extra credit CPUs that `interactive` tasks can borrow above the pool. |
| `--feedback` | On | Dynamically shrink the governed CPU pool when outside processes compete for CPU while the host is saturated or under CPU pressure (never below half the nominal pool; gate in [how-it-works](how-it-works.md#4-machine-backstops)). Accepted explicitly for compatibility and to override an earlier `--no-feedback`. |
| `--no-feedback` | Off | Disable CPU feedback pool shrinking. Cannot be combined with `--queue-aware-growth` or `--baseline` (exits `64`). |
| `--queue-aware-growth` | Off | With feedback on (rejected with `--no-feedback`), add one core when nominal capacity minus smoothed competing CPU load targets a pool one or two cores larger for ten consecutive samples, outside CPU load leaves room, memory pressure is clear, and a waiting task could use the extra core. Ordinary growth and shrink rules still apply. |
| `--baseline B` | `0.0` | Competing outside cores ignored by CPU feedback as idle machine noise (rejected with `--no-feedback`). Measure with `nicely sample`. |
| `--mem-budget MB` | 75% of physical RAM (on Linux, 75% of `min(physical RAM, ceiling memory.max)` under a cgroup v2 `memory.max`, except in system mode, where the server's own cgroup ancestors never cap the budget; on macOS, switches to `⌊75% × (physical RAM − Docker VM MemTotal)⌋` while a container-memory task is running) | Maximum host memory (MB) the server will reserve across concurrent tasks, also bounded by OS available memory (and any Linux ceiling cgroup's free memory). An explicit `--mem-budget` always wins and stays fixed for the server's lifetime; on macOS, the server logs one warning if the Docker VM's total RAM (`MemTotal`) is at least that explicit budget. |
| `--alone-grace SECS` | `NICELY_ALONE_GRACE_S`, else `alone_grace_s` in `config.toml`, else `600` | Seconds an oversize job waits without blocking smaller tasks before draining the machine to run alone (`0` drains immediately). |
| `--sched MODE` | `group` | Queue policy: `group` (default, recommended for multi-agent / multi-run machines), `easy`, or `fifo`. |
| `--charge-rule RULE` | `peak` | CPU pool accounting rule: `peak` (serializes as `v1_peak` in JSON; charges learned 1 s peak in 50 mc quanta, ratcheted upward on live bursts and, for measured tasks, decayed after a warm-up; see [how-it-works](how-it-works.md#fractional-peak-cpu-charging-v1_peak)) or `whole` (`v0_whole`; charges `width * 1000 mc`). |
| `--idle-exit SECS` | `600` (10 min) | Exit cleanly after being idle for this many seconds (`0` disables idle exit). A server whose socket is deleted still exits once idle even with `--idle-exit 0`. |
| `--supervised` | Off | For a supervisor that owns the server (systemd `Restart=always`, pitchfork, launchd). Never idle-exits, whatever `--idle-exit` says, and answers `SHUTDOWN_IF_IDLE` with `SUPERVISED` instead of exiting. At start, it retires an idle unsupervised server holding the socket and serves in its place; a busy or supervised one is left alone and `serve` exits `75` for the supervisor to retry. Shown as `supervised` in `nicely status` (text and `--json`), `/v1/status` and the server's identity. A server whose socket is deleted still exits once idle, for the supervisor to restart it. |
| `--status-http ADDR` | Off | Opt-in read-only HTTP status listener bound to a loopback address (for example `127.0.0.1:9448` or `[::1]:9448`). Serves `GET /v1/status` (`"schema_version": 2`; `HEAD` also supported; other methods return `405`, other paths return `404`) from pre-serialized in-memory daemon state (`Cache-Control: no-store`). Non-loopback addresses are rejected; front with `tailscale serve` for tailnet-only HTTPS access. If the address can't be bound (for example it's in use), a `--supervised` server exits with an error naming it; any other server warns once, records `status_http_error` in its `server_start` event, and keeps governing without HTTP status. |

> [!TIP]
> The deprecated `--floor` flag is accepted for compatibility and ignored with a warning; the
> governed share floor is always `max(pool / 2, 1)`.

### `nicely ensure`

For a supervisor (see the README's "Running nicely supervised"): makes sure a server answers on the
socket, and never owns it.

- A server answers: print one line naming the socket and exit `0`. Nothing else: no hand-off to
  the server's binary, no `SHUTDOWN_IF_IDLE`, whatever its version. Wrappers own upgrades.
- No server: start one exactly as a wrapper auto-starts it (detached in its own session and, on
  Linux unless `NICELY_CGROUP=0`, its own systemd user scope; a newer default `nicely` from
  `mise which nicely` if there is one; the server auto-start flags above). Exit `0` once it answers,
  else print the error and exit `1`.
- With `supervised` set (`config.toml` or `NICELY_SUPERVISED=1`), it never starts one: it exits `0`
  if a server answers, else prints why and exits `1`.
- Governing doesn't matter: it starts a server even when `NICELY`/`govern` leave governing off,
  as `nicely status` and `nicely top` reach the server whatever it says.

## Watching and status

### `nicely top [--once [WxH]]`

Live terminal UI connected to the server's `WATCH` stream (reconnects every second if the server is
restarting or not yet up). Sections adapt to terminal width and height, and colours use the
terminal's named palette so light and dark themes both read cleanly.

- **Interactive mode (`nicely top`):** requires a terminal on both stdin and stdout. If either is
  not a terminal, `nicely top` prints a one-line error to stderr and exits `2`.
- **One-shot mode (`nicely top --once [WxH]`):** renders one plain-text frame to stdout (using the
  second snapshot so recent events are included) and exits `0`, or `1` if the server is down. `WxH`
  defaults to the stdout terminal size when stdout is a terminal, otherwise `160x40`. Unknown
  arguments or invalid sizes print a message to stderr and exit `2`.

| Key | Action |
|---|---|
| `↑` / `k`, `↓` / `j` | Move selection across visible running and queued tasks |
| `Enter` | Toggle the detail modal for the selected task (PID, PGID, enforcement mode, history, CPU now · peak · mean against the grant, current and peak memory, daemon memory for `--unmeasured` tasks, task ID, thread ID, blocking reason) |
| `Esc` | Close the detail modal, or unzoom the focused pane |
| `Tab` / `Shift-Tab` | Move focus across visible panes (`Runs`, `Running`, `Queue`, `Events`) |
| `z` | Zoom the focused pane to full screen, or restore the previous layout |
| `e` | Cycle the `Events` pane (`wide` → `narrow` → `hidden` → `wide`) |
| `1` / `2` / `3` / `4` | Toggle the `Runs`, `Running`, `Queue`, and `Events` panes |
| `0` | Show all panes (resets `Events` to wide and exits zoom) |
| `q` / `Ctrl-C` | Quit |

### `nicely status [--brief|--json]`

`nicely status` checks the socket's identity file and hands off to the running server's executable
if it differs, so it always speaks the running server's exact format. `nicely top` hands off only on
a protocol mismatch or when the running server is newer than `nicely top`, so a newer `nicely top`
keeps its UI features against a busy older server and flags the server version in the title bar.
With `--once`, `nicely top` stays in this binary whenever the protocol matches, and prints a
one-line error (exiting `76`) if the server speaks another protocol.

- **`nicely status`** prints one line from the server plus this shell's governing state:

  ```text
  pool=12 nominal=12 free=8 granted_leases=0 tasks_running=1 tasks_waiting=0 mem_reserved=1800 mem_budget=24576
  governing: on (govern in /Users/alice/.config/nicely/config.toml)
  ```

- **`nicely status --brief`** prints a compact multi-line snapshot of the machine, runs, running
  tasks, and queue:

  ```text
  nicely: group · CPU 4/12 · mem 1.8/24.6 GB · load 3.2 · pressure normal
  run fix-login (gate): 2 done, 1 running, 1 queued, finishes ≥1m40s
    running web:e2e 4 cpu using 2.4 / 1.8G 45s/2m00s
    queued #1 api:test 4 cpu / 1.2G waited 12s, blocked by cpu: needs 4 CPUs, 2 free; starts ~1m15s
  ```

- **`nicely status --json`** prints a versioned JSON snapshot (`"schema": 3`). Key fields:
  - `governing`: `{"on": true|false, "from": "env"|"config"|"default"}` — computed by the caller
    (not the server) for the current shell.
  - `args_source`: where `nicely serve` got its arguments (`"config"`, `"env_fallback"`,
    `"built_in"`, or `"explicit_argv"`; omitted by older servers, also shown in `nicely top`'s
    title bar and `/v1/status`).
  - `cpus_nominal`, `cpus_pool`, `cpus_used`: nominal cores, current governed share, and rounded
    committed CPU charge across active tasks and top-level leases.
  - `cpus_outside`, `cpus_competing`: smoothed outside busy cores and the competing subset fed to
    the pool controller (excluding macOS background/maintenance QoS and active `--unmeasured`
    booked cores; gated by host saturation or CPU PSI, see
    [how-it-works](how-it-works.md#4-machine-backstops)), both minus `--baseline`. Older servers
    omit `cpus_competing`; read `cpus_outside` as a fallback.
  - `cores_busy_peak`: the host's highest busy-core reading since the server started.
  - `mem_budget_mb`, `mem_reserved_mb`, `mem_avail_mb`, `mem_ours_nonreclaimable_mb`,
    `mem_ceiling_cgroup`, `mem_ceiling_mb`,
    `container_budget_mb`, `container_reserved_mb`, `container_vm_mem_mb`, `daemon_anon_mb`,
    `mem_pressure`, `mem_backstop`: host memory budget (on macOS, stays at the full default while no
    container-memory task is booked and switches to `⌊75% × (physical RAM − container_vm_mem_mb)⌋`
    while one is booked unless `--mem-budget` was explicit), host reservations (client plus
    host-booked container memory on Linux; client-only on macOS), available RAM (capped by any Linux
    ancestor cgroup v2 `memory.max`), optional Linux sum of running tasks' non-reclaimable slice
    memory in MB (`memory.stat`, also in `/v1/status` and `sample` events; `0` when idle with the
    memory controller delegated; omitted on macOS, without delegation, or while any running task
    is unsliced), optional Linux ceiling cgroup path and live limit in MB,
    optional macOS Docker VM budget, VM reserved memory, and VM total RAM in MB (omitted until a
    `--container-mem` task activates the probe and while Docker is off; also included in
    `nicely status` text and `/v1/status`), optional Linux non-reclaimable daemon anonymous memory
    in MB (`memory.stat` `anon` summed across `daemon_cgroups` or default `docker.service`, sampled
    every second whenever readable and also included in `/v1/status` and `sample` events; omitted on
    macOS or when no daemon cgroup is readable), pressure label (`normal`/`warn`/`critical` on
    macOS; `psi N%` on Linux), and whether the memory-pressure backstop is pausing new memory grants
    (see [how-it-works.md](how-it-works.md#4-machine-backstops)).
  - `head`, `runs`, `running`, `queue`: current queue head reservation, per-run summaries, running
    tasks (carrying `task_id` when sent by the wrapper), and queued tasks with `task_id`, `blocked`
    (`cpu`, `cpu_feedback`, `mem`, `container_mem`, `reservation`, `backstop`, `priority`), `why`,
    `start_in_s`, and `start_at_least`. Task `pid` and `pgid` use host IDs as seen by the server.
    Each task carries `uid`, the kernel-verified uid of the user who asked (new in schema 3; never
    in `/v1/status`).
  - Per running task, from the server's existing samples: `cores` (mean cores so far),
    `cores_now` (cores between the last two samples), `cores_peak` (highest sample-to-sample rate
    this run, at the sampling interval, so it can read below the 1 s `peak_mc` in events),
    `current_mb` (memory now, beside `peak_mb`), optional Linux cgroup slice non-reclaimable memory
    `slice_nonreclaimable_current_mb` and `slice_nonreclaimable_peak_mb` (`memory.stat`, excluding
    reclaimable page cache and `slab_reclaimable`; excludes embedded BuildKit build steps, which run
    outside the slice; omitted on macOS, unsliced runs, or when unavailable), `unmeasured` (an `--unmeasured` stand-in whose
    real work is in the Docker daemon), `unscoped` (a top-level Linux task running without a
    systemd scope, so no cgroup holds it to its grant; see `NICELY_CGROUP`), and, on Linux when daemon cgroups are observed,
    `daemon_current_mb` / `daemon_peak_mb` (`memory.current` growth since the task started) and
    `daemon_anon_current_mb` / `daemon_anon_peak_mb` (non-reclaimable `memory.stat` `anon` growth
    since the task started) with `daemon_shared` (the most `--unmeasured` tasks sharing that
    window); these are telemetry-only (`daemon_peak_mb` is
    [not a sizing signal](containers.md#what-is-not-covered-and-known-gaps)).
  - Older servers omit `cores_busy_peak`, `cores_now`, `cores_peak`, `current_mb`, `unmeasured` and
    the `daemon_*` fields; `nicely top` then shows mean cores and peak memory against the grant.

## Jobserver leases: `nicely run`

```sh
nicely run [-n N] [--class interactive|gate|background] -- CMD...
```

Runs `CMD` with a POSIX/GNU Make jobserver attached (`MAKEFLAGS` and `CARGO_MAKEFLAGS` set with
both `--jobserver-fds=R,W` and `--jobserver-auth=fifo:<path>`, `MFLAGS` removed, and
`NICELY_GRANTED` set to the granted token count).

| Option | Default | Meaning |
|---|---|---|
| `-n N` | Available CPUs | Maximum jobserver tokens requested (`>= 1`). |
| `--class C` | `gate` | Priority class (`interactive`, `gate`, or `background`). Note that `nicely run` defaults to `gate`, whereas leaf task wrappers default to `background`. |

Key behavioral details:

- **Top-level:** If another `nicely` binary serves the socket, hands the request off to that
  server's executable, as task wrappers do (exits `70` if that binary fails verification).
  Otherwise connects to `nicely serve` (`REQ N CLASS proto=P`), enters the unified scheduling
  queue alongside leaf tasks. It makes the jobserver FIFO itself (`0600`, `r<pid>.fifo` in its own
  runtime directory), sends the server its descriptor with `REQ` over `SCM_RIGHTS`, and unlinks it
  when `CMD` exits. The server keeps the token ledger and grows or reclaims idle tokens through
  that descriptor; it refuses, with `ERR`, a `REQ` whose descriptor is missing, isn't a FIFO, or
  isn't owned by the caller. `nicely run` does **not** check `NICELY`/`config.toml` and does **not**
  auto-start the server (exits `70` if no server is listening). A server refuses a `nicely run`
  older than `0.11.0`, which neither hands off nor says its protocol; that client exits `70`.
- **Inside a live governed task:** If `NICELY_PARENT` points to a live enclosing task wrapper,
  `nicely run` creates a private jobserver FIFO pre-filled with `min(N, NICELY_CPUS) - 1` explicit
  tokens (the task's implicit slot makes `min(N, NICELY_CPUS)` total) and runs in the task's process
  group without contacting the server. If `NICELY_PARENT` is stale, it logs a notice, clears
  `NICELY_PARENT`/`NICELY_PARENT_START`, and asks the server instead.

## Sizing tasks: `nicely bench`

*(Flag and JSON schema reference below; see [Sizing Tasks — When to run `nicely bench`](sizing.md#4-when-to-run-nicely-bench-and-picking-cpu-knees)
for when to bench vs. letting history size a task.)*

```sh
nicely bench --key K [--widths 1,2,4,8|auto] [--repeat N] [--knee-eff 0.5] \
  [--target-cpus N] [--mem SIZE] [--mem-per-worker SIZE] \
  [--class interactive|gate|background] -- CMD... {cpus}
```

Run `nicely bench --help` (or `-h`) for a full flag, width-knob, and JSON schema summary.

Sweeps rigid widths of one command as normal governed tasks (`NICELY_LABEL=bench-<sanitised key>-<unix ts>`),
waits for the server to flush their `task` events to `events-YYYY-MM.jsonl`, joins `sample` events
within each run's `[start, end]` window, fits the CPU scaling knee and upper memory envelope, and
prints one JSON object on stdout (with per-run progress and a per-width timing summary on stderr).
If any run fails, events are missing, or a ranged task's memory cannot be fitted, `nicely bench` still prints the JSON report and exits `1`.

`runs[].duration_ms` and `widths[].median_ms` are measured from grant start to command exit and
**exclude grant wait**. Time spent waiting in the server queue for a grant is recorded separately in
`runs[].wait_ms` and broken out alongside wall time on stderr (`wall (queued ..., ran ...)` and in
the per-width summary).

| Flag | Default | Meaning |
|---|---|---|
| `--key K` | required | Task key (`task` field in event records and history key passed to the wrapper). |
| `--widths 1,2,4,8\|auto` | `auto` | Width ladder to sweep. `auto` doubles `1, 2, 4, …` up to the machine's cores, plus the machine's core count itself. Width `1` is always measured even when omitted. |
| `--repeat N` | `3` | Number of runs per width (`>= 1`). |
| `--knee-eff F` | `0.5` | Minimum marginal efficiency `(speedup(w) - speedup(prev)) / (w - prev)` to keep advancing the knee. |
| `--target-cpus N` | unset | Size of the target hosts the declaration is for. For a `CENSORED` curve, limits the proposed CPU top to `2 × censored_at` when `target_cpus > machine_cpus` (or when `censored_at < machine_cpus`); otherwise proposes `1..all`. |
| `--mem SIZE` | unset | Fixed memory flag forwarded to each governed run. |
| `--mem-per-worker SIZE` | unset | Per-worker memory flag forwarded to each governed run. |
| `--class C` | unset | Queue priority class (`interactive`, `gate`, or `background`) forwarded to each governed run so bench runs can queue ahead of background CI. When omitted, each run uses `NICELY_CLASS` or `background`. |
| `-h`, `--help` | — | Print help and exit `0`. |

Key behavioral details:

- **Width knob (`{cpus}` / `NICELY_CPUS`):** Pass `{cpus}` (primary; alias `{workers}`) in `CMD`
  so each width changes the command's worker count, or read `NICELY_CPUS` (alias `NICELY_WORKERS`),
  which the wrapper exports to every governed run. On Linux, each governed run also sets a cgroup
  `CPUQuota` (`cpu.max`) cap (no CPU affinity); on macOS, there is no OS CPU cap, so a command that
  sizes itself from host cores without `{cpus}` or `NICELY_CPUS` will measure the same at every
  width. If `CMD` contains none of `{cpus}`, `{workers}`, `NICELY_CPUS`, or `NICELY_WORKERS`,
  `nicely bench` prints one warning on stderr before sweeping.

- **Bisect step:** After the ladder completes, if the knee sits between a passing width `lo` and a
  failing width `hi` with `hi - lo > 1`, `nicely bench` measures one midpoint width `(lo + hi) / 2`
  so ladder gaps do not set the knee.
- **Validity & noise:** Each run is matched to every server `sample` event during its `[start, end]`
  window plus the first sample after `end` (which covers the run's tail; `bench` waits up to 30 s
  for that sample). Timing validity (`valid`, `invalid_reason`) checks six conditions on every run
  at a width: exit `0`, full requested grant (`granted >= width`), no narrower nested `nicely` cap,
  at least one matched sample, `cpus_outside_max <= max(1, machine_cpus / 8)`, and no memory
  pressure (`mem_backstop` true, macOS pressure other than `normal`/`unknown`, or Linux PSI
  `>= 10%`). Memory validity (`mem_valid`, `mem_invalid_reason`) is separate: only `failed`,
  `short_grant`, `nested_clamp`, and `mem_pressure` disqualify a width for memory; `outside_load`
  and `unsampled` disqualify timings only. Runs shorter than `400 ms` still give no memory
  evidence. A step whose duration spread (`max - min`) exceeds half its gain (`T(prev) - T(w)`,
  floored at the gain needed to cross `--knee-eff`) is marked `"noisy": true` and neither sets nor
  ends the knee; if the knee decision depends only on noisy steps, the verdict is `INSUFFICIENT`.
- **Overthreading (Linux):** Each run records cgroup `cpu.stat` `throttled_usec` (`null` elsewhere)
  and `throttled_ratio = throttled_usec / (duration_ms * 1000)`. Widths with
  `throttled_ratio > 0.2` get `"warning": "overthreaded"` and an entry in `notes` without being
  invalidated.
- **Memory fit:** Uses the same upper-envelope fit `peak_mb <= fixed + per_worker * w` with
  25% headroom (`1.25×`, rounded up) as [Memory learning](how-it-works.md#memory-learning),
  evaluated over memory-valid widths (`mem_valid: true`) with at least one run `>= 400 ms`.
  A ranged task (2 or more distinct measured widths) produces a `"per_worker"` fit whenever 2 or
  more memory-valid widths have memory evidence, verified at every memory-valid width with a run
  `>= 400 ms` against `fixed_mb + per_worker_mb * w >= peak_mb * 1.25` (reported per width in
  `mem.checks`). `"fixed_only"` is used only for fixed-width tasks or when `per_worker_mb == 0`
  with flat peaks across widths (which adds a note in `notes`). `"unmeasured"` (exit `0`, no
  memory proposal) is returned when no run lasted `>= 400 ms` or when all widths are memory-valid
  and fewer than 2 widths had a run `>= 400 ms`. `"failed"` (exit `1`, `proposed.mem` and
  `proposed.mem_per_worker` `null`, with remediation advice in `mem.advice` and on stderr) occurs
  only when memory-invalid widths leave fewer than 2 usable widths with evidence (with at least one
  run `>= 400 ms`), or when a per-width check fails. Memory never lowers `proposed.cpus`.
- **Containers:** `nicely bench` does not accept `--container-mem` or `--container-mem-per-worker`;
  see [Sizing Tasks — Container caveat](sizing.md#container-caveat) and
  [Sizing a container lane](containers.md#sizing-a-container-lane).

**Output schema (`schema: 1`):**

```json
{
  "schema": 1,
  "key": "api:test",
  "label": "bench-api_test-1796776272",
  "cmd": ["cargo", "test", "-j", "{cpus}", "--", "--test-threads={cpus}"],
  "host": { "name": "box", "cpus": 8, "mem_mb": 16384, "version": "0.9.4" },
  "widths": [
    {
      "width": 1,
      "valid": true,
      "invalid_reason": null,
      "mem_valid": true,
      "mem_invalid_reason": null,
      "noisy": false,
      "warning": null,
      "median_ms": 1000.0,
      "speedup": 1.0,
      "marginal_eff": null,
      "util": 0.95,
      "throttled_ratio": null,
      "runs": [
        {
          "duration_ms": 1000,
          "wait_ms": 0,
          "cpu_ms": 950,
          "peak_mb": 300,
          "peak_mc": 1000,
          "exit": 0,
          "cpus_outside_max": 0.0,
          "cpus_outside_mean": 0.0,
          "mem_pressure": false,
          "samples": 1,
          "granted": 1,
          "nested_cpus_max": null,
          "throttled_usec": null,
          "throttled_ratio": null
        }
      ]
    }
  ],
  "knee": {
    "width": 4,
    "verdict": "FOUND",
    "reason": "PARALLELISM",
    "eff_threshold": 0.5,
    "censored_at": null,
    "remeasure": false
  },
  "mem": {
    "fit": "per_worker",
    "fixed_mb": 250,
    "per_worker_mb": 125,
    "max_peak_mb": 1000,
    "checks": [
      { "width": 1, "peak_mb": 300, "required_mb": 375, "fitted_mb": 375, "ok": true }
    ],
    "advice": null
  },
  "proposed": {
    "cpus": "1..4",
    "mem": "250M",
    "mem_per_worker": "125M"
  },
  "notes": []
}
```

- `invalid_reason`: timing disqualification reason — `"outside_load"`, `"mem_pressure"`, `"failed"`,
  `"unsampled"` (a run had no covering server sample, so its outside load is unknown),
  `"short_grant"` (the server granted a run fewer CPUs than the width, as when the pool was short),
  `"nested_clamp"` (the command runs nicely tasks of its own, and none of them declares a `--cpus`
  top as wide as the width, so the run couldn't use it; bench the unwrapped inner command), or
  `null`.
- `mem_valid` / `mem_invalid_reason`: memory validity for the width; `mem_invalid_reason` is
  `"failed"`, `"short_grant"`, `"nested_clamp"`, `"mem_pressure"`, or `null` (`"outside_load"` and
  `"unsampled"` do not disqualify memory).
- `knee.width`: integer `n`, `"all"` (for `CENSORED`), or `null` (for `INSUFFICIENT`).
- `knee.verdict`: `"FOUND"`, `"CENSORED"`, `"SERIAL"`, or `"INSUFFICIENT"`.
- `knee.reason`: `"PARALLELISM"` (`util < 0.6` at the first width past the knee), `"CONTENTION"`
  (`util >= 0.6`), or `null` (for `CENSORED`/`INSUFFICIENT` or when CPU time was unmeasured).
- `knee.censored_at` / `knee.remeasure`: widest passing width and `true` for `CENSORED`; `null` and
  `false` otherwise.
- `mem.fit`: `"per_worker"`, `"fixed_only"`, `"unmeasured"`, or `"failed"`. Runs shorter than
  400 ms don't count as memory evidence, because the wrapper samples memory every 200 ms. `fit` is
  `"unmeasured"` (exit `0`, with no memory proposal) when no run at any width lasted 400 ms, or
  when a ranged task has all widths memory-valid and fewer than 2 widths lasted 400 ms. `fit` is
  `"failed"` (and `nicely bench` exits `1`, leaving `proposed.mem` and `proposed.mem_per_worker`
  `null`) when a ranged task has at least one run `>= 400 ms` and memory-invalid widths leave fewer
  than 2 usable widths with evidence, or when a per-width check fails. On a failed check,
  `mem.fixed_mb` and `mem.per_worker_mb` retain the rejected candidate fit matching
  `checks[].fitted_mb`; when fewer than 2 memory-valid widths exist, both are `0` and `checks` is
  empty.
- `mem.checks`: per-width verification entries (`width`, `peak_mb`, `required_mb`, `fitted_mb`,
  `ok`) checking `fixed_mb + per_worker_mb * width >= peak_mb * 1.25` at each memory-valid width
  with a run `>= 400 ms`.
- `mem.advice`: remediation instructions when `mem.fit` is `"failed"` (naming the rerun widths and
  suggested `--repeat` for retryable failures, directing you to bench the unwrapped inner command
  for `nested_clamp`, and listing per-width reasons), or `null` otherwise.

## Agent guidance

`nicely agent install codex` adds a marked block to the active user-level `AGENTS.md` or
`AGENTS.override.md` under `CODEX_HOME` (default `~/.codex`).
`nicely agent install claude` adds it to `rules/nicely-agent-guidance.md` under
`CLAUDE_CONFIG_DIR` (default `~/.claude`). Each command preserves other instructions.
Run it again to refresh the block after an upgrade. To remove the guidance, remove the
block between the two Nicely markers.

Installing the guidance leaves your Nicely governing configuration alone. It applies to new
sessions that load user instructions from the selected location. If you manage those files through
dotfiles, add the guidance to their source so your next apply retains it. For any agent,
`nicely agent print` prints the same [one-off command guidance](agent-guidance.md) for you to
copy into its prompt, without writing any files.

## Diagnostics and offline tools

| Command | Purpose |
|---|---|
| `nicely sample [SECS]` | Sample competing outside CPU cores once per second for `SECS` seconds (default `30`), printing `competing_cores`, `busy_cores`, `yielding_cores`, `psi_some10`, and final `median`, `p90`, `max`. Run while idle to choose `--baseline`. |
| `nicely replay PATH [--events] [--charge-rule whole\|peak]` | Replay a per-instance `inputs-*.jsonl` trace deterministically through the pure engine, or pass `--events` to replay a historical `events-*.jsonl` file approximately (`--charge-rule` applies with `--events`). Prints a JSON `ReplayReport`. See [Telemetry, Replay & OpenTelemetry](analysis.md#offline-replay). |
| `nicely report [--tasks] [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--top N] [--all] [--min-runs N] [--key GLOB] [--verbose] [--json\|--csv]` | Fold one or more `events-*.jsonl` files offline into per-minute utilisation summaries, or pass `--tasks` for a per-key sizing and tuning report over the last 7 days. See [`nicely report`](#nicely-report). |
| `nicely cpu ROOT_PID...` | Every 5 s, print `busy ours outside` CPU core rates for one or more root PIDs until their trees stop reporting CPU time. |
| `nicely bench --key K [flags] -- CMD...` | Sweep task widths, bisect the scaling knee, fit fixed + per-worker memory, and print a JSON sizing report. See [Sizing tasks: `nicely bench`](#sizing-tasks-nicely-bench). |
| `nicely --version` | Print `nicely X.Y.Z` (for example `nicely 0.9.4`). |

### `nicely report`

```sh
nicely report [PATH...] [--since ISO] [--until ISO] [--host LABEL] [--json|--csv]
nicely report --tasks [PATH...] [--since ISO] [--until ISO] [--host LABEL]
              [--top N] [--all] [--min-runs N] [--key GLOB] [--verbose] [--json]
```

Offline fold over one or more `events-*.jsonl` logs (no running server needed). When `PATH...` is
omitted, `nicely report` folds all `events-*.jsonl` files found in `$XDG_STATE_HOME/nicely/`
(default `~/.local/state/nicely/`), or in system mode in the server's state directory (see
[Files and directories](#files-and-directories)).

| Flag | Default | Meaning |
|---|---|---|
| `--tasks` | off | Switch to the per-key task sizing and tuning report (conflicts with `--csv`). |
| `--since ISO` | unbounded (`last 7d` with `--tasks`) | Include records at or after this ISO-8601 UTC timestamp (inclusive; e.g. `2026-12-08T16:37:00Z`). |
| `--until ISO` | unbounded | Include records before this ISO-8601 UTC timestamp (exclusive). |
| `--host LABEL` | local hostname | Label shown in the human report header and JSON `host` field. |
| `--top N` | `10` | Maximum rows per section in `--tasks` mode (ignored when `--all` is set; requires `--tasks`). |
| `--all` | off | Show every matching row in `--tasks` mode, including held keys with low queued impact (requires `--tasks`). |
| `--min-runs N` | `3` | Minimum clean runs (or solo measured windows for `--unmeasured` stand-ins) required before judging a key (requires `--tasks`). |
| `--key GLOB` | all keys | Filter `--tasks` analysis to task keys matching `GLOB` (`*` and `?` wildcards; requires `--tasks`). |
| `--verbose` | off | Show internal ranking scores (`score`, queued machine-hours `q_mh`, total runtime machine-hours `all_mh`), materiality gate labels (`under-mem`, `over-mem`, `over-cpu`, `throttled`, `hold`), `daemon_shared` concurrency counts (`dsh=1` solo vs `dsh>1` shared), `daemon_cgroups` coverage, and page-cache caveats (requires `--tasks`). |
| `--json` | off | Emit the structured JSON report (`"schema": 1`) to stdout. Mutually exclusive with `--csv`. |
| `--csv` | off | Emit the per-minute CSV series (`minute_utc,queued,running,ntasks,cpu_granted,cpu_ours,cpu_busy,cpu_runmean,mem_booked,mem_inslice,mem_real,mem_avail_mb,daemon_mem_mb,cause`) to stdout. Mutually exclusive with `--json` and `--tasks`. |
| `-h`, `--help` | — | Print help and exit `0`. |

**Per-task sizing report (`--tasks`):**

- **Default window:** when neither `--since` nor `--until` is given, `--tasks` defaults to the last
  7 days relative to the latest event timestamp in the log (plain `nicely report` keeps its full-log
  default). Nested tasks (`"parent"` set) and unrun tasks (`ran: false`) are excluded.
- **Evidence rules:** clean runs require `exit == 0`, `!oom`, and `duration_ms >= 400`. Memory
  evidence excludes runs overlapping a `mem_backstop` sample. CPU evidence requires clean runs of at
  least 5 s with no overlapping outside-load sample (`cores_outside > max(1, cpus_nominal / 8)`).
  Targets are `ceil256(max_obs * 1.25)` for memory and `ceil(p90(peak_mc / 1000) * 1.25)` for cores.
- **`--unmeasured` stand-ins:** only clean solo windows (`daemon_shared == 1` with
  `daemon_anon_peak_mb`) recorded while the active server's `daemon_cgroups` covers BuildKit
  `app.slice` or non-default globs count as memory measurements; shared windows (`daemon_shared > 1`)
  and CLI `peak_mb` are never used to cut stand-in bookings. Stand-ins without `--min-runs` valid
  solo windows stay in **Cannot judge yet (measure these next)**.
- **Output sections (each omitted when empty):** **Worth tuning** (ranked with unresolved OOM kills
  first, then by machine-hour impact; appends plain cautions for in-window memory kills and in-window
  booking changes), **Slowed by too few CPUs** (tasks pinned at `cpus_max` with median utilisation
  `>= 90%` and `throttled_usec / (duration_ms * 1000) >= 0.1`, matching `nicely bench` and
  `--probe-json`), and **Cannot judge yet (measure these
  next)** (thin-history and unmeasured stand-in keys ordered by memory booked while queued).
  History-sized keys whose `peak_mb` exceeds their booking without a non-reclaimable slice metric are
  recorded as page-cache/history-lag caveats (`--verbose` / `--json`) rather than ranked as
  under-booked.

**Metrics and historical fallback:**

- Per-minute buckets average `sample` fields over each UTC minute (`queued>0` if any sample in that
  minute had `queued > 0`; `any running` if mean `running > 0` or any non-nested `task` overlapped
  the minute). Nested tasks (`"parent"` set) are excluded so they are not double-counted against
  their parent's grant.
- **In-slice and real memory:** when `sample` records carry measured `mem_ours_nonreclaimable_mb`
  (emitted on Linux when the memory controller is delegated, `0` when idle; falling back to
  optional `mem_ours_mb` when present) or `daemon_anon_mb` (emitted on Linux when a daemon cgroup is
  readable; falling back to optional `daemon_mem_mb` when present), `nicely report` uses them;
  when both in-slice fields are absent, in-slice memory falls back to the sum of overlapping tasks'
  `peak_mb` (an upper bound, marked `"memory_source": "peak_sum_fallback"` in `--json`).
- **Unreadable lines:** malformed or truncated JSON lines (for example after a crash) are skipped
  rather than aborting the report; a nonzero count is reported on stderr and in `--json`
  (`"skipped_lines"`).
- **Summary output:** opens with a 4-line **scheduler scorecard** computed at 10-second sample
  resolution (using `C_eff = min(mem_phys_mb, mem_ceiling_mb)` from `server_start` / `sample`,
  falling back to `mem_budget_mb` with an explicit note when neither cap is recorded, with a 20%
  safety buffer `R_safe = 0.20 * C_eff` and safe usable band `C_usable = 0.80 * C_eff`):
  1. **Packing (Busy while waiting):** unweighted mean of `DRU(s) = max(U_cpu(s), U_mem(s))` over
     queued 10 s samples (`queued > 0`), where `U_cpu = min(cores_busy / cpus_nominal, 1)` and
     `U_mem = clamp((C_eff - mem_avail_mb) / C_usable, 0, 1)` (no queue-depth weighting, no
     `peak-sum`, and `booked / budget` kept as a separate diagnostic), alongside active-time mean
     (`running > 0 || queued > 0`) and `ours + outside` CPU breakdown. Marked `uncontested` when
     queued duration is `< 60 s` (`< 6` samples), and annotated `[INVALID — UNSAFE]` if Safety fails.
  2. **Safety (hard pass/fail gate):** tracks top-level `ooms`, true `backstop` minutes
     (`mem_backstop && mem_avail < R_safe`), `scarcity` minutes (`mem_avail < R_safe`),
     `min_mem_avail_mb`, `queued_p10_mem_avail_mb`, and queued `cpu_psi_spike_min`
     (`psi_cpu_pct >= 20%`). Fails (`UNSAFE`) if `ooms > 0`, `backstop_min > 0`, or
     `scarcity_min >= 1.0`.
  3. **Queue Wait & Starvation:** top-level tasks only (`parent` absent) — total waited
     task-minutes (`sum(wait_ms) / 60_000`), wait share (`sum(wait) / sum(wait + duration)`),
     waited/total count, overall `p50 / p95 / max`, small vs large memory booking p95 (`<= 1 GiB`
     vs `> 1 GiB`) when both buckets have tasks, and per-class p95 when `> 1` class is present.
  4. **Why Tasks Waited & Capacity Takeaway:** classifies top-level waited task-minutes into four
     buckets by matching each task's wait span `[arrival_ms, start_ms]` to overlapping 10 s samples
     and splitting by `wait_by[cause] / sum(wait_by)`: **(a) hardware RAM**, **(b) RAM
     bookings/budget**, **(c) hardware CPU**, and **(d) scheduler/feedback friction**. Legacy
     false-alarm `backstop` waits at `mem_avail >= R_safe` land in `(d)`. For `mem` and
     `container_mem` waits, available headroom `max(0, mem_avail - R_safe)` is compared against the
     task's estimated real memory footprint `need_real` (booked memory for unmeasured stand-ins and
     unmeasured container tasks; `peak_mb` otherwise). A neutral **Capacity** takeaway follows,
     symmetrically surfacing hardware RAM limits (distinguishing cgroup ceiling vs physical RAM, and
     always triggered when the memory safety gate fails), hardware CPU limits, RAM bookings/budget
     holds, or no hardware limit hit.
  Below the scorecard, `nicely report` prints the existing per-minute p10/median/p90 tables for
  `queue>0` and `any running` minutes (`cpu_granted`, `cpu_ours`, `cpu_busy`, `cpu_runmean`,
  `mem_booked`, `mem_inslice`, `mem_real`, plus `mem_avail` GiB and sampled `daemon mem` GiB),
  queue wait-cause share over queued task-minutes, the share of queued minutes with both
  `cpu_busy < 0.75` and `mem_real < 0.75`, and the ten worst UTC hours ranked by
  `sum(queued * min(1 - cpu_busy, 1 - mem_real))`.
- **Server starts:** `server_start` records in the window are counted by `args_source`
  (`unknown` for servers older than 0.10.0), printed as one `server starts by args source` line
  and in `--json` as `"server_starts"`.
- **JSON fields (`--json`, `schema: 1`):** includes additive `scorecard` (`sample_resolution_s`,
  `packing`, `safety`, `wait`, `waited_on`, and structured `capacity` fields including `verdict`).

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success (or wrapped command exited `0`). |
| `1` | `nicely ensure` could not start a server (or, supervised, found none), `nicely top --once` could not reach a server, `nicely report` could not open or read an event log, or `nicely bench` saw a failed run, missing events, or an unfittable ranged memory fit. |
| `2` | `nicely top` was run without a terminal (without `--once`), or received an unknown argument or invalid `--once` size. |
| `64` | Invalid CLI usage or bad flag values (no command was run). |
| `69` | Host has a hard memory ceiling (Linux cgroup `memory.max` above a per-user server; never in system mode) smaller than the task's lowest-width booking (`EX_UNAVAILABLE`); running alone would OOM-kill for certain. |
| `70` | Cannot reach server (`nicely status`/`run`), server refused the request (including a `nicely run` older than `0.11.0`), socket path exceeded OS `sun_path`/`NAME_MAX` limit, or verified binary handoff failed. |
| `75` | `nicely serve` found another server already holding `<sock>.lock` (with `--supervised`: one it could not take over). |
| `76` | Running server is too old for a flag in this request and cannot safely be waited on or replaced (supervised server, pre-`0.2.0` server without `SHUTDOWN_IF_IDLE`, or self-deadlocking nested call), or `nicely top --once` saw a protocol mismatch. |
| `127` | Wrapped command could not be executed or spawned. |
| `128 + sig` | Command terminated by signal `sig` (memory cap kills exit `137` if the command returned `0`, otherwise preserve its nonzero exit code; stopped-child teardowns exit `128 + stop_sig`: `149` `SIGTTIN`, `150` `SIGTTOU`, `147`/`145` `SIGSTOP`, `148`/`146` `SIGTSTP`). |

## Environment variables

| Variable | Read by | Meaning |
|---|---|---|
| `NICELY` | Wrapper, `status` | `1` turns governing on; any other value turns it off; unset defers to `config.toml`. |
| `NICELY_SERVE_ARGS` | Wrapper (autostart), `ensure` | Whitespace-separated fallback arguments for an auto-started `nicely serve` when `serve` is absent from `config.toml`. Ignored (with one stderr warning per server start when different after whitespace splitting) if `config.toml` sets `serve =`. |
| `NICELY_ALONE_GRACE_S` | Server | Seconds an oversize job waits non-blocking before draining the machine to run alone (default `600`; overridden by `--alone-grace`, overrides `alone_grace_s` in `config.toml`; an invalid value exits `64`). |
| `NICELY_SUPERVISED` | Wrapper, `ensure` | `1`: a supervisor runs the server, so never start or retire one; any other value: not supervised; unset defers to `supervised` in `config.toml`. Ignored in system mode. |
| `NICELY_CLASS` | Wrapper | Default priority class when `--class` is omitted (`interactive`, `gate`, or `background`). |
| `NICELY_LABEL` | Wrapper | Run label shown in `top`/`status` and event records (default: current git branch, else repo/cwd basename). |
| `NICELY_GROUP` | Wrapper | Run group ID for `--sched group` (default: nearest `moon` ancestor PID, else wrapper PID). Exported to `CMD`. |
| `NICELY_SOCK` | All commands | Unix socket path (default: `$XDG_RUNTIME_DIR/nicely-<uid>/nicely.sock`, falling back to `$TMPDIR` then `/tmp`). Ignored in system mode, where `/etc/nicely/config.toml` names the socket. |
| `NICELY_CGROUP` | Wrapper, `ensure` (Linux) | Set to `0` to disable systemd user scopes for tasks (falls back to the watchdog) and for auto-started servers. Without it, a task that can't get a scope (no `systemd-run` on `PATH`, or no user bus at `/run/user/<uid>/bus`) still asks the server and runs at its grant, and prints one warning saying why; with `NICELY_CGROUP=0` it does so without the warning. Either way the task is marked `unscoped` in `nicely status --json`, counted in `/v1/status` `running_unscoped`, and recorded with `unscoped: true` in its `task` event. |
| `NICELY_CPU_LIMIT` | Wrapper (Linux) | Set to `none` to omit `CPUQuota` on task slices (relying on worker counts alone). |
| `NICELY_CONTAINER_ARGS` | Exported to `CMD` | Docker flags for the task's containers, for unquoted `docker run $NICELY_CONTAINER_ARGS ...`. See "Docker and other daemons". |
| `NICELY_TASK_ID` | Wrapper (nested), exported to `CMD` | The task's ID, as in `--label=nicely.task=<id>` (see `NICELY_CONTAINER_ARGS` above); inherited by nested tasks, unset when ungoverned. |
| `NICELY_TAGS` | Wrapper | Opaque `k1=v1,k2=v2` pairs recorded as `tags` on the task's `task` event (e.g. CI job ID, PR number, workflow). Keys are unique, 1–32 of `[a-z0-9_.-]`; values are 0–128 printable ASCII without a comma; at most 16 pairs and 1 KiB in all. Invalid input prints one warning on stderr and records no tags; the task runs as usual. Left in `CMD`'s environment, so nested tasks record the same tags. Local only: nothing schedules, sizes or learns from tags. |
| `NICELY_CGROUP_PARENT` | Exported to `CMD` (Linux) | The task's systemd slice (`nicely_<pid>.slice`) for `docker run` / `docker create` containers and API callers (`HostConfig.CgroupParent`); ignored by embedded BuildKit (`docker build --cgroup-parent`), whose `RUN` steps stay outside the slice. Prefer `NICELY_CONTAINER_ARGS` in shell scripts. See "Docker and other daemons". |
| `NICELY_WAIT_EVERY` | Wrapper | Seconds between stderr "waiting" updates while queued (default `15`). |
| `NICELY_VERBOSE` | Wrapper, `run` | When set, prints the granted CPUs/memory or lease grant details to stderr. |
| `NICELY_PROBE` | Wrapper | Set to `0` to silence the one-run advisory sizing probe on stderr completely (including for `--provisional`, `--probe-json`, and `NICELY_PROBE_JSON=1`). |
| `NICELY_PROBE_JSON` | Wrapper | Set to `1` to emit the one-run advisory sizing probe on stderr as a single compact JSON line instead of text (equivalent to `--probe-json`). |
| `NICELY_LOG` | Server | Optional file path where the server also appends live debug events (`want`, `grant`, `grant_end`, `oom`, `resize`, `state`). |
| `NICELY_OTEL_TRACES_FILE` | Server | Opt-in path (`0600`) for writing OTLP-JSON lines for `engine.step` and `runtime.effect` spans. |
| `NICELY_HANDOFF` | Wrapper, `run`, `status`, `top` | Internal marker set during binary handoff to the version of the server handed off to. A handed-off wrapper or `run` hands off again only if that server has since been replaced by another version; a handed-off `status` or `top` never hands off again. Stripped before running `CMD`. |
| `NICELY_REQUEUE` | Wrapper | Internal: the original arrival (epoch ms) a queued wrapper passes on when it hands off to a replacement server's binary, so the handed-off wrapper re-asks with `arrived_ms=` and keeps its place in the queue; stripped before running `CMD`. |
| `NICELY_NO_JOB_CONTROL` | Wrapper | Internal marker set during macOS verified binary handoff when the outer wrapper lacks a job-control parent (for example, a session-leader PTY), so the handed-off wrapper does not mistake the outer handoff process for a job-control shell and deadlock on `raise(SIGSTOP)` (instead tearing down stopped children); stripped before running `CMD`. |
| `NICELY_SERVE_ARGS_SOURCE` | Wrapper (autostart), `ensure`, `serve` | Internal marker naming where an auto-started server got its arguments (`config`, `env_fallback`, or `built_in`); set only in the server's environment. |
| `NICELY_PARENT`, `NICELY_PARENT_START` | Wrapper, `run` | Exported by a governed wrapper to `CMD` so nested wrappers and `nicely run` subdivide the parent's grant safely. |
| `NICELY_CPUS`, `NICELY_WORKERS`, `NICELY_MEM_MB`, `NICELY_GRANTED` | Exported to `CMD` | Granted resources exported to child processes (`NICELY_GRANTED` is set by `nicely run`). |
| `T3CODE_THREAD_ID` | Wrapper | If set, recorded with the task and run in `top`, `status --json`, and local `events-*.jsonl` (never shipped by the OTel recipe). |

## Files and directories

| Location | Contents |
|---|---|
| `$XDG_CONFIG_HOME/nicely/config.toml` | Per-user `govern`, `serve`, `supervised`, `alone_grace_s`, and Linux `daemon_cgroups` defaults (default `~/.config/nicely/config.toml`). |
| `$XDG_STATE_HOME/nicely/mem/` | Per-task rolling history (last 10 runs per task key; default base `~/.local/state/nicely/`). |
| `$XDG_STATE_HOME/nicely/events-YYYY-MM.jsonl` | Monthly UTC append-only event record (`server_start`, `run_start`, `run_finish`, `task`, `sample`). |
| `$XDG_STATE_HOME/nicely/inputs-YYYY-MM-DD-<instance>-<seq>.jsonl` | Checkpointed `0600` input segment for independent `nicely replay` (pruned after 14 days). |
| `$XDG_STATE_HOME/nicely/serve.log` | Stderr output of an auto-started server. |
| `$XDG_STATE_HOME/nicely/server.json` | Legacy server identity file kept updated for older clients by a per-user server; removed on clean server exit. |
| `$XDG_STATE_HOME/nicely/autostart-fail-*.marker` | Short-lived (15 s TTL) autostart failure markers preventing repeated probe delays under concurrent wrappers. |
| `$XDG_RUNTIME_DIR/nicely-<uid>/` (`0700`) | Runtime socket `nicely.sock`, authoritative per-socket identity `nicely.sock.identity.json`, lock files (`nicely.lock`, `nicely.start`), nested wrapper sockets (`n<pid>.sock`), and the jobserver FIFOs each `nicely run` makes (`r<pid>.fifo`, in system mode too). Falls back to `$TMPDIR/nicely-<uid>/` or `/tmp/nicely-<uid>/`. |
| `$STATE_DIRECTORY`, else `/var/lib/nicely/` (`0750`, files `0640`) | System mode: the server's `events-YYYY-MM.jsonl` (deleted after 90 days) and `inputs-*.jsonl`, in place of `$XDG_STATE_HOME/nicely/`. Clients look in `/var/lib/nicely/`. |
| The socket's directory (`0750`) | System mode: the socket, its identity and its lock, where `/etc/nicely/config.toml` puts the socket. |

For optional telemetry-only history tokens and all local-only `task` event fields, see
[Memory learning](how-it-works.md#memory-learning) and
[`task` event fields](analysis.md#task-one-per-task-when-it-ends).
