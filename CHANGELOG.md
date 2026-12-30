# Changelog

Release notes for each version are on the [GitHub releases page](https://github.com/supertest-ai/nicely/releases).
This file collects what the next release changes, so its notes are complete when it is tagged.

## 0.12.2

### Changes

- **On Linux, a top-level `nicely run` command runs in its own systemd slice, as tasks do.** A
  memory limit on the caller's cgroup no longer throttles work that nicely admitted against the
  host's budget. The slice has no CPU or memory limit of its own. Inside a running task or another
  `nicely run`, the command stays in the scope it is already in.
  - Anything the command leaves running is killed when it exits or when `nicely run` dies. A build
    daemon first started from a `nicely run` (Gradle, Bazel, sccache) therefore starts cold next time.
  - The command can't reach the user's D-Bus session bus.
  - `NICELY_CGROUP=0` keeps the old placement for one command. See
    [Jobserver leases](docs/reference.md#jobserver-leases-nicely-run).
  - `nicely run` hands off to the running server's binary, so the server must be 0.12.2 or newer.

### Fixes

- **A stopping server unlocks its lock files explicitly.** A child it was starting at that moment
  could keep the server lock held briefly, so the next server found it taken.
- **On Linux, the server always finds the process group a client reports.** It could miss a live
  child while another thread of the client was exiting. A client in its own pid namespace can still
  hit this.

## 0.12.1

### Features

- **Task events and `nicely status --json` task entries record the `--share` a task joined as
  `share_name`,** so share membership can be audited from events alone. It is omitted when the
  task joined none, including a name the server wasn't started with. The existing `share` field,
  the CPU share a grant was sized by, is unchanged.

### Fixes

- **A nested wrapper given `--share` now says on stderr that it ignores it.** A nested task runs
  inside its parent's grant and never queues on the server, so the share's cap never held it; it
  did so silently before. Put `--share` on the outermost `nicely`.
- **`nicely status | head -1` no longer panics with "failed printing to stdout: Broken pipe".**
  Status ends quietly when the reader goes, as `cat` does.

## 0.12.0

### Features

- [`--docker`](docs/containers.md#measuring-running-containers) measures labelled
  running containers through the local Engine and Linux cgroups. Their CPU and memory
  inform future task bookings. Their `task` events add `docker`, the learned booking
  (`container_mem_learned_mb`, `container_mem_learned_per_worker_mb`) and the labelled peak
  (`docker_peak_mb`); existing fields keep their meaning.
- **`nicely replay-export --out DIR` copies finished input segments without private text,** for
  scheduler analysis off the host. It keeps what the scheduler decides from, pseudonymises run
  groups and uids with a host key, drops commands, paths and labels, and writes a segment only if replaying
  it makes the original's decisions. See [Exporting input segments](docs/replay-export.md).
- **`nicely serve --share NAME:MEM:MAX` gives work nicely can't measure per task one standing
  booking and a concurrency cap.** Tasks join with `--share NAME`. `MEM` comes off the memory
  budget once, each member books only its own cost, and at most `MAX` members run at once. Further
  members wait with reason `share` without holding up other work. For Docker image builds, whose
  embedded BuildKit runs outside the task's slice, this replaces booking each build's peak
  ([ADR 0005](docs/adr/0005-standing-share-bookings.md)). A server without `--share` is unchanged.
  A wrapper using `--share` needs a server of this release or newer.
- **Machine samples and status report optional host swap telemetry on Linux and macOS.**
  Each `sample` event record, `nicely status --json` snapshot (`schema` bumped from `4` to `5`),
  and `GET /v1/status` response now carries optional numeric `swap_used_bytes`,
  `swap_in_bytes_per_sec`, and `swap_out_bytes_per_sec`.
  - The first sample reports `swap_used_bytes` when available while omitting
    `swap_in_bytes_per_sec` and `swap_out_bytes_per_sec` until a second sample exists.
    Unavailable counters or counter resets also omit the affected fields rather than emitting
    zero.
  - Swap telemetry does not alter memory pressure backstops, pool sizing, scheduling, or replay
    of legacy logs.
- `nicely serve --refuse-oversize-vm` makes a task whose minimum container booking can
  never fit the Docker VM exit 69 at once. Without it, such a task still waits and runs
  alone.

## 0.11.2

### Features

- **`nicely retire --when-idle` moves a supervised server to a new binary without losing a grant.**
  The server answers at once and keeps governing. It leaves at the first moment it is idle, as
  `SHUTDOWN_IF_IDLE` means idle: nothing granted or waiting, and no client connected but watchers.
  It leaves on the event that makes it idle (the last grant returned, the last client gone), not on
  a timer. A supervisor (`Restart=always`, `KeepAlive`) then starts the binary installed since.
  Before, an upgrade meant restarting the unit, which dropped the grants of running tasks.
  - Work keeps arriving while a retire is pending, and it is admitted. A server that is never idle
    therefore never leaves. It keeps governing correctly on the old binary meanwhile.
  - `nicely status` shows `retire_requested_ms=` while a retire is pending. `nicely status --json`,
    `/v1/status` and each `sample` event carry `retire_requested_ms` then too.
  - Against a server older than this release, `nicely retire --when-idle` exits `76` and changes
    nothing. With no server running, it exits `0`.

## 0.11.1

### Features

- **`nicely run --mem SIZE --mem-per-worker SIZE` books a lease's memory.** A lease holding `n`
  jobserver tokens books `mem + mem-per-worker × n` against the server's memory budget. The lease
  starts when its first token fits. The lease grows by a token only when that token's memory fits
  too. Leases face the same budget, available-memory and pressure checks as leaf tasks. A runner
  can scale its own workers inside one lease without pushing the host into swap.
  - A lease whose `mem + mem-per-worker` exceeds the server's memory budget can never fit. Such a
    lease exits `69`. A task over the memory ceiling exits `69` too.
  - A lease has no expected end. The memory a lease books therefore stays booked when the scheduler
    plans ahead. Work that fits now passes a task that waits on lease-held memory. The waiting
    task's reason names the lease's memory. That task can wait for the lease's whole life.
  - A top-level lease is a row in `nicely top`. The lease also appears in `nicely status --json`
    and in each `sample` event (`leases`).
  - A `nicely run --mem` or `--mem-per-worker` exits `76` against a server older than these flags.
    That includes an older server still running from the same path after an upgrade in place.
- **`nicely run` follows `NICELY` and `config.toml`, and starts the server, as task wrappers do.**
  Governing is on when `NICELY=1` is set or `config.toml` turns governing on. With governing off,
  `nicely run` runs `CMD` with no jobserver variables. A jobserver client then picks its own job
  count. Before, `nicely run` exited `70`. With governing on and no server listening, `nicely run`
  starts a server, or waits for a supervised one. A task moved from `nicely --cpus …` to
  `nicely run …` now works as the first task after login. That task also works on machines with
  Nicely turned off.
  - **Behaviour change:** a user with a server running but with governing off used to get a lease
    from `nicely run`. Now `CMD` runs with no jobserver. Nothing reports that change. Task wrappers
    already behave this way.
  - A `nicely run` inside a live task wrapper still uses that task's jobserver, whatever `NICELY`
    says.
  - Another process may start a server older than 0.11.1 before `nicely run` starts one. A
    `nicely run --mem` or `--mem-per-worker` then exits `76`. A task wrapper would wait for that
    server to go idle and replace that server. `nicely run` never retires a server.

### Known limits

- While a memory-limited lease is below its fair share, other leases stop at their fair share.
  The pool's spare CPUs can then sit idle until the memory-limited lease reaches its share or ends
  ([#283](https://github.com/supertest-ai/nicely/issues/283)). Don't move build-host tasks to
  `nicely run --mem` until #283 is fixed. Also open on #283: whether a lease holding memory under
  pressure can keep the queue behind the head blocked (`src/engine/schedule.rs:930`).
- Reclaim is still driven by CPU demand. A task waiting on memory a lease holds waits for that
  lease to shrink or end.
- A lease whose first token fits the budget but can't fit even with every task drained (memory used
  outside `nicely`, or held by other leases) waits without blocking the queue. It is not refused.
- A nested lease that outlives its parent books no memory, so the budget under-counts while it
  runs.
- `sample` events are 10 s apart, so a lease shorter than that may not appear in the events log.

### Changes

- **`nicely status --json` is `schema` 4.** The new `leases` field is the only change. A reader
  that pins `schema` to 3 must accept 4.
- **`mem_reserved_mb` now includes lease bookings,** in `nicely status --json`, `/v1/status` and
  the events log. On a host running `nicely run --mem` leases it is higher than under 0.11.0 for
  the same tasks.
- **An autostarted server gets an allowlisted environment (#275).** It keeps only `PATH`, `HOME`,
  `USER`, `LOGNAME`, `TMPDIR`, `LANG`, `TZ`, every `LC_*`, `XDG_*` and `NICELY_*` variable, and the
  docker CLI's connection settings by name (`DOCKER_HOST`, `DOCKER_CONTEXT`, `DOCKER_CONFIG`,
  `DOCKER_CERT_PATH`, `DOCKER_TLS_VERIFY`, `DOCKER_API_VERSION`). The starting session's tokens and
  `SSH_AUTH_SOCK` no longer reach a server that outlives that session. Proxy variables are dropped
  too, because they can carry a user and password. A server that reaches docker through `ssh://`
  or a proxy can't read docker's memory, so its container budget falls back as it does with no
  docker. A server run by systemd is unchanged.

## 0.11.0

### Breaking changes

- **`nicely run` older than 0.11.0 is refused (#197, #214, #232).** A `nicely run` now hands off to
  the server's binary and sends its protocol and its own jobserver FIFO. A server refuses a `REQ`
  from an older `nicely run` with exit `70` and names the minimum version.
- **`--provisional`, `--probe-json` and the one-run sizing probe are removed (#247).** A line that
  passes either exits `64`.
- **System mode is removed (#250).** `/etc/nicely/config.toml`, one host-wide server run by a system
  service, the group-shared runtime directory and its socket modes are gone. Per-user servers are
  unchanged.
- **The OpenTelemetry recipe and span export are removed (#253).** `docs/otel`, the Collector check
  and `NICELY_OTEL_TRACES_FILE` are gone. The events log they read is unchanged.
- **`nicely agent install codex|claude` is removed.** Use `nicely agent print` and add its output to
  the agent's instructions, or the `configuring-tasks` skill. `nicely agent print` stays.
- **`nicely cpu` is removed.**
- **`nicely sample` and `nicely serve --baseline` are removed.** An unset `--baseline` was `0`, which
  is what every server now uses. For a machine whose steady outside load you want the pool to
  ignore, use `--no-feedback`.
- **Wrappers and clients older than 0.6.0 are no longer recognised.** A `nicely run` whose
  `NICELY_PARENT` comes without `NICELY_PARENT_START` is not treated as nested; it says so and asks
  the server. The per-user `$XDG_STATE_HOME/nicely/server.json` is no longer written or read; the
  server's identity is `<sock>.identity.json`.
- A server started with `--baseline` in its args exits `64` after upgrading (wrappers then run
  ungoverned until the flag is removed from the args).
- **A build of the default branch calls itself 0.11.0 (#226).** It ranks above released 0.10.x, so
  against a 0.10.x server it retires and replaces it instead of handing off, autostart picks it,
  and a released 0.10.x wrapper treats its server as newer. Run such a build only with its own
  state directory and socket, or it replaces the machine's server.
- A removed command or flag exits `64` and prints the usage, rather than running or being ignored.

### Fixes

- **A wrapper arriving while a server stops on a signal no longer runs ungoverned (#259).** Since
  0.2.0, a server stopped by `SIGTERM`, `SIGINT` or `SIGHUP` removed its socket before freeing
  `<sock>.lock`. The replacement a wrapper started then found the lock held and exited, and the
  wrapper ran its command ungoverned after 30 s. A stopping server now waits for `<sock>.start` first,
  as an idle exit does.
