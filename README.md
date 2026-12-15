# nicely

A per-user CPU and memory governor for parallel test and build tasks.

Put `nicely` in front of a heavy command. It asks a shared per-user server for CPUs and memory,
waits its turn when the machine is busy, fills the grant into the command line, enforces the limit,
and returns the grant when the command exits:

```sh
nicely --cpus 1..6 -- playwright test --workers={cpus}
```

## Why nicely?

When several people or coding agents share one development machine, every heavy tool sizes itself as
if it owned the box:

- Playwright takes half the cores;
- Vitest takes all but one;
- `pytest -n auto` takes all of them;
- bundlers and compilers grab every core they see.

Run three full checks at once and the machine thrashes, hits memory limits, and OOM-kills tests that
then look flaky. Lowering every tool's worker count by hand wastes cores when only one check is
running; serializing everything is safe but slow.

`nicely` decides each task's worker count at the moment it starts, based on what the whole machine
is doing right now and what recent runs of that task actually used.

## Install

With [mise](https://mise.jdx.dev):

```sh
mise use github:supertest-ai/nicely
```

Or download a prebuilt binary from the [releases](https://github.com/supertest-ai/nicely/releases)
(macOS arm64/x86_64 and Linux x86_64), or build from source:

```sh
cargo install --git https://github.com/supertest-ai/nicely
```

## Quickstart

`nicely` is **off by default**, so a repository can commit `nicely` lines in its task definitions
without changing behavior on machines that have not opted in.

### 1. Try it with governing off

With `NICELY=0` (or with governing left off), `nicely` replaces itself directly with your command
(`execv`) at the top of `--cpus`, capped at the CPUs available to the process (open-ended ranges
like `--cpus 1..` or `--cpus 1..all` use all available CPUs as their ceiling; `--off-cpus N` sets
that width instead, for hosts such as CI that nicely doesn't govern). It contacts no
server, writes no history, and preserves the command's PID, signals, and exit code:

```sh
NICELY=0 nicely --cpus 1..4 -- echo "workers={cpus}"
```

On a machine with at least 4 CPUs, this prints:

```text
workers=4
```

### 2. Turn governing on for your machine

Create `~/.config/nicely/config.toml` (or `$XDG_CONFIG_HOME/nicely/config.toml`, on macOS too):

```toml
govern = true
serve = "--idle-exit 0"
```

- `govern = true` opts every wrapper on this machine into governing, even in agent shells that do
  not load project `.env` or `mise` files.
- `serve` sets host-owned flags passed when a wrapper or `nicely ensure` auto-starts the server
  (built-in defaults are `--sched group --feedback --idle-exit 600`, so `serve` is only needed
  when you want different flags such as `--idle-exit 0` or `--status-http`).
- `NICELY=1` forces governing on and any other value such as `NICELY=0` forces it off, overriding
  `govern`. By contrast, server flags belong to the host: `config.toml`'s `serve` beats
  `NICELY_SERVE_ARGS` (which is only a fallback when `serve` is absent, printing one stderr
  warning per server start when both are set and differ).

### 3. Run a governed command

No service installation is required: the first governed wrapper starts the server automatically in
the background and connects to it.

```sh
nicely --cpus 1..4 --key demo:hello -- \
  sh -c 'echo "granted {cpus} CPUs (env NICELY_CPUS=$NICELY_CPUS)"'
```

Add `nicely` in front of heavy leaf tasks in your task runner (for example, `moon.yml`):

```yaml
tasks:
  e2e:
    command: nicely --cpus 1..6 -- playwright test --workers={cpus}
  test:
    command: nicely --cpus 1..8 -- vitest run --maxWorkers={cpus}
  build:
    command: nicely --cpus 1.. -- cargo build -j {cpus}
  typecheck:
    command: nicely --cpus 1 -- tsc --noEmit
  image:
    command: nicely --cpus 4 --mem 4G --unmeasured -- docker build -t app .
```

Memory is learned from history by default (including automatic base + per-worker fitting for ranged
tasks once clean runs span `≥ 2×` in width) without enabling a hard OOM kill cap; declare `--mem`
or `--mem-per-worker` only when you need a run-one floor or a hard cap (see
[Sizing Tasks](docs/sizing.md)).

`--unmeasured` marks daemon-only work whose real work runs outside `nicely`'s measurement, such as
`docker build` / BuildKit (or containers without `--container-mem*` whose work runs outside a Linux
slice). Such a task is granted the top of `--cpus` and its declared memory with no history applied,
and its runs never size measured runs (hard limits still apply to `CMD`; see
[Sizing Tasks](docs/sizing.md#floors-hard-caps-and---unmeasured)).

To adopt an existing repository's tasks (mise, Make, moon, `package.json`, or shell scripts) and
pick flags consistently, see the bundled agent skill
[skills/configuring-tasks](skills/configuring-tasks/SKILL.md).

## Sizing a task

For the full day-one-to-refinement sizing workflow — leaving memory undeclared by default, how
history and ranged auto-fit learn, when to declare memory, when to bench, and checking telemetry —
see [Sizing Tasks](docs/sizing.md).

When you need a verified `--mem` + `--mem-per-worker` split from run one, a measured CPU scaling
knee, or widths history has never seen, sweep widths with `nicely bench`:

```sh
nicely bench --key api:test --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
```

See [Sizing Tasks — When to run `nicely bench`](docs/sizing.md#4-when-to-run-nicely-bench-and-picking-cpu-knees)
for how to interpret results and container caveats, or
[`nicely bench`](docs/reference.md#sizing-tasks-nicely-bench) for flags and the JSON schema.

## Use Nicely with coding agents

On a machine where you've enabled governing, install the shared **Be nice** guidance for
the agent you use:

```sh
nicely agent install codex
nicely agent install claude
```

Start a new session after installing. For other agents, use `nicely agent print` and copy
the Markdown into their instructions. See the [agent commands](docs/reference.md#agent-guidance)
for installation paths and updates.

## See what is queued or running

Use these commands any time to inspect the shared pool, active runs, and queue:

| Command | Best for |
|---|---|
| `nicely top [--once [WxH]]` | Live terminal dashboard: CPU and memory bars, runs, running tasks (CPU now · peak / grant with the mean, memory now and peak vs grant, `[unm]` for `--unmeasured` stand-ins, elapsed vs expected), queue with blocking reasons and start estimates, and recent events. Use `↑`/`↓` (`k`/`j`) to select a task, `Enter` for details, `Esc` to close details or unzoom, `Tab`/`Shift-Tab` to move pane focus, `z` to zoom/restore the focused pane, `e` to cycle Events (`wide`/`narrow`/`hidden`), `1`–`4` to toggle panes (`0` to show all), `q` to quit. Pass `--once [WxH]` to render one plain-text frame and exit (`0` if the server answers, `1` if down; defaults to terminal size or `160x40`). Without `--once`, `nicely top` requires a terminal (exits `2` otherwise). |
| `nicely status --brief` | Compact multi-line summary of the machine, runs, running tasks, and queued tasks (easy to read or paste into an agent's context). |
| `nicely status` | One-line pool summary plus whether **this shell** governs and why (`NICELY=...`, `config.toml`, or `default`). |
| `nicely status --json` | Machine-readable snapshot (`schema: 3`) including `governing`, `cpus_used`, `cpus_outside`, `cpus_competing`, `mem_ceiling_cgroup`/`mem_ceiling_mb` (Linux when capped), `container_budget_mb`/`container_reserved_mb`/`container_vm_mem_mb` (macOS once a `--container-mem` task activates the Docker VM probe), `runs`, `running`, and `queue`. |

If a wrapped command waits in the queue for more than 15 seconds (configurable with
`NICELY_WAIT_EVERY`), the wrapper prints its position, blocking reason, and estimated start time to
stderr so a queued check never looks hung:

```text
nicely: waiting for 6 cpu / 2.7G: position 2, blocked by reservation for fix-login › web:e2e, expected start ≥1m40s
nicely: granted 6 cpu / 2.7G after 1m52s
```

## Running nicely supervised

Wrappers start the server on demand, and it exits after 10 idle minutes. To keep it up from boot and
after a crash (for example on a build server whose runners share one socket, or so
`--status-http`'s `GET /v1/status` always answers), have a supervisor own it.

**With a supervisor** (systemd, pitchfork, launchd), run `nicely serve --supervised` as a
long-running service, and tell wrappers about it in `~/.config/nicely/config.toml`:

```toml
govern = true
supervised = true   # NICELY_SUPERVISED=1 or 0, when set, wins
```

A supervised server never idle-exits and refuses a newer wrapper's request to retire. A newer
wrapper hands compatible requests off to the supervised server's binary instead. If a request uses a
flag the supervised server predates, the wrapper refuses to run it and exits
[`76`](docs/reference.md#exit-codes). With `supervised = true`, no wrapper and no
`nicely ensure` ever starts a server: a wrapper that finds none waits up to 30 s for the supervisor
to bring it back, then runs ungoverned. At start, `serve --supervised` takes over from an idle
server a wrapper or `nicely ensure` started; if that server is busy it exits 75, and the
supervisor's restart tries again. Upgrade or restart the unit only at an idle gap (or after
draining work): grants are not preserved across a restart, so restarting while heavy tasks are
running leaves the new server with an empty grant table and risks temporary memory over-admission
until those in-flight tasks finish. In-flight tasks still finish with their own exit code and write
their local history, but lose their completion record in `events-*.jsonl` because their socket to
the old server closed. A task still queued asks the replacement server (up to 3 times) and keeps
its place: it sends its original arrival, so the new server queues it ahead of tasks that arrived
after the restart, in the order the tasks first queued (see
[How nicely Works](docs/how-it-works.md#server-restarts)). It exits
[`70`](docs/reference.md#exit-codes) only if no replacement comes back in time or after more than 3
restarts.

Linux, as a systemd user unit (`~/.config/systemd/user/nicely.service`, then
`systemctl --user enable --now nicely.service`, and `loginctl enable-linger` so it runs without a
login session):

```ini
[Unit]
Description=nicely CPU and memory governor

[Service]
ExecStart=%h/.local/share/mise/shims/nicely serve --supervised
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
```

macOS: run the same command from a launchd agent (`~/Library/LaunchAgents/*.plist` with
`ProgramArguments` set to `nicely serve --supervised ...`, `RunAtLoad` and `KeepAlive` true), or as
a [pitchfork](https://pitchfork.jdx.dev) daemon (`run = "nicely serve --supervised ..."`,
`boot_start = true`). pitchfork's supervisor is booted out of launchd on any config change, taking
the server down with it until pitchfork starts it again; wrappers wait for it meanwhile.

**Without a supervisor that can own a process**, run [`nicely ensure`](docs/reference.md#nicely-ensure)
every minute instead, and leave `supervised` unset: it leaves a running server alone and otherwise
starts one as a wrapper would. Pair it with `--idle-exit 0` in `serve` so the server doesn't exit
between runs. It starts the server in its own session (and, on Linux, its own systemd user scope),
so a timer's oneshot unit or a cron job can run it.

macOS, with [pitchfork](https://pitchfork.jdx.dev) (`~/.config/pitchfork/config.toml`):

```toml
[daemons.nicely-ensure]
run = "nicely ensure"
cron = { schedule = "0 * * * * *", retrigger = "finish", immediate = true }
boot_start = true
```

Linux, with a systemd user timer (`~/.config/systemd/user/nicely-ensure.service` and
`nicely-ensure.timer`, then `systemctl --user enable --now nicely-ensure.timer`):

```ini
# nicely-ensure.service
[Unit]
Description=Keep the nicely server running

[Service]
Type=oneshot
ExecStart=%h/.local/share/mise/shims/nicely ensure
```

```ini
# nicely-ensure.timer
[Unit]
Description=Run nicely ensure every minute

[Timer]
OnBootSec=30s
OnUnitActiveSec=60s

[Install]
WantedBy=timers.target
```

A supervisor's `PATH` is usually minimal, so name `nicely` by its full path where it isn't on it
(the units above use mise's shim; use whatever `command -v nicely` prints).

## How jobs reach the shared governor

Every wrapped command first checks whether governing is on (`NICELY`, else `config.toml`, else off).
When governing is off, the wrapper `execv`s the command directly at its capped maximum width without
touching a socket or state file.

When governing is on:

1. **Top-level wrappers** connect to the per-user Unix socket (`$XDG_RUNTIME_DIR/nicely-<uid>/nicely.sock`).
   If another `nicely` binary already serves that socket, a newer wrapper retires an idle older
   server so a newer binary can take over; otherwise it hands compatible requests off to the
   server's executable. When a busy older server predates a flag in the request, the wrapper does
   not hand off: it waits for the older server to go idle and replaces it, or exits
   [`76`](docs/reference.md#exit-codes) when waiting is unsafe. If no server is running, the wrapper
   starts one automatically, unless a supervisor owns it (`supervised = true`).
2. **Nested wrappers** (a `nicely` command launched inside an already-governed task) talk to their
   parent wrapper's socket (`NICELY_PARENT`) and subdivide the parent's grant instead of waiting on
   the machine pool, so nesting cannot deadlock.
3. **Jobserver leases** (`nicely run -n N -- CMD`) share the same unified server queue and millicore
   pool when run at top level, handing off to the server's executable like a wrapper, or create a
   private jobserver FIFO inside a live governed task.
4. **Enforcement.** With a systemd user manager, each top-level Linux task runs in its own slice
   with `CPUQuota` and, for declared memory, `MemoryMax` with swap off. When the user manager is
   unavailable, the task still runs and prints a warning. The server marks the task `unscoped`
   in status and its event record. `NICELY_CGROUP=0` also runs unscoped and skips the warning. These
   tasks have no CPU cap. A 200 ms watchdog enforces the declared client memory cap
   (`max(⌊1.5·grant⌋, grant + 256)` MB), as on macOS. Scripts that start containers should pass
   `$NICELY_CONTAINER_ARGS` unquoted (`docker run $NICELY_CONTAINER_ARGS …`). The
   [reference](docs/reference.md) describes what it limits on each OS. If a wrapper dies
   unexpectedly, the server reclaims its grant when the socket closes and stops the task's process
   group (except when the task shares its caller's terminal foreground group). On Linux the
   server also kills everything in the task's slice immediately, and each wrapper stops its user's
   empty slices that no wrapper holds when it starts. See [how it works](docs/how-it-works.md#1-enforcement-and-crash-recovery). When
   the server itself runs under a Linux cgroup v2 `MemoryMax` (such as a user slice ceiling),
   `nicely` derives its default memory budget from that ceiling and caps available memory by the
   ceiling's non-reclaimable headroom. Tasks declaring `--container-mem` /
   `--container-mem-per-worker` book container memory on the host budget on Linux and against the
   Docker VM budget only on macOS (where the default host budget temporarily adjusts to
   `⌊0.75 × (host_RAM − V)⌋` while container tasks run), while history tracks client memory
   separately; see [Governing Containers](docs/containers.md).

```mermaid
flowchart LR
    cmd["Wrapped command (nicely flags -- CMD)"] --> optin{"Governing on?"}
    optin -- "No (off)" --> off["execv CMD at capped max CPUs"]
    optin -- "Yes (NICELY_PARENT set)" --> nested["Parent wrapper socket"]
    nested --> subdivide["Subdivide parent grant"]
    optin -- "Yes (top level)" --> server["Shared per-user server (nicely serve)"]
    lease["Jobserver lease (nicely run -n N -- CMD)"] --> server
    server --> grant["Grant CPUs + memory (enforced by scope or watchdog)"]
    grant --> history["Record peak memory, CPU, duration, and event log"]
```

## Documentation

| Guide | What you will find |
|---|---|
| [Sizing Tasks](docs/sizing.md) | Ordered workflow for task authors: day-one leaf wrapping and `--provisional`, letting history size tasks, when to declare memory, when to run `nicely bench`, picking CPU knees, refining from telemetry, and container/build caveats. |
| [CLI, Config & Environment Reference](docs/reference.md) | Opt-in precedence, task wrapper flags and placeholders, `nicely serve` flags and defaults, `nicely bench`/`top`/`status`/`run`/`sample`/`replay`, environment variables, and file layout. |
| [How nicely Works](docs/how-it-works.md) | Scheduling policies (`group`, `easy`, `fifo`), EASY backfilling, learned memory and CPU width caps, fractional peak charging (`v1_peak`), CPU/memory backstops, enforcement, the pure-step engine, known limits, and further reading. |
| [Governing Containers](docs/containers.md) | Client integration guide for container workloads: Linux task slices, `NICELY_CONTAINER_ARGS` and `NICELY_CGROUP_PARENT`, `--container-mem` / `--container-mem-per-worker`, macOS Docker VM budgets, platform enforcement, known gaps, and sizing. |
| [Container Governing: Design History and Trade-offs](docs/container-design-history.md) | Multi-release design history (`v0.8.8`–`v0.8.21`), client-reported experiments and BuildKit spikes, accepted trade-offs, planned fixes, and open proposals. |
| [Versions, Handoff & Troubleshooting](docs/troubleshooting.md) | Running multiple versions on one machine, verified binary handoff, autostart and idle upgrades, and diagnosing common issues (ungoverned runs, OOM kills, queue waits, server handoff errors). |
| [Telemetry, Replay & OpenTelemetry](docs/analysis.md) | Monthly `events-YYYY-MM.jsonl` field reference, DuckDB queries, deterministic offline replay (`nicely replay` and `--events`), OTLP-JSON engine span export, and the privacy-preserving OpenTelemetry Collector recipe. |
| [ADR 0001: Pure-step server engine](docs/adr/0001-pure-step-engine.md) | Historical architecture design record for the 0.6.0 engine rewrite and token-ownership model. |
| [Contributing](CONTRIBUTING.md) | Task syntax compatibility rule, cross-version invariants, and test workflow. |

## Compatibility and threat model

- **Task syntax compatibility.** The task-side syntax (`--cpus`, `--off-cpus`,
  `--mem-per-worker`, `--mem`, `--container-mem`, `--container-mem-per-worker`, `--class`, `--key`,
  `--unmeasured`, `--provisional`, `--probe-json`, `--`, and `{cpus}`, `{workers}`, `{mem}`) is
  not yet frozen: until a declared stabilisation point, a release may break a line when needed to
  get the API right (listed under **Breaking** in the release notes with the first enforcing
  version). After stabilisation, the syntax is additive-only. See
  [CONTRIBUTING.md](CONTRIBUTING.md#the-compatibility-rule).
- **Per-user threat model.** A per-user server governs one user's own tasks; it is not a security
  boundary against that user. Its safety focus is accident paths (killed wrappers, version
  mismatches, loaded machines, crashed servers) and isolating per-user runtime resources (the `0700`
  runtime directory for sockets and FIFOs, plus `0600` input traces and OTLP span files). Other
  state files under `$XDG_STATE_HOME/nicely/` (such as `events-*.jsonl` and `mem/`) inherit your
  umask; `chmod 700` that directory on multi-user hosts if you want task and branch labels private
  from other local users.
- **Host-wide threat model: cooperative colleagues.** A host-wide server (system mode,
  [ADR 0002](docs/adr/0002-host-wide-server.md)) is shared by developers who cooperate. It is a
  boundary between colleagues, not a hard security boundary.
  - Membership of the `nicely` group is the access list. The socket is `0660`, group `nicely`, and
    the host's configuration management owns the group; nicely keeps no allowlist of its own.
  - Each connection carries its kernel-verified uid (`SO_PEERCRED`). Through nicely, one user can
    never change, cancel or signal another user's task: only the task's own connection controls
    it.
  - `NICELY_GROUP` runs and nested leases are scoped by user. Two users who pick the same group
    name don't share a run, and a `nicely run` never borrows from another user's task or lease.
  - A `nicely run` makes its own jobserver FIFO (`0600`, in its own runtime directory) and passes
    the server only its descriptor. The server keeps it only if it is a FIFO owned by the caller,
    so it reaches no FIFO but the one each user handed it.
  - Any group member may read status and `WATCH`. Status shows every user's tasks and keys.
  - `SHUTDOWN_IF_IDLE` gets `SUPERVISED` in reply: no user can stop the shared server.
  - A user over-asking for their own resources is not defended against.

## Reviewing a change

Before a pull request merges, converge locally in branch mode, run the clean-checkout test suite,
and fill in the risk profile ([.github/pull_request_template.md](.github/pull_request_template.md)).
With [mise](https://mise.jdx.dev), `uv`, and `gh` installed:

```sh
mise run review                       # converge locally against origin/main (fix, stage/commit, rerun until approve)
mise run verify                       # CI's test job (fmt, clippy, cargo test) in a clean checkout
mise run review-post -- --pr <n>      # push once, open PR <n>, then publish the approved packet without re-reviewing
mise run gate-evidence -- <n>         # check review approval, verify pass, CI status, and risk profile
```

Routing and review rules live in [.review-workflow.toml](.review-workflow.toml) (read from the base
branch `origin/main`). Coding agents running the standalone loop can follow
[review-workflow's `skills/local-review-loop/SKILL.md`](https://github.com/supertest-ai/review-workflow/blob/3d52b0359dba0dcb25173a6432decaece43f9771/skills/local-review-loop/SKILL.md).
`mise run verify` does not run CI's OpenTelemetry Collector job, which uses the pinned
`otelcol-contrib` binary tested by `tests/otel/check.py`.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT)
at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in this work, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
