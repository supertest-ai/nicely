# Changelog

Release notes for each version are on the [GitHub releases page](https://github.com/supertest-ai/nicely/releases).
This file collects what the next release changes, so its notes are complete when it is tagged.

## Unreleased

### Features

- **`nicely run --mem SIZE --mem-per-worker SIZE` books a lease's memory.** A lease holding `n`
  jobserver tokens books `mem + mem-per-worker × n` against the server's memory budget: it starts
  when its first token fits and grows by a token only when that token's memory fits too, under the
  same budget, available-memory and pressure checks as leaf tasks. A runner can scale its own
  workers inside one governed lease without pushing the host into swap. A top-level lease is now a
  row in `nicely top` and carried in `nicely status --json` and each `sample` event (`leases`).
  Against a server older than these flags, `nicely run` exits `76`.
- **`nicely run` follows `NICELY`/`config.toml` and starts the server, as task wrappers do.** With
  governing off, `nicely run` runs `CMD` with no jobserver variables, and the client falls back to
  its fixed width. Before, `nicely run` exited `70`. With governing on and no server listening,
  `nicely run` starts one, or waits for a supervised one. A task moved from `nicely --cpus …` to
  `nicely run …` now works as the first task after login, and on machines with Nicely turned off.
  - **Behaviour change:** a user with a server running, but with no `NICELY=1` and no config file
    turning governing on, used to get a governed lease from `nicely run`. Now `CMD` runs ungoverned,
    and nothing says so. Task wrappers already behave this way.
  - A `nicely run --mem` or `--mem-per-worker` that loses the start race to a server older than
    0.11.1 exits `76`. A task wrapper would wait for that server to go idle and replace it, but
    `nicely run` never retires a server.
- **A lease that can never fit is refused.** A `nicely run` whose `mem + mem-per-worker` exceeds the
  server's memory budget exits `69`, as a task over the memory ceiling does. Before this change,
  such a lease waited forever without a word.
- **Memory a lease books stays booked when the scheduler plans ahead.** A lease has no expected end.
  Work that fits now passes a head that waits on lease-held memory, and the head's reason names
  the lease's memory. That head can wait for the lease's whole life.

### Changes

- **`nicely status --json` is `schema` 4.** The new `leases` field is the only change. A reader
  that pins `schema` to 3 must accept 4.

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
