# Changelog

Release notes for each version are on the [GitHub releases page](https://github.com/supertest-ai/nicely/releases).
This file collects what the next release changes, so its notes are complete when it is tagged.

## Unreleased (0.11.0)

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
- A removed command or flag exits `64` and prints the usage, rather than running or being ignored.
