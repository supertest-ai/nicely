# Contributing

## The compatibility rule

The task-side syntax is **additive-only, forever**:

```
nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] [--key K] -- CMD...
```

and the placeholders `{cpus}`, `{workers}` and `{mem}` in CMD. It must keep working in two
directions:

- **Old task definitions, new binaries.** A repository's old branches keep their task
  definitions (moon.yml and the like). A new `nicely` must accept and run every line they contain. Flags, sizes (`450M`, `1.5G`, `1024K`, plain MB), ranges, classes and placeholders may be
  added, never changed or removed.
- **Old binaries, new machines.** A repository pins a version, and that old binary may meet a
  machine where governing is off. With `NICELY` unset or not `1`, every version must replace itself
  with the command. From v0.3.0, `{cpus}` and `{workers}` use the top of `--cpus` capped at the
  process's available CPUs. `{mem}` is fixed memory plus per-worker memory at the resulting width.
  It uses the same pid (`execv`), so signals and the exit code are the command's own.
  It must use no server, socket, output or history.

`tests/compat.rs` holds a corpus of profile lines and what each one must run. Add lines for every
new piece of syntax. Never edit or delete a line: a failing corpus test means a change broke the
rule.

Everything else may change between versions: the server's flags, the wire protocol (which is
versioned, and a mismatch is a loud error), `nicely status --json` (which carries a `schema`), and
the event record (whose fields are only ever added).

## Versions on one machine

The server's binary handles every request to it: a wrapper of another version hands off to it
(see the README's "Versions"). So a protocol change needs no compatibility code on either side,
only a bump of `identity::PROTOCOL`. Keep these working, which `tests/handoff.rs` and
`tests/lifecycle.rs` check:

- `server.json` keeps its fields (`pid`, `version`, `protocol`, `exe`, `sock`), so any version can
  find the server's binary;
- `SHUTDOWN_IF_IDLE` is honoured only with nothing granted or waiting and no other client
  connected or connecting (a `WATCH`er doesn't count);
- a wrapper hands off with its arguments unchanged, and never runs ungoverned when it can't;
- `nicely serve` exits 75 when another server holds the socket's lock, so the wrapper that started
  it waits for that server;
- a server or wrapper ignores a line it doesn't know and keeps the connection working. Nested
  wrappers don't hand off, so lines between wrappers and from a wrapper to the server may cross
  versions: a new line must be safe to ignore (as `NESTED <json>`, a nested task's record, is: an
  older hop drops it), or it needs a `PROTOCOL` bump.

## Workflow

- Tests first, then the code that makes them pass. Small conventional commits (`feat:`, `fix:`,
  `test:`, `docs:`, `ci:`, `chore:`).
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test` must pass. CI
  runs them on macOS arm64 and Linux x86_64.
- Tests must not wait a fixed time to get an ordering. Wait for a condition (a file, the server's
  status, a process exiting), and inject the clock for time logic. The suite must pass on a loaded
  machine.
- A test's verdict depends only on the code, never on the machine it runs on. Unit tests fix the
  machine on `Server` (`os_avail_mb`, the budget, the pool). Every e2e server, including one a
  wrapper starts, runs on a fixed machine: `NICELY_TEST_MACHINE="cpus=N,mem_avail=MB"` (test-only,
  read by `nicely serve`) gives it its cores and available memory, and no memory pressure. The off
  path uses the same setting for the CPU count.
- `nicely top` is checked at several sizes: unit tests draw it with ratatui's `TestBackend`, and
  `NICELY_TEST_TOP=WxH` (test-only) makes `nicely top` print one frame at that size as text, for
  e2e tests against a real server.
- Debug builds (the ones tests run) let a test fake versions and mise: `NICELY_TEST_VERSION=EXE=V`
  makes the binary at EXE report and serve as version V, `NICELY_TEST_MISE` is the mise the wrapper
  asks for the user's default (none if unset, so the host's mise never counts),
  `NICELY_TEST_DEADLINE_MS` is how long it may take, and `NICELY_TEST_START_MS` how long a started
  server may take to listen. Release builds ignore all four.
- A change to scheduling shows its effect on the simulated benchmark (`src/sim.rs`): `cargo test
  sim_ -- --nocapture` prints its table, before and after the change.
- Every change to `main` goes through a pull request with green checks. A release is a `vX.Y.Z`
  tag on `main`, which publishes binaries for mise's github backend.
