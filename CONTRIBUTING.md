# Contributing

## The compatibility rule

The task-side syntax:

```
nicely [--cpus N|A..B|A..|A..all] [--off-cpus N] [--mem-per-worker SIZE] [--mem SIZE] [--container-mem SIZE] [--container-mem-per-worker SIZE] [--class C] [--key K] [--docker | --unmeasured] [--share NAME] -- CMD...
```

and the placeholders `{cpus}`, `{workers}` and `{mem}` in CMD are **not yet frozen**. Until a
declared stabilisation point, a release may break a task line when needed to get the API right;
each such break is listed in the release notes under a **Breaking** heading with the first version
that enforces it. While the version is `0.x`, a release with a Breaking entry bumps the minor
(`0.8.26` → `0.9.0`) and every other release bumps the patch, so a `~0.N` pin never picks up a
break. After stabilisation, the task-side syntax is **additive-only** in both
directions:

- **Old task definitions, new binaries.** A repository's old branches keep their task
  definitions (moon.yml and the like). Once stabilised, a new `nicely` must accept and run every
  line they contain: flags, sizes (`450M`, `1.5G`, `1024K`, plain MB), ranges, classes and
  placeholders may be added, never changed or removed.
- **Old binaries, new machines.** A repository pins a version, and that old binary may meet a
  machine where governing is off. With `NICELY` unset or not `1`, every version must replace itself
  with the command. From v0.5.1, `govern = true` in the per-user config file turns governing on
  when `NICELY` is unset; `NICELY` set to anything but `1` is still always off. From v0.3.0, `{cpus}` and `{workers}` use the top of `--cpus` capped at the
  process's available CPUs. `{mem}` is fixed memory plus per-worker memory at the resulting width.
  It uses the same pid (`execv`), so signals and the exit code are the command's own.
  It must use no server, socket, output or history.

`tests/compat.rs` holds a corpus of profile lines and their expected outcome. Add lines for every
new piece of syntax. Never edit or delete a line's flags or command: a failing corpus test means a
change broke compatibility (before stabilisation, an intentional breaking change updates only the
line's expected outcome and is listed under **Breaking** in the release notes).

Everything else may change between versions: the server's flags, the wire protocol (which is
versioned, and a mismatch is a loud error), `nicely status --json` (which carries a `schema`), and
the event record (whose fields are only ever added).

## Versions on one machine

The running server's binary handles every request it understands, so a wrapper from another version
hands off to that binary. When a request uses a task flag that the running server predates, the
wrapper does not hand off. Instead, it waits for the older server to go idle and replaces it. If
waiting cannot end safely, the wrapper exits [`76`](docs/reference.md#exit-codes). Because
compatible requests always run through the server's own binary, a
wire-protocol change needs no compatibility code on either side, only a bump of
`identity::PROTOCOL`. See `README.md` for how wrappers locate and hand off to the server. Keep
these working, which `tests/handoff.rs` and `tests/lifecycle.rs` check:

- `<sock>.identity.json` keeps its fields (`pid`, `version`, `protocol`, `exe`, `sock`), so any
  version can find the server's binary;
- `SHUTDOWN_IF_IDLE` is honoured only with nothing granted or waiting and no other client
  connected or connecting (a `WATCH`er doesn't count);
- for compatible requests, a wrapper or `nicely run` hands off with its arguments unchanged and
  never runs ungoverned when it can't; a request already handed off hands off again only when the
  server has changed version since (`NICELY_HANDOFF` carries the version it was handed to);
- every new task-wrapper flag added to `TaskOptions` in `src/wrapper.rs` must be mapped in
  `TaskOptions::required_server_version` with the release version that introduces it, so an older
  busy server is never handed a flag it cannot parse;
- a server or wrapper ignores a line it doesn't know and keeps the connection working. Nested
  wrappers don't hand off, so lines between wrappers and from a wrapper to the server may cross
  versions: a new line must be safe to ignore (as `NESTED <json>`, a nested task's record, is: an
  older hop drops it), or it needs a `PROTOCOL` bump.

## Workflow

- A feature pull request names its first real user and the change that turns it on. With no
  adopter in the same rollout, it stays on a branch: unadopted code only gathers dust.
- Tests first, then the code that makes them pass. Small conventional commits (`feat:`, `fix:`,
  `test:`, `docs:`, `ci:`, `chore:`).
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test` must pass. CI
  runs them on macOS arm64 and Linux x86_64.
- `review-workflow comment-ban` must pass: `AGENTS.md` says which comments code may have. `mise run
  verify` runs it on every OS. In CI only the Linux job does.
- `tools/lint-ratchet` must pass too. In production code, a function over 100 lines or cognitive
  complexity 25 (`clippy.toml`), or a file over 800 lines, fails it unless
  `tools/lint-baseline.json` lists it at exactly its size. So a listed one may only shrink, and
  then its entry is lowered with `tools/lint-ratchet --update`. Functions are measured as built for
  Linux on every OS: elsewhere clippy checks for `x86_64-unknown-linux-gnu`, which
  `rust-toolchain` installs, and the ratchet fails if it can't.
- Tests must not wait a fixed time to get an ordering. Wait for a condition (a file, the server's
  status, a process exiting), and inject the clock for time logic. The suite must pass on a loaded
  machine.
- An e2e test leaves no process behind, even when the test binary is killed (a server a client
  autostarts is the exception: it exits once idle). Spawn every server, client and fixture
  through `Reaper::adopt` (`tests/support/reap.rs`), which also detaches it from the terminal:
  don't add a `setsid` of your own. A `pre_exec` that must lead a session checks
  `getsid(0) != getpid()` first, since an adopted command already leads one.
- Build every command a test starts with `scrubbed::command` (`tests/support/scrubbed.rs`), not
  `Command::new`. It drops the `NICELY*` variables the test runner inherited, so a host's
  `NICELY_SUPERVISED` or `NICELY_SOCK` never reaches a test's servers. CI's `cargo test` exports
  such variables to catch a test that passes them on.
- A test's verdict depends only on the code, never on the machine it runs on. Unit tests fix the
  machine on `Server` (`os_avail_mb`, the budget, the pool). Every e2e server, including one a
  wrapper starts, runs on a fixed machine: `NICELY_TEST_MACHINE="cpus=N,mem_avail=MB"` (test-only,
  read by `nicely serve`) gives it its cores and available memory, and no memory pressure. The off
  path uses the same setting for the CPU count.
- `nicely top` is checked at several sizes: unit tests draw it with ratatui's `TestBackend`, and
  `NICELY_TEST_TOP=WxH` (test-only) makes `nicely top` print one frame at that size as text, for
  e2e tests against a real server.
- A change to scheduling shows its effect on the simulated benchmark (`src/sim.rs`): `cargo test
  sim_ -- --nocapture` prints its table, before and after the change. The outside-load scenarios
  run over 3 seeds, to keep the suite fast.
- The macOS background-QoS probe (`a_background_qos_process_counts_as_yielding`) checks what the
  host's scheduler and counters report, so a loaded machine can fail it: it's ignored by default,
  and the macOS CI job runs it alone with `--ignored`. A runner too busy to give it 0.2 s of CPU
  in 10 s makes it inconclusive: a warning annotation, not a failure. A wrong ratio fails. Scheduling verdicts are on injected counters.
- Every change to `main` goes through a pull request with green checks. A release is a `vX.Y.Z`
  tag on `main`, which publishes binaries for mise's github backend.
- Anyone may open a pull request, but one release owner cuts releases: the version bump, the tag
  and the release notes. Two people releasing at once produce overlapping versions that hosts
  then have to choose between. If you need a release, ask the owner rather than tagging.
- Before it merges, every pull request, release bumps included, must pass `coord gate <PR>` (see
  [AGENTS.md](AGENTS.md) and [Reviewing a change](README.md#reviewing-a-change)). Verification
  (`coord attest verify`), author attestation (`coord attest author --pr <PR>`), independent review
  (`mise run review` and `coord attest review --pr <PR>`), and the filled risk profile are checked
  by `coord` before a verdict is recorded and the PR merges.
