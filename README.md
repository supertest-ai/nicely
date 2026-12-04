# nicely

A per-machine CPU and memory governor for parallel test and build tasks.

Put `nicely` in front of a heavy command. It asks a per-machine server for CPUs and memory, waits
its turn, fills the grant into the command line, enforces it, and gives it back when the command
exits:

```sh
nicely --cpus 2..6 --mem-per-worker 450M -- playwright test --workers={cpus}
```

## The problem

Several coding agents (or people) share one development machine. Each runs its checks through a
task runner such as [moon](https://moonrepo.dev), and each heavy task fans out into workers:
- Playwright takes half the cores;
- Vitest takes all but one;
- pytest-xdist takes all of them;
- a bundler takes every core it sees.

Every tool sizes itself as if it had the machine to itself. With three agents' checks at once the
machine runs at a load several times its core count and runs out of memory. Tests then time out or
are OOM-killed, and the failures look like flaky tests.

Lowering every tool's worker count by hand wastes the machine when only one check runs. Running
checks one at a time is safe but slow. nicely decides at the moment each task starts, from what
the whole machine is doing.

## How it works

- **The wrapper** (`nicely [flags] -- CMD`) sends the task's request to the server over a Unix
  socket and blocks until it's granted. It then runs CMD with `{cpus}`, `{workers}` and `{mem}`
  replaced, and `NICELY_CPUS`, `NICELY_WORKERS` and `NICELY_MEM_MB` set. When CMD exits, it returns
  the grant. If CMD was killed by SIGKILL, SIGTERM, SIGINT, SIGHUP or SIGQUIT and the wrapper
  didn't pass it on, the task was cancelled: the wrapper first sends the rest of the task's process
  group SIGTERM, and returns the grant without waiting for it to work: a process that ignores or
  handles SIGTERM outlives the grant (a stronger teardown is
  [#46](https://github.com/supertest-ai/nicely/issues/46)). Other signals (a SIGPIPE, say) end only
  CMD, as a normal exit does. If the wrapper is killed, the server notices the socket close, takes
  the grant back and stops the task's process group.
- **The server** (`nicely serve`) owns a pool of CPUs (default: all cores) and a memory budget
  (default: 75% of RAM, never more than the OS reports available). The first wrapper that needs it
  starts it, so there's no service to install. On Linux it starts in a systemd user scope of its
  own, so stopping the caller's unit (a gate's service, a terminal's session) doesn't take it down.
- **Enforcement.**
  - Linux: each task runs in a systemd user scope with `CPUQuota` = its CPUs, and `MemoryMax` = 1.5×
    its memory (at least 256 MB over the grant) with swap off. Past the cap the kernel OOM-kills
    inside the task, and nicely says so: `nicely: killed, exceeded memory grant 400 MB (cap 656 MB,
    peak 702 MB)`.
  - macOS: there is no unprivileged kernel memory limit, so a watchdog polls the task's process
    tree and process group every 200 ms and kills it past the same cap.
- **History.** Each run records its peak memory, duration and CPU time under the task's key
  (`MOON_TARGET`, else `--key`, else the command). The next request asks for the highest peak of
  the last 10 runs plus 25%. The declared memory is only the cold-start default, and memory
  estimates converge after one run. The CPU time over the duration is the cores a run used on
  average; `nicely top` and `nicely status` show it against the grant.
- **Nesting.** A wrapper serves its own grant to wrappers started inside it (a `moon run` inside a
  gated task, say). They subdivide the parent's grant instead of waiting on the machine, so nesting
  can't deadlock.
- **Jobserver mode.** `nicely run [-n N] [--class C] -- CMD` asks the server for a lease of up to
  N tokens (default N: the CPUs available to the process) and runs CMD with a make jobserver
  holding them (`MAKEFLAGS`, `CARGO_MAKEFLAGS`, and `NICELY_GRANTED` = the tokens). Inside a
  governed task it asks nobody: CMD gets a private jobserver of N tokens, never more than the
  enclosing task's grant (`NICELY_CPUS`; without it, the available CPUs). So `-n 8` in a 2-CPU
  task gets 2, and leaving out `-n` gets the fewer of the available CPUs and the grant. The task's
  grant and history already cover its process tree, as with nested wrappers; a lease queued at
  the server would wait on CPUs its own task holds. It's inside a task when the task's wrapper,
  whose pid names `NICELY_PARENT` (`n<pid>.sock`), is one of its ancestors, or, for a process
  reparented away from the task (double-forked), when it's still in the task's process group and
  that group's leader is the wrapper's child; however busy that task's socket. (A process that
  outlived its task keeps a `NICELY_PARENT` that neither holds for: it says so and leases from the
  server.) `nicely run` and CMD both stay in
  the task's process group, and `nicely run` passes no signal on: one at the group (Ctrl-C,
  Ctrl-Z, the task's teardown) reaches CMD once, from the kernel, and one at `nicely run` alone
  takes its default action on it while CMD carries on in the task. What it ran is then the task's
  to stop, like any process in it: the server stops a vanished task's process group, the macOS
  memory watchdog kills the task's whole tree, a Linux scope holds it all, and a cancelled task
  has its group stopped. `nicely run` removes its fifo when CMD ends; if it didn't get to, the
  task removes it when it ends. If the task's wrapper is killed too, or is v0.4.1 or older, the
  fifo stays in the runtime dir, as a killed wrapper's nested socket does. `MAKEFLAGS` names the
  jobserver twice, for leases and private jobservers alike: as an inherited descriptor
  (`--jobserver-fds=R,W`), then as the fifo (`--jobserver-auth=fifo:PATH`). `MAKEFLAGS` is split
  on spaces, so a fifo path with whitespace is named by descriptor there too
  (`--jobserver-auth=R,W`). Which readers that suits is in [Limits](#limits).

### Scheduling

`nicely serve --sched group` is the recommended mode:

- **Work-conserving.** A task asking for a range (`--cpus 2..8`) starts at the widest width that
  fits, as soon as its minimum does, rather than leave free CPUs idle waiting for its top. A task
  asking for one width (`--cpus 4`) is rigid: it waits for all of it. A range's memory follows the
  width it got, never less than its minimum's; a single width keeps the memory of its declared
  width even when narrowed (below), so a command that ignores `{cpus}` runs slower, not killed.
- **Learned widths.** Each run records its CPU time and the most cores it kept busy at once (over
  1 s windows, as the feedback loop measures load). A grant is capped at that peak plus 25%, as
  for memory, from a run that had more workers than it used; never below its minimum: a test
  suite that never keeps more than 2 cores busy isn't handed 10. A run that kept every worker busy
  says nothing about how many more it could use, so it lifts the cap, unless a wider run kept as
  many busy and still stopped short (so a run capped at its limit keeps the cap). So a suite with
  serial phases that once started narrow, or a streak of no-op builds, doesn't hold the next full
  run narrow. A task's expected duration at a width is its history's serial time plus its
  parallel work over that width (Amdahl), both split out of each run's wall and CPU time so that
  a narrower width is never expected faster than it can be, and never spread wider than its runs
  were seen to; each run is judged on its own, and the longest wins. Only runs that finished
  count: one that exited nonzero, died of a signal or was told to stop is recorded as failed, and
  says nothing about how long it takes, what it can use, or that its memory fits (its peak still
  counts as a floor, beside a finished run's or a kill's).
- **EASY backfilling** (Lifka 1995). Tasks start in order while each one's minimum fits. When the
  head of the queue's doesn't, it gets a reservation: the earliest time, from running tasks'
  expected ends, by which enough CPUs and memory come back. A later task may start now, at the
  widest width that fits, only if it's then expected to end before that time; or at the widest
  width that fits in what the head's minimum leaves then: if it runs on, the head still starts on
  time, narrower by what it holds. Only a task of the head's run (and class), or an older one, may
  narrow it: a narrowed head runs longer. A younger run's task takes only what the head can't use
  even at its widest. So a first run, with no duration to judge by, waits only for a head that
  needs every CPU coming back (or, from a younger run, for one that can use them), and the head
  can't be starved. As in EASY, only the head holds a reservation: a task behind it, even an
  older run's, may still wait for what a backfill holds. Tasks whose end is unknown count as
  coming back one at a time: overdue ones first (they're due any moment), in the order they were
  due, then those with no history after every known end, in arrival order. If they end in another
  order, the head may wait for the one the timeline expected, never longer. A task started in what
  the head's minimum leaves counts as coming back only after the head starts, while that head
  waits, so a later pass can't spend the same CPUs again.
- **Runs finish in arrival order.** Each `moon run` (or `NICELY_GROUP`) is a run. Runs are ordered
  oldest first, and within a run the longest expected task goes first (Graham's LPT rule). So one
  agent's check isn't stretched by another's small tasks filling every gap.
- **Priority classes.** `interactive` > `gate` > `background`. An interactive task may start on
  credit within a small reserve. Classes act only in the queue: a task runs at the OS priority and
  `nice` its caller gave it, so governed work never ranks below ungoverned work.
- **Backstops.**
  - `--feedback` treats work outside nicely as one more tenant: the pool shrinks by the CPU it
    uses, but never below half the machine, so governed work keeps an equal share under sustained
    outside load. A request wider than the current pool starts at the pool's width rather than
    waiting for it to regrow; group order still decides who goes first. Memory stays strict.
  - New memory grants pause while the OS reports memory pressure (macOS: critical; Linux: PSI memory
    some avg10 ≥ 20%).

`--sched easy` is the same without run ordering. `--sched fifo` (the default) admits tasks at
whatever width fits between their minimum and maximum. A minimum wider than the pool, or whose
memory is over the budget, is clamped to them as `easy` and `group` clamp the maximum (memory stays
that of the declared minimum, up to the budget), so a request bigger than the machine waits for
the machine to be free of other tasks, not for a pool or budget it can never have.

## Install

With [mise](https://mise.jdx.dev):

```sh
mise use github:supertest-ai/nicely
```

Or download a binary from the [releases](https://github.com/supertest-ai/nicely/releases)
(macOS arm64 and x86_64, Linux x86_64), or build it: `cargo install --git
https://github.com/supertest-ai/nicely`.

## Usage

nicely is **off unless `NICELY=1`**. Off, `nicely [flags] -- CMD` replaces itself with CMD at its
declared width (the top of `--cpus`), capped at the CPUs available to the process. It fills in
`{cpus}` and `{workers}` with that width and `{mem}` with the fixed memory plus per-worker memory
for those workers. It contacts no server, prints nothing and records nothing. A repository can
put `nicely` in its task definitions, and each machine opts in:

```toml
# mise.local.toml (not committed)
[env]
NICELY = "1"
NICELY_SERVE_ARGS = "--sched group --feedback"
```

### Declaring a task

```
nicely [--cpus N|A..B] [--mem-per-worker SIZE] [--mem SIZE] [--class C] [--key K] -- CMD...
```

| Flag | Meaning |
|---|---|
| `--cpus 2..6` | The width range: the task gets anywhere in it, by what's free and what its history says it uses. Make the top the task's knee (the worker count past which it stops getting faster) and the bottom the narrowest worth starting at. A single width (`--cpus 4`) is rigid. |
| `--mem-per-worker 450M` | Memory per worker. The grant's workers are min(CPUs, memory ÷ per-worker). |
| `--mem 2G` | Memory for the whole task (a single-threaded tool, or one with a fixed footprint). With `--mem-per-worker` too, it's the fixed part: history learns each worker's share as its run's peak per worker, less `--mem` spread over the wider of the range's top and that run's width, so no width in the range is granted less than it may need. |
| `--class gate` | `interactive`, `gate` or `background` (default, or `NICELY_CLASS`). |
| `--key K` | The history key, when `MOON_TARGET` isn't set. |

Placeholders in CMD: `{cpus}` and `{workers}` (the granted CPUs) and `{mem}` (granted MB). In a
moon task:

```yaml
tasks:
  e2e:
    command: nicely --cpus 2..6 --mem-per-worker 450M -- playwright test --workers={cpus}
  test:
    command: nicely --cpus 2..8 --mem-per-worker 300M -- vitest run --maxWorkers={cpus}
  typecheck:
    command: nicely --cpus 1 --mem 800M -- tsc --noEmit
```

A wrapper that waits more than 15 s says where it is in line, so a waiting check doesn't look hung:

```
nicely: waiting for 6 cpu / 2.7G: position 2, blocked by reservation for fix-login › web:e2e, expected start ≥1m40s
nicely: granted 6 cpu / 2.7G after 1m52s
```

### Watching

- `nicely top`: a live view of the machine's load (CPU granted against the governed share and
  outside load, memory reserved against the budget), runs, running tasks (peak against grant,
  elapsed against expected, time left), the queue with each task's blocking reason and start
  estimate, and recent events. It fits the pane: sections size to their content, columns drop as
  width runs out, a small pane gets a one-line header, and a wide one puts events alongside.
  ↑/↓ select a task, enter shows its detail, q quits.
- `nicely status --brief`: one line per run and task, compact enough for an agent's context.
- `nicely status --json`: one snapshot with stable field names (`schema` is versioned).

### Environment

| Variable | Meaning |
|---|---|
| `NICELY` | `1` turns governing on. Anything else: off (see above). |
| `NICELY_SERVE_ARGS` | Arguments for the server a wrapper starts, e.g. `--sched group --feedback --mem-budget 12000`. |
| `NICELY_CLASS` | Default priority class. |
| `NICELY_LABEL` | The run's label (default: the git branch, else the directory's name). |
| `NICELY_GROUP` | The run a task belongs to (default: the nearest `moon` ancestor's pid). Exported to CMD. |
| `NICELY_SOCK` | The server's socket (default `$XDG_RUNTIME_DIR/nicely-<uid>/nicely.sock`; `$TMPDIR` without `XDG_RUNTIME_DIR`). |
| `NICELY_CGROUP=0` | Linux: no systemd scopes, for tasks (the watchdog enforces memory instead) or for a server a wrapper starts. |
| `NICELY_CPU_LIMIT=none` | Linux: no `CPUQuota` ceiling, only the worker count. |
| `NICELY_WAIT_EVERY` | Seconds between "waiting" lines (default 15). |
| `NICELY_LOG` | The server also writes its live events to this file. |
| `NICELY_HANDOFF` | Set by nicely on a wrapper it hands to the server's binary, so that one doesn't hand off again. Not passed on to CMD. |
| `T3CODE_THREAD_ID` | If set, recorded with the task (the T3 Code thread that ran it). |

### Files

Under `$XDG_STATE_HOME/nicely` (default `~/.local/state/nicely`):

- `mem/`: the history, one small file per task key;
- `events-YYYY-MM.jsonl`: the event record (below);
- `serve.log`: the started server's stderr;
- `server.json`: the running server's identity (see [Versions](#versions)), removed when it exits.

### The event record

The server appends one JSON line per finished task, per run start and finish, and a machine sample
every 10 s, one file per month. Each task line has the width it actually ran at, how long it waited
and why (cpu, mem, reservation, backstop, priority), its duration, peak memory, the history's
estimate, its exit code and whether it was OOM-killed. That's enough to learn each task's knee from
natural variation, and to check memory estimates and where the waiting goes.
[docs/analysis.md](docs/analysis.md) documents every field and has DuckDB queries for those.

## Compatibility

The task-side syntax (`--cpus`, `--mem-per-worker`, `--mem`, `--class`, `--key`, `--`, and
`{cpus}`, `{workers}`, `{mem}`) is **additive-only, forever**. Task definitions on old branches
keep working with new binaries. With governing off, `nicely` becomes the command at the capped
width described above, with the same pid, signals and exit code. The corpus tests cover this in
[CONTRIBUTING.md](CONTRIBUTING.md).

## Versions

Branches pin different versions of nicely, so several can meet on one machine. One server governs
it, and `$XDG_STATE_HOME/nicely/server.json` says which: its pid, version, protocol and executable.
A wrapper (with `NICELY=1`) reads it before asking for a grant:

- **The server's own binary does the asking.** If the server runs a different executable, the
  wrapper replaces itself with that one (`execv`, the same arguments), so client and server always
  speak the same protocol. If that binary is gone or can't run, the wrapper fails loudly and runs
  nothing: it never runs ungoverned behind the server's back. `nicely status` and `nicely top`
  hand off the same way, so they always read the server's state in its own format.
- **A newer wrapper upgrades an idle server.** If the server is an older version and has nothing
  granted or waiting, the wrapper asks it to exit, then starts a server from its own binary. A busy
  server is never restarted; the wrapper hands off to it instead.
- **Servers exit when idle**, after 10 minutes with nothing granted or waiting and no client
  connected (`--idle-exit SECS`, 0 for never), so an upgrade happens by itself soon after the last
  old task. A server never leaves under a client that has connected or is connecting: a wrapper that
  arrives as it leaves waits for it to be gone and starts the next one. A watcher (`nicely top`)
  doesn't count; it reconnects to the next server. A server whose socket was removed leaves once
  idle, so the next wrapper can start one.
- **The protocol is versioned.** A request in a protocol the server doesn't speak is refused with an
  error naming both, rather than misread.

## Limits

- **A grant is fixed when the task starts.** Tools can't change their worker count mid-run, so a
  task started narrow stays narrow, and one started wide keeps its CPUs after the crowd arrives. That
  includes a wide task narrowed to the governed share under outside load: it stays narrow after the
  load leaves.
- **`CPUQuota` is a ceiling, not a share.** It leaves idle CPU unused by design;
  `NICELY_CPU_LIMIT=none` trades isolation for throughput.
- **When everything fits, governing costs time.** If the machine has the memory for every check at
  full width, running them all at once oversubscribes the CPU but usually finishes sooner. nicely
  pays off when memory or contention would otherwise fail runs. In our tests that was three
  concurrent full checks on a 24-core, 12 GB budget: ungoverned and simply-gated runs failed
  almost every time with OOM kills, and governed runs failed none, but each one took longer.
- **Knees are declared by hand**, and only capped by measurement: the learned cap is the peak
  over 1 s windows, so a burst shorter than that is missed. On macOS without a cgroup, CPU time of
  processes that exited without being waited for leaves the sum, so peaks of short-lived workers
  read low. The event record has width against duration to measure knees with.
- **Starting narrow is final for that run.** A task that starts at its minimum because that's what's
  free stays there after more CPUs come back (its next run gets its width back). A range's bottom
  is what it may be started at.
- **Backfilling on time needs duration history.** A first run only fills what the head's minimum
  leaves, so behind a single-width head that needs every returning CPU it waits; from a younger
  run than the head's, it fills only what the head can't use, so CPUs the head could use but
  doesn't need can sit idle until it starts. That keeps a younger run from narrowing an older
  run's head; it doesn't keep it from delaying the tasks behind that head (only reserving for every
  older task would).
- **macOS memory enforcement is polling:** overshoot ≤ allocation rate × ~200 ms, at about 1.4% of
  a core per task.
- **Undeclared work is only seen** by the CPU feedback and the memory-pressure backstop.
- **A `nicely run` inside a task spends the task's grant.** Its tokens follow the width the task
  was granted (which history may narrow below the declared top, as for any task), but aren't
  carved out of it: wrappers nested beside it are granted the same CPUs. Only a `CPUQuota` holds
  the total to the grant: on Linux, a task in a scope of its own (not with `NICELY_CGROUP=0` or
  `NICELY_CPU_LIMIT=none`, nor a nested task, which shares its parent's). What its jobs use counts
  as the task's, like any process in it, so the first such run is sized only by the task's
  declaration, and isn't capped by what it uses until the task's history learns it.
- **Not every jobserver reader can use `nicely run`'s.** Checked: GNU Make 3.81 (macOS's) uses the
  descriptor, GNU Make 4.4.1 and Ninja 1.13 the fifo (Ninja only without its own `-j`), and Cargo
  takes the fifo (the `jobserver` crate reads the last `--jobserver-auth`). GNU Make 4.0 and 4.1
  read only `--jobserver-fds`, so they use the descriptor. GNU Make 4.2 and 4.3 predate the fifo
  form and refuse it, exiting with an error, as they do on a lease from v0.4.1; they work only
  when the path has whitespace and the descriptor is named in both places. Ninja doesn't read a
  descriptor, so under such a path it uses its own default parallelism, finite but able to exceed
  the grant, and GNU Make 4.4.1 misreads a fifo path with a backslash in it. For those, use a runtime dir (`XDG_RUNTIME_DIR`, else
  `TMPDIR`) without whitespace or backslashes, as the defaults are. (Moving the fifo to a fixed
  directory under `/tmp` instead would trade this for a shared directory's ownership and symlink
  checks, and the server's lease fifos would have to move too.)
- **A killed `nicely run` stops nothing itself.** What it ran inside a task stays the task's, and
  goes only when the task's own teardown reaches it, as for any process the task leaves running: a
  task that ends normally doesn't stop what it left behind (stopping it is
  [#46](https://github.com/supertest-ai/nicely/issues/46)), and the server stops a vanished task's
  group with SIGTERM only. A CMD that outlives its task loses its fifo, which the task removes when
  it ends. What a reader that opens it by path after that does depends on the reader: GNU Make says
  so and runs serially (`-j1`), but Ninja says so and falls back to its default parallelism (unless
  given its own `-j`), which can exceed the grant. And a `nicely run` that makes its fifo just as
  its task ends can leave that fifo behind. A nested wrapper under it runs its command in a group of
  its own, which it stops when the task's teardown signals it. When the task exec'd `nicely run`, a
  SIGTERM, SIGINT, SIGHUP or SIGQUIT sent to the task's group by something other than nicely reaches
  CMD, ends `nicely run`, and then reaches CMD again from the wrapper; nicely's own signals reach it
  once.
- **A `nicely run` in a process group of its own isn't stopped when its task is cancelled.** A
  job-control shell inside a task starts each job in a new process group. A `nicely run` there
  still gets a private jobserver from the task's grant (asking the server instead would bring back
  the wait on CPUs its own task holds), but the task's teardown signals only the task's group: on
  macOS and on Linux without a scope, the run and its command outlive a cancelled task, as any
  process that leaves the task's group does. A Linux scope holds them.
  ([#46](https://github.com/supertest-ai/nicely/issues/46) is a stronger teardown.)
- **`sudo nicely run` inside a task goes to the server.** A default sudo policy resets the
  environment, so `NICELY_PARENT` doesn't reach it, and it asks the server for a lease like a
  top-level client.
- **The memory budget is static** (75% of RAM unless `--mem-budget`), apart from those backstops.
- **History is keyed by task.** A new or changed task starts from its declaration, and an
  under-declared one is OOM-killed once before its history catches up. Only the last 10 runs are
  kept: an OOM kill that ten wider runs never settled ages out, and the next narrow run may be
  killed once more. A task that fails ten runs in a row (a red test suite) gets its declared range,
  memory no less than those runs used, and no expected duration until one finishes. An older
  nicely skips a failed run's line, and one that rewrites a history file drops what it doesn't
  know, the peak and failed runs included.
- **One user.** The server and its socket are per user; several users on one machine each get
  their own pool.

## Reading

- D. Lifka, "The ANL/IBM SP scheduling system", JSSPP 1995. EASY backfilling.
- A. Mu'alem and D. Feitelson, "Utilization, predictability, workloads, and user runtime estimates
  in scheduling the IBM SP2 with backfilling", IEEE TPDS 12(6), 2001. Why one reservation, and why
  overestimated runtimes are fine.
- W. Cirne and F. Berman, "Using moldability to improve the performance of supercomputer jobs",
  JPDC 62(10), 2002. Choosing a job's width at start. Waiting for the width that finishes the head
  soonest did no better than starting at what's free in our simulation, and left CPUs idle.
- A. Ghodsi et al., "Dominant Resource Fairness", NSDI 2011. Fair shares over CPU and memory
  together.
- M. Chowdhury, Y. Zhong and I. Stoica, "Efficient coflow scheduling with Varys", SIGCOMM 2014. A run
  as a coflow: what matters is when its last task ends.
- R. Graham, "Bounds on multiprocessing timing anomalies", SIAM J. Appl. Math. 17(2), 1969.
  Longest-processing-time first.
- Slurm's backfill scheduler: <https://slurm.schedmd.com/sched_config.html>.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT)
at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in this work, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
