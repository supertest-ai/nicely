# ADR 0002: one host-wide server for several Unix users

Status: withdrawn in 0.11, superseded by [ADR 0003](0003-shared-server-host-config.md). System mode (§1) shipped opt-in and no host adopted it, so it was removed. The per-connection uid, user-scoped runs and slice kill handles stay.

## Context

nicely was designed for one user per server (`docs/how-it-works.md`, "Per-user scope").
Each OS user gets their own socket under `$XDG_RUNTIME_DIR/nicely-<uid>/` (`src/main.rs`),
their own server, and their own pool. The README's threat model says nicely is not a
security boundary.

Shared Linux dev nodes break that assumption. Several developers work on one host, each with:

- their own Unix account;
- their own systemd user manager;
- their own rootless Docker;
- their own T3 server, whose agents run heavy builds and tests through nicely.

Per-user servers can't see each other. Two developers' heavy jobs are therefore both admitted
and then fight in the kernel: they get reclaimed or OOM-killed instead of queuing. Cross-node
placement also wants one load figure per host, and today each per-user server reports only its
own user's load.

Laptops and the CI build servers keep the per-user design. On the build servers, every runner
and the supervised server are user units of one account. This ADR adds a second deployment
mode and leaves the first unchanged.

What makes nicely dependable today is that it relies on kernel primitives, not on cleanup code:

- a held-open Unix socket per task, where EOF means death, even after SIGKILL;
- `flock` for the single-server lock;
- `SO_PEERCRED` plus the `/proc` start time for peer identity;
- process groups and pidfds for kills;
- the make jobserver FIFO for leases, with the server's ledger, not the bytes, deciding capacity;
- systemd and cgroup v2 for enforcement, which does not depend on nicely staying alive.

A host-wide design must keep every one of these, and must not route work through a proxy.

Today's code assumes that the server and every wrapper share one uid in these places:

1. The socket path is derived from the caller's own uid, and its runtime directory is forced to 0700.
2. Lease FIFOs are created by the server, mode 0600, inside that directory.
3. `SO_PEERCRED` is read, but its uid is discarded.
4. Orphan kills (`safe_kill_pgid`) signal another uid's process group. That fails with EPERM, and
   `KillDone` releases the capacity anyway.
5. `StopSlice` and the startup sweep build slice paths from the server's uid, and they stop slices
   over the server's own user bus.
6. Sampling builds cgroup paths from the server's uid. The memory budget comes from the server's
   own cgroup ancestors.
7. Wrapper autostart lets the first user who runs a task own the "shared" server.
8. Hand-off finds the running server through identity files beside the socket and in the caller's
   own state directory, and it judges the server alive with `kill(pid, 0)`. That check fails from
   inside another pid namespace.

A spike on the target host (Ubuntu 24.04, cgroup v2) also found pid-namespace hazards that bite
whenever a wrapper runs in a pid namespace other than the server's. Agent sandboxes do exactly
that: Claude Code's bubblewrap sandbox, and T3's per-Bash pid namespace.

- Slice names built from the local pid collide across namespaces. A collision made one
  wrapper's retry stop, and so kill, another developer's task.
- The server records namespace-local pids and pgids, and a `PGID` frame without a start time is
  signalled blindly.
- Without systemd-run, the wrapper silently runs unscoped.

Those fixes were a separate stream and have landed (#175, #176 and #187; see Delivery). This design
depends on them.

An alternative was tried and rejected: all developers share one Unix account, each runs in a
container, and the socket is bind-mounted into the container. It needed nicely changes of the
same size. Mounting the user bus into a container is a demonstrated host escape. Containers
started on a nested Docker daemon are never limited or accounted.

## Decision

### 1. Deployment mode comes from a system config file

A new file, `/etc/nicely/config.toml`, is read before the per-user
`$XDG_CONFIG_HOME/nicely/config.toml`. It may set two keys:

- `socket`, for example `"/run/nicely/nicely.sock"`;
- `supervised = true`.

The user's config cannot override either key. Every other key keeps its existing precedence.
Without the file, nothing changes. With it, wrappers and `nicely ensure` never start or retire a
server, and the existing supervised fallback applies: a wrapper waits up to 30 s, then runs
ungoverned at its off width. The off width is `--off-cpus` if given, otherwise the top of its
`--cpus` range, capped at the available CPUs.

A sandbox can hide the socket from a wrapper, so that `connect()` fails with `EACCES` or `ENOENT`.
The wrapper then can't tell that from a server restart. It waits, then runs ungoverned. Such a task
never reaches the server, so status, the event record and the host's load figure can't see it. The
wrapper's stderr warning names the socket path and the system config file, so the agent's log says
why. The host's configuration (see the interface section) must make the socket reachable
from every sandbox, and must prove it with a smoke test run inside the sandbox.

**Environment variables.** In system mode, `NICELY_SOCK` and `NICELY_SUPERVISED` are ignored, with
a one-line warning. Without this, a stale `NICELY_SOCK` would quietly take a user out of the shared
queue.

**Liveness.** In system mode, a wrapper judges the server alive only by connecting to its socket,
never with `kill(pid, 0)` on a recorded pid.

### 2. The server is an unprivileged system user; wrappers keep enforcement

The server runs as a systemd system service under a dedicated `nicely` user, with no
capabilities. It decides; it never needs a developer's systemd user bus.

Each wrapper still creates its slice and scope through its own user manager, exactly as today.
Every cross-user action the server needs is done through a kernel handle that the owning user
passes to it (section 4). The server never acts with privilege of its own.

### 3. Access, identity and the threat model

- **Socket:** the socket is `0660`, group `nicely`, in `RuntimeDirectory=nicely`. Membership of
  that group is the access list, and the host's configuration management owns it. nicely keeps
  no allowlist of its own.
- **Identity:** every connection carries the kernel-verified uid from `SO_PEERCRED`, and its host
  pid, as a typed `UserId` and `ProcKey`. ADR 0001 requires every value to be parsed once, at the
  socket or OS boundary, into a typed value, so nothing past the boundary handles a raw uid.
  Client-reported pids and pgids are never trusted; that rule comes from the pid-namespace stream.
- **Threat model: cooperative colleagues.**
  - Through nicely, one user can never change, cancel or signal another user's task. Only the
    task's own connection controls it.
  - Any group member may read status and `WATCH`. Status shows every user's tasks and keys.
  - Run ids from `NICELY_GROUP`, and nested-lease owner matching, are scoped by `UserId`. Two
    users who pick the same group name don't share a run, and a lease never borrows from
    another user's task.
  - `SHUTDOWN_IF_IDLE` already gets `SUPERVISED` in reply.
  - A user over-asking for their own resources is not defended against.
  - The README's threat-model text is rewritten to say exactly this.

### 4. Handles move by descriptor passing; the primitives stay

Two handles that the server used to create or reach itself are now opened by the wrapper, as
the developer's uid, and passed to the server over the task's socket with `SCM_RIGHTS`. Unix
permissions are checked when a file is opened, so the server can use a descriptor it could not
have opened itself. The server can reach only what each user handed it.

**Jobserver FIFO.**

- For `nicely run -n N`, the client runs `mkfifo` in its own runtime directory and sends the
  descriptor with `REQ`.
- The server puts and takes tokens through that descriptor, and the ledger is unchanged.
- Only the developer can open the file by path.
- There is one code path for both modes, so per-user mode changes too.
- The client unlinks its own FIFO; the server can't reach the client's directory.
- Leases are kept even though no supertest task uses them today. Elastic pytest workers, which
  start at width 1 and grow from jobserver tokens, are the motivating future use.

**Orphan kill.**

- **Registering the kill handle:**
  - Once its slice exists, the wrapper opens that slice's `cgroup.kill` with O_WRONLY.
    "Exists" means the slice's start job has finished, not merely been queued.
  - It sends the descriptor in a frame of its own, naming the slice. The frame doesn't ride on
    `PGID`, because `PGID` isn't sent when the command shares the terminal's process group.
  - The wrapper waits for the server to acknowledge the frame before it spawns the command, so no
    command ever runs without a registered kill handle.
  - A wrapper that dies before the acknowledgement leaves an empty slice, which the sweep removes
    (section 5).
- **Launch gate:** the command enters its scope through a small launcher. The launcher waits on a
  pipe from the wrapper, and aborts if the pipe reaches EOF. So a wrapper that dies between
  registering and launching can't leave a command starting later in a slice that has already been
  killed. A wrapper that can't make the gate stops its slice and exits without starting the
  command.
- **Killing:** whenever the socket reaches EOF while the validated slice is populated, the server
  writes `1`. That includes EOF after `DONE`, which catches leftover containers. The kernel then
  SIGKILLs everything in the slice. That includes children that escaped the process group, and rootless
  Docker containers started with `--cgroup-parent` set to that slice.
- A prototype on Ubuntu 24.04 (kernel 6.8.0-64) confirmed each of these:
  - a capability-less server uid writing through alice's passed descriptor emptied her slice,
    including a double-forked `setsid` child, after the wrapper had been SIGKILLed;
  - opening the same file by path failed with `EACCES`;
  - rootless containers in the slice exited with 137.
- In kernel source, `cgroup_kill_write` performs no credential check beyond the open.
  `cgroup.procs` writes are different: they re-check using the opener's credentials, so they are
  not a cross-user lever.
- **The server checks a descriptor before keeping it,** using only the descriptor itself:
  - `fstatfs` reports `CGROUP2_SUPER_MAGIC`;
  - `fstat` owner equals the peer's uid;
  - its resolved path (`/proc/self/fd/<n>`) is exactly
    `user.slice/user-<uid>.slice/user@<uid>.service/<registered slice>/cgroup.kill`.
  
  The check never uses `/proc/<pid>/cgroup`: the wrapper is never in its own slice, and the
  command may not have joined it yet. A rejected descriptor is closed and logged, and the task
  falls back to the no-slice path.
- **The validated path is the task's cgroup from then on.** Sampling and `cgroup.events` read it
  (section 6).
- **Capacity release, on every close path, including after `DONE`:** the server holds a sliced
  task's charge until its validated slice shows `populated 0` or is gone (`ENODEV`). `DONE` can
  arrive before the wrapper has torn down leftover containers. This replaces "`KillDone` releases
  capacity whether or not the signal worked", which would let orphans run unaccounted.
- **Tasks without a slice** use today's start-time-checked pidfd group kill. That succeeds for
  the same uid. When it fails cross-uid, the capacity stays charged until sampling shows the
  processes gone.
- **Not covered: restart policies.** A process manager outside the slice can put work back, for
  example a container with `--restart=always`. The next sample shows the slice populated again;
  the server keeps charging it and reports it in status. Restarted work is the owner's to stop.

Unchanged: one held-open connection per task, EOF as death, the single-server `flock`, the token
ledger, and the scheduling policy. The lease lifecycle in the engine does change: the server no
longer creates FIFOs.

### 5. Slice cleanup belongs to the owning user

The server never stops another user's slice, because it has no route to their bus. After a cgroup
kill, the slice is empty, and an empty slice costs nothing.

Each wrapper takes an `flock` on `$XDG_RUNTIME_DIR/nicely/<slice>.lock` before it creates its
slice, and holds it until it has torn the slice down. The lock is file-based, so it works across pid namespaces.

At start, each wrapper sweeps its own uid's `nicely` slices. For each slice, it:
1. tries the slice's lock without blocking;
2. if it gets the lock, re-checks `populated 0`;
3. if the slice is still empty, stops it over its own bus.

The sweep never judges a slice by pid, and never stops a populated slice; those belong to the
server's kill handle or the grant journal (section 8).

### 6. Sampling and memory

- **Per-task cgroup:** the validated slice path from section 4, not a path built from any uid. Any
  user can read cgroup v2 statistics files.
- **Memory budget:** in system mode, the budget is the host's, from `MemTotal` less a reserve, or
  `--mem-budget` when set, instead of the server's own cgroup ancestors. A lone user may be
  granted all of it. There is no per-user cap in this phase. The per-user slice `MemoryMax` that
  dev nodes used as a stopgap is removed by the host's configuration.

### 7. History

- The server's event record, and every other file it persists (the replay input log, and the
  journal and shared history below), moves to `StateDirectory=nicely`. The server takes the
  directory from `$STATE_DIRECTORY` (systemd.exec(5)), else the FHS `/var/lib/nicely`, and never
  uses an XDG path in system mode. Every event carries the uid.
- **Members of group `nicely` may read the record.** The directory is `0750` and the server
  writes the event and input files `0640`, whatever the service's umask. Nothing in it is
  group- or world-writable. The threat model is cooperative colleagues (section 3), and status
  already shows every user's tasks to the group; developers' `nicely report`, `nicely bench` and
  the wrapper's load probe need to read the record.
- In system mode, the server deletes monthly event files older than 90 days when it starts. The
  record ties task keys and timings to a person, and a developer can't delete the service user's
  files.
- The uid never leaves the host. The OpenTelemetry recipe (`docs/otel`) exports only an allowlist
  of event fields. The uid is not on it, just as the T3 thread id isn't, and the recipe's check
  (`tests/otel/check.py`) asserts that.
- **Learned durations and width caps are shared by task key across users,** because developers on
  one host mostly run the same repositories. Today they live only in each wrapper's per-user ring
  under `$XDG_STATE_HOME/nicely/mem/<key>` and travel in `WANT`. Two changes make them shared:
  - the wrapper sends its stable history key in `WANT`, separately from the display label, which
    can differ;
  - the server folds `task` events by that key into its own ring in `/var/lib/nicely`. When that
    ring holds runs for the key, the server re-derives the task's sizing from it. For that, the
    wrapper also sends its declared want, before any local sizing. Otherwise the `WANT`'s own
    history applies, as today.
- **Shared history ships after system mode works.** Queuing doesn't depend on it.

### 8. Restart recovery is in the first version

A restarted shared server hurts every developer at once, so recovery ships with it. Restart
recovery rests on the grant the server committed, and the kernel verifies it. It does not rely on
the cgroup limits:
- `cpu.max` is `max` under `NICELY_CPU_LIMIT=none`;
- `memory.max` is a cap above the grant, or unset when memory wasn't declared.

1. **Grant journal.** Before sending `GRANT`, the server writes an entry to a journal in
   `/var/lib/nicely`. The entry records:
   - the request id and `UserId`;
   - the wrapper's `ProcKey`;
   - the full granted CPU width, not the current, sample-adjusted millicores;
   - the host and container memory reservations.
   
   Later writes add the slice name, when the kill-handle frame is accepted, and the host
   `ProcKey` of the command's process-group leader. A lease that grows journals its larger root
   reservation before the server issues the extra tokens. The server deletes the entry when it releases
   the capacity.
2. **Restore before admitting.** On start, before admitting anything, the server restores each
   journal entry whose work is still alive, and drops the rest. Work counts as alive if either of
   these holds:
   - its slice exists under that user's `user@<uid>.service` and is populated;
   - its wrapper's `ProcKey`, or its command group leader's, is alive. The server runs in the host
     pid namespace, so this check is sound there.
   
   This covers grants whose command hasn't started yet, and tasks without a slice.
3. **Running wrappers re-attach.** Each running wrapper watches its upward socket with a reader
   thread, so it sees the server's EOF at once, even when the task is quiet. It reconnects and
   sends `ATTACH`, carrying its task id and slice, and its `cgroup.kill` descriptor again. The
   server matches `ATTACH` to a journal entry by task id, `UserId` and `ProcKey`, verifies the
   descriptor as in section 4, and adopts the task. Adoption is idempotent. A held-open socket then
   covers the task again.
4. **Grant replay.** A wrapper keeps its request id across hand-off and requeue. A `WANT` gets a
   restored entry's grant replayed, rather than queueing behind its own reservation, only when it
   matches that entry on request id, `UserId` and `ProcKey`: the same ownership check as `ATTACH`.
   A wrapper that received `GRANT`, but never the registration acknowledgement, re-sends its
   kill-handle frame on reconnect before it spawns.
5. **`ATTACH` is a frozen cross-version contract.** It covers every frame exchanged after `GRANT`,
   in either direction, including the reply to `ATTACH` and `DAEMON`. A running wrapper can't hand off mid-run, and upgrades are the
   usual reason the server restarts, so an old wrapper must be able to re-attach to a new server.
   Tests cover old-wrapper to new-server. If a server refuses `ATTACH`, the journal still holds
   the charge until the work is gone.
6. **Queued wrappers re-ask.** Queued wrappers re-send `WANT` (today's requeue path) with their
   original arrival time. The server takes arrivals in order after a settle window of about 2 s.
   The window affects ordering only; queued work holds no capacity.
7. **Remaining gaps, each shown in status:**
   - **Lost kill handle.** A task whose wrapper died while the server was down has no kill
     handle. It stays charged and is shown as `orphaned` until its slice empties.
   - **Leases.** Leases are not re-attached; today's docs already say they aren't preserved.
     A lease's root charge follows the restore rule in step 2: it stays journaled while the
     client or its process-group leader is alive. Borrowed slots carry no charge of their own. The client unlinks its own FIFO.
   - **Work without a slice is tracked only through process-group leaders.** That covers leases
     and tasks with no slice. Suppose the wrapper and the command's process-group leader both exit
     while the server is down. Any workers still running then go untracked, whether they are in the
     original process group or another one. The same holds when terminal job control shares the
     group. Only slices give exact recovery.

### 9. Running without a slice is loud

This shipped in the pid-namespace stream (#176). When cgroup enforcement is unavailable (no
`systemd-run`, no reachable user bus, or `NICELY_CGROUP=0`), the wrapper still asks and honours its
grant. It prints one warning (none when `NICELY_CGROUP=0` asked for it) and is marked `unscoped`:
`unscoped: true` in `nicely status --json` and in its `task` event record, and counted in
`/v1/status` `running_unscoped`.

### 10. Host load and placement

In system mode, `--status-http` `/v1/status` reports the whole host instead of one user. Because
that changes the figure's meaning, its `schema_version` is bumped from 1 to 2, and t3-placement is
checked against the new version. `nicely status --json` gains the owner's uid, so its own `schema`
field is bumped too. #175 already took that field to 2, so the multi-user bump takes it to 3.
t3-placement already consumes the endpoint through `tailscale serve`.

The owner's uid appears only in `nicely status` over the group-restricted socket. It is never in
`/v1/status`, which leaves the host over the tailnet: placement needs the load, not who owns each
task.

### 11. The seam for fairness between users

Every task carries its `UserId` in `WorldState` from the first version. The scheduler ignores it
in this phase: one queue, priority classes, backfill.

A later ADR adds a fairness policy that applies only under contention, for example an equal
share of CPU and memory per active user. That policy will read `UserId` without any protocol
change. Until then, a lone user can use the whole host.

### 12. Binaries and version skew

The service runs a binary at a system path that every user can read. The existing hand-off rules
(CONTRIBUTING, "Versions on one machine") keep server and client code matched:

- **Every wrapper that reads the system config runs the server's own binary for every compatible
  request.** It finds that binary through the server's identity file (`<socket>.identity.json`,
  beside the socket, group-readable in system mode). `nicely run` gets the same hand-off. Today it
  connects directly and sends `REQ` without a protocol field. The new `REQ` carries the protocol
  version. A wrapper that finds the server has changed version since it handed off rediscovers the
  server before retrying. Both modes have a minimum `nicely run` client version.
- **Each release bumps `PROTOCOL` if it changes frames,** rather than bumping once for the whole
  design: the descriptor passing, the kill-handle frame and the client-created FIFO each bump it.
  The frames after `GRANT`, including `ATTACH` and the kill-handle frame, are the exception
  (section 8). The kill-handle frame bumps `PROTOCOL` once, when it is introduced, and is frozen
  from then on. Both modes take the same path,
  with no legacy server-created FIFO left behind.
- **Each version gets its own path.** Hand-off checks the binary's device and inode and exits 70 on
  a mismatch, so replacing the binary in place would fail every wrapper until the service
  restarts. Each version is installed at a path of its own, and `ExecStart` names it. The old
  binary stays until the old server exits.
- **Wrapper-to-wrapper lines don't change.** Nested wrappers don't hand off, but a nested wrapper
  and its parent are the same user, and their private FIFO path is untouched.
- **A flag the server predates ends in exit 76.** A wrapper that needs such a flag can't replace a
  supervised server, so it exits [`76`](../reference.md#exit-codes), as supervised mode already
  does. Hosts upgrade the server before repositories adopt new flags.
- **Old wrappers miss the shared server.** Wrappers older than the release that reads
  `/etc/nicely/config.toml` never see the system socket. They start a per-user server outside
  the shared queue. System mode therefore has a minimum wrapper version, and repositories used on
  shared hosts must pin at least that version (supertest pins its version in
  `.config/mise/conf.d/nicely.toml`).

## Interface for host configuration (network-config)

nicely ships the mechanism. The host's configuration management provides:

- **User and group:** a `nicely` system user and group, with each developer account added to the
  group.
- **Service:** `nicely.service`, a system unit:
  - `User=nicely` and `Group=nicely`, with no capabilities;
  - `RuntimeDirectory=nicely` with `RuntimeDirectoryMode=0750`;
  - `StateDirectory=nicely` with `StateDirectoryMode=0750`. Members of group `nicely` may read
    the event record (section 7);
  - `RuntimeDirectoryPreserve=restart`;
  - `ExecStart=<versioned path>/nicely serve --supervised --status-http 127.0.0.1:9448 <serve args>`,
    with each version at its own path (section 12);
  - `Restart=always`.
- **System config:** `/etc/nicely/config.toml`, readable by every user, containing
  `socket = "/run/nicely/nicely.sock"` and `supervised = true`.
- **Tailnet:** `tailscale serve` for `127.0.0.1:9448`, so placement reads the host's
  `/v1/status`.
- **Agent sandboxes:** bubblewrap and similar sandboxes must expose all of these:
  - the `/run/nicely` directory itself, not just the socket, so that it survives a restart;
  - `/etc/nicely`;
  - the stable parent directory that holds every versioned binary, not just the current one;
  - the user's own `/run/user/<uid>`, for the bus and the slice locks.
  
  A blocked bus makes tasks run `unscoped`, which shows in status. A blocked socket is worse: tasks
  run ungoverned and invisible to the server, with only a stderr warning in the agent's log. The
  host's configuration must therefore run an acceptance check from inside each sandbox profile:
  run a governed task, and have it re-attach across a service restart that also changes the
  server's version. Then start a fresh governed task from the same sandbox, and check that it hands
  off to the new binary.
- **Switch-over:** enable system mode on a host only after Delivery steps 1–8 have shipped and the
  two-user restart test passes. Before switching, check that repositories pin at least the
  minimum wrapper version, and drain any per-user work.
- **Memory:** no per-user `MemoryMax` on developer slices. Equal `CPUWeight` per user may stay as
  a kernel backstop.

## Delivery

Small, independently reviewed PRs. The order is a dependency, not a preference.

0. **Pid-namespace hazards**, a separate stream and a prerequisite. Done: #175, #176 and #187.
   - host pids and pgids from the kernel;
   - collision-free slice names;
   - start-time checks on every kill;
   - loud `unscoped` runs.
1. **System mode plumbing:**
   - `/etc/nicely/config.toml` precedence, including over `NICELY_SOCK` and `NICELY_SUPERVISED`;
   - the socket path and group permissions on the runtime directory;
   - the identity file beside the socket;
   - liveness by connecting to the socket;
   - no autostart;
   - `UserId` from `SO_PEERCRED` recorded on tasks, events and local status, but not in
     `/v1/status`;
   - run ids scoped by `UserId`;
   - a `schema` bump for `nicely status --json` (2 to 3) and a `schema_version` bump for
     `/v1/status` (1 to 2);
   - the uid kept out of the OTel allowlist;
   - 90-day retention for system-mode event files.
2. **`nicely run` hand-off,** the same as task wrappers, before any `REQ` change.
3. **The ownership rule:** only a task's own connection controls it, and lease owners are matched
   by `UserId`. Also the README threat-model rewrite.
4. **Jobserver FIFO by descriptor passing,** in both modes.
5. **Kill handle:**
   - the kill-handle frame, acknowledged before spawn;
   - descriptor-only validation;
   - the launch gate;
   - the slice lifetime lock;
   - sampling from the validated path;
   - capacity held until the slice is empty, on every close path.
6. **The host memory budget.**
7. **Wrapper sweep** of the user's own empty slices, using the slice locks.
8. **Restart recovery:** the grant journal, the wrapper's EOF watcher, `ATTACH`, and
   arrival-ordered requeue.
9. **Shared learned history.**
10. **Docs:** a system deployment guide with an example unit, and how-it-works updated for two
    modes.

PRs 4, 5 and 6 can proceed in parallel after 3; 7 after 5; 8 after 4, 5 and 7. Hosts switch to system
mode only after 1–8 (see the interface section).

Linux integration tests run in CI's ubuntu-24.04 job, using two throwaway users created in the
job. They cover:

- two users queuing on one server;
- an orphan kill across uids;
- a lease across uids;
- a server restart with work running and work queued.

## Consequences

- One server per host sees all heavy work, so concurrent jobs from different developers queue
  instead of being reclaimed or OOM-killed, and placement gets a whole-host figure.
- No privilege is added. The server's power over a user's work is exactly the descriptors that
  user handed it.
- Orphan kills become stronger than today's process-group kill: they reach escaped children and
  containers in the slice.
- New protocol surface: descriptor passing on `REQ`, the kill-handle frame and `ATTACH`. Hand-off
  keeps descriptor passing on `REQ` free of compatibility code. `ATTACH` and the other frames after
  `GRANT` are the deliberately frozen cross-version contract.
  Each addition is checked against the kernel, and none replaces the held-open socket as the
  liveness signal.
- nicely becomes a boundary between colleagues, though not a hard security boundary. The README
  says so.
- Known gaps not visible in status, each mitigated outside nicely:
  - tasks whose sandbox hides the socket; the mitigation is the sandbox acceptance check;
  - wrappers older than the system-mode release; the mitigation is the minimum pinned version.
- Known gaps visible in status (see also section 8):
  - work restarted by a process manager outside nicely's view;
  - orphans whose wrapper died during server downtime;
  - tasks without a slice.
- Fairness between users is deferred; until then, a lone user can use the whole host, and contended
  users share first come, first served.
