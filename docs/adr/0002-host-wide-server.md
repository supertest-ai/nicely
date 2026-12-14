# ADR 0002: one host-wide server for several Unix users

Status: proposed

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
8. `server.json` identity is read from the caller's own state directory.

A spike on the target host (Ubuntu 24.04, cgroup v2) also found pid-namespace hazards that bite
whenever a wrapper runs in a pid namespace other than the server's. Agent sandboxes do exactly
that: Claude Code's bubblewrap sandbox, and T3's per-Bash pid namespace.

- Slice names built from the local pid collide across namespaces. A collision made one
  wrapper's retry stop, and so kill, another developer's task.
- The server records namespace-local pids and pgids, and a `PGID` frame without a start time is
  signalled blindly.
- Without systemd-run, the wrapper silently runs unscoped.

Those fixes are a separate stream (see Delivery). They land first, and this design depends on them.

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
- Leases are kept even though no supertest task uses them today. Elastic pytest workers, which
  start at width 1 and grow from jobserver tokens, are the motivating future use.

**Orphan kill.**

- After creating its slice, the wrapper opens that slice's `cgroup.kill` with O_WRONLY and sends
  the descriptor with its `PGID` frame.
- If the socket closes without `DONE`, the server writes `1`, and the kernel SIGKILLs everything
  in the slice. That includes children that escaped the process group, and rootless Docker
  containers started with `--cgroup-parent` set to that slice.
- A prototype on Ubuntu 24.04 (kernel 6.8.0-64) confirmed each of these:
  - a capability-less server uid writing through alice's passed descriptor emptied her slice,
    including a double-forked `setsid` child, after the wrapper had been SIGKILLed;
  - opening the same file by path failed with `EACCES`;
  - rootless containers in the slice exited with 137.
- In kernel source, `cgroup_kill_write` performs no credential check beyond the open.
  `cgroup.procs` writes are different: they re-check using the opener's credentials, so they are
  not a cross-user lever.
- **The server checks a descriptor before keeping it:**
  - `fstatfs` reports `CGROUP2_SUPER_MAGIC`;
  - `fstat` owner equals the peer's uid;
  - the resolved path is the cgroup the task actually runs in, read from
    `/proc/<host pid>/cgroup` and under that uid's `user@<uid>.service`.
  
  A rejected descriptor is closed and logged, and the task falls back to the no-slice path.
- **Capacity release:** a kill completes only when the slice's `cgroup.events` shows
  `populated 0`, or a write returns `ENODEV` because the slice is already gone. This replaces
  "`KillDone` releases capacity whether or not the signal worked", which would let orphans run
  unaccounted.
- **Tasks without a slice** use today's start-time-checked pidfd group kill. That succeeds for
  the same uid. When it fails cross-uid, the capacity stays charged until sampling shows the
  processes gone.
- **Not covered: restart policies.** A process manager outside the slice can put work back, for
  example a container with `--restart=always`. The next sample shows the slice populated again;
  the server keeps charging it and reports it in status. Restarted work is the owner's to stop.

Unchanged: one held-open connection per task, EOF as death, the frames on the wire apart from
the additions above, the single-server `flock`, the token ledger, and the scheduling engine.

### 5. Slice cleanup belongs to the owning user

The server never stops another user's slice, because it has no route to their bus. After a
cgroup kill, the slice is empty, and an empty slice costs nothing. Each wrapper, at start, sweeps
its own uid's stale `nicely` slices: slices that are empty, or whose owning wrapper is gone. It
stops them over its own bus. Slice names come from the pid-namespace stream's collision-free
scheme, so a sweep can tell slices apart.

### 6. Sampling and memory

- **Per-task cgroup:** taken from `/proc/<host pid>/cgroup`, the kernel's own record, not from a
  path built from any uid. Any user can read cgroup v2 statistics files.
- **Memory budget:** in system mode, the budget is the host's, from `MemTotal` less a reserve, or
  `--mem-budget` when set, instead of the server's own cgroup ancestors. A lone user may be
  granted all of it. There is no per-user cap in this phase. The per-user slice `MemoryMax` that
  dev nodes used as a stopgap is removed by the host's configuration.

### 7. History

- The server's event record moves to `StateDirectory=nicely` (`/var/lib/nicely`). Every event
  carries the uid.
- In system mode, the server deletes monthly event files older than 90 days when it starts. The
  record ties task keys and timings to a person, and a developer can't delete the service user's
  files.
- The uid never leaves the host. The OpenTelemetry recipe (`docs/otel`) exports only an allowlist
  of event fields. The uid is not on it, just as the T3 thread id isn't, and the recipe's check
  (`tests/otel/check.py`) asserts that.
- Learned durations and width caps are shared by task key across users. Developers on one host
  mostly run the same repositories.
- Per-task memory history stays wrapper-side, in each user's `$XDG_STATE_HOME`, unchanged.

### 8. Restart recovery is in the first version

A restarted shared server hurts every developer at once, so recovery ships with it. The kernel
remains the source of truth:

1. **Charge live work first.** On start, before admitting anything, the server walks the
   `user@*.service` subtrees under `/sys/fs/cgroup/user.slice` for live `nicely` slices. It
   charges each one at its own `cpu.max` and `memory.max`, which are its grant.
2. **Running wrappers re-attach.** A running wrapper whose send fails reconnects and re-attaches
   with a new frame. The frame names its slice and grant and re-sends its `cgroup.kill`
   descriptor. The server verifies all of it against the kernel, as in section 4, before adopting
   the slice. A held-open socket then covers the task again.
3. **Queued wrappers re-ask.** Queued wrappers re-send `WANT` (today's requeue path) with their
   original arrival time. The server takes arrivals in order after a settle window of about 2 s.
   The window affects ordering only; queued work holds no capacity.
4. **Remaining gaps:**
   - A slice whose wrapper died while the server was down has no kill descriptor. It stays
     charged until it empties, or until its owner's next wrapper sweeps it (section 5).
   - Tasks without a slice are invisible to the walk until they re-attach. In that window, they still show up
     as CPU load the server didn't grant. With `--feedback`, the server shrinks the CPU pool it
     hands out to make room for that load.

### 9. Running without a slice is loud

This is delivered by the pid-namespace stream. When cgroup enforcement is unavailable (no
`systemd-run`, no reachable bus, or `NICELY_CGROUP=0`), the wrapper still asks and honours its
grant. It prints one warning and is marked `unenforced` in status and in the event record.

### 10. Host load and placement

In system mode, `--status-http` `/v1/status` reports the whole host instead of one user. Because
that changes the figure's meaning, its `schema_version` is bumped, and t3-placement is checked
against the new version. `nicely status --json` gains the owner's uid, so its own `schema` field is
bumped too. t3-placement already consumes the endpoint through `tailscale serve`.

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
(CONTRIBUTING, "Versions on one machine") make skew a non-issue on the wire:

- **Every wrapper that reads the system config runs the server's own binary for every compatible
  request.** It finds that binary through the server's identity file (`server.json`'s fields, kept
  as `<socket>.identity.json` beside the socket), which is group-readable in system mode.
  Server and client code therefore always match.
- **A wire change needs only a `PROTOCOL` bump, never compatibility code.** The descriptor passing
  on `REQ` and `PGID`, the client-created FIFO, and the re-attach frame bump `identity::PROTOCOL`
  to 2. Both modes take the same path, with no legacy server-created FIFO left behind.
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

The host's configuration management upgrades the server.

## Interface for host configuration (network-config)

nicely ships the mechanism. The host's configuration management provides:

- **User and group:** a `nicely` system user and group, with each developer account added to the
  group.
- **Service:** `nicely.service`, a system unit:
  - `User=nicely` and `Group=nicely`, with no capabilities;
  - `RuntimeDirectory=nicely` with `RuntimeDirectoryMode=0750`;
  - `StateDirectory=nicely`;
  - `ExecStart=<path>/nicely serve --supervised --status-http 127.0.0.1:9448 <serve args>`;
  - `Restart=always`.
- **System config:** `/etc/nicely/config.toml`, readable by every user, containing
  `socket = "/run/nicely/nicely.sock"` and `supervised = true`.
- **Tailnet:** `tailscale serve` for `127.0.0.1:9448`, so placement reads the host's
  `/v1/status`.
- **Agent sandboxes:** bubblewrap and similar sandboxes must allow `/run/nicely/nicely.sock` and
  the user's own `/run/user/<uid>/bus`. The two failures look different:
  - a blocked bus makes tasks run `unenforced`, which shows in status;
  - a blocked socket makes tasks run ungoverned and invisible to the server, with only a stderr
    warning in the agent's log.
  
  The host's configuration must therefore run `nicely status` from inside each sandbox profile as
  an acceptance check.
- **Memory:** no per-user `MemoryMax` on developer slices. Equal `CPUWeight` per user may stay as
  a kernel backstop.

## Delivery

Small, independently reviewed PRs. The order is a dependency, not a preference.

0. **Pid-namespace hazards**, a separate stream already in flight and a prerequisite:
   - host pids and pgids from the kernel;
   - collision-free slice names;
   - start-time checks on every kill;
   - loud `unenforced` runs.
1. **System mode plumbing:**
   - `/etc/nicely/config.toml` precedence;
   - the socket path and group permissions on the runtime directory;
   - the identity file beside the socket;
   - no autostart;
   - `UserId` from `SO_PEERCRED` recorded on tasks, events and local status, but not in
     `/v1/status`;
   - a `schema` bump for `nicely status --json` and a `schema_version` bump for `/v1/status`;
   - the `PROTOCOL` bump to 2, carried by the first PR that changes a frame;
   - the uid kept out of the OTel allowlist;
   - 90-day retention for system-mode event files.
2. **The ownership rule:** only a task's own connection controls it. Also the README threat-model
   rewrite.
3. **Jobserver FIFO by descriptor passing,** in both modes.
4. **Orphan kill:** the `cgroup.kill` descriptor with its validation, and capacity held until the
   slice is empty.
5. **System-mode sampling and the host memory budget.**
6. **Wrapper sweep** of the user's own stale slices.
7. **Restart recovery:** the cgroup walk, the re-attach frame, and arrival-ordered requeue.
   Depends on 4 and 6.
8. **Docs:** a system deployment guide with an example unit, and how-it-works updated for two
   modes.

PRs 3, 4 and 5 can proceed in parallel after 2.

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
- New protocol surface: descriptor passing on `REQ` and `PGID`, plus a re-attach frame, under
  `PROTOCOL` 2. Because wrappers hand off to the server's binary, this needs no compatibility code.
  Each addition is checked against the kernel, and none replaces the held-open socket as the
  liveness signal.
- nicely becomes a boundary between colleagues, though not a hard security boundary. The README
  says so.
- Known gaps not visible in status, each mitigated outside nicely:
  - tasks whose sandbox hides the socket; the mitigation is the sandbox acceptance check;
  - wrappers older than the system-mode release; the mitigation is the minimum pinned version.
- Known gaps visible in status:
  - work restarted by a process manager outside nicely's view;
  - orphans whose wrapper died during server downtime;
  - tasks without a slice.
- Fairness between users is deferred; until then, a lone user can use the whole host, and contended
  users share first come, first served.
