# ADR 0001: layered pure-step server engine and token-ownership model

Status: accepted

## Context

`nicely serve` already has one event channel and one loop (`serve`, `Ev`), but every concern is
mixed inside it:

- `Ev` carries raw OS handles (`UnixStream`) next to domain facts (CPU wants, lease requests,
  process exits).
- The loop performs IO inline: reading process tables and memory pressure, writing sockets
  (`GRANT`, `WAIT`), signalling process groups, managing jobserver fifos, appending JSONL records,
  and calling `Instant::now()`.
- Scheduling decisions (`head`, `past_head`, `spare`, `waits_for`) are remembered across passes
  alongside domain facts. Repeated reviews of #33, #37, and #39 exposed bugs where a remembered
  decision went out of date after a pool shrink, disconnect, or reclaim.
- Nested `nicely run` requests lacked an explicit token-ownership model, leading to deadlocks on
  1-token pools (#39), gate starvation under rolling nested children, CPU double-counting across
  nested trees, and pid-reuse / post-`DONE` priority leaks.

The wire protocol, task-side CLI, monthly `events-YYYY-MM.jsonl` format, and `NICELY_LOG`
interface remain backwards compatible (with additive fields from v0.5.0 and parked PRs #41, #43,
and #45). Only the server engine is rewritten, alongside the client updates for #41 and #43.

## Decision

### 1. Observation vs. action, explicit commit, and five unidirectional layers

The engine separates **observation** from **action**, with an explicit **commit** boundary before
effect dispatch:

- **Observation is passive (Layers 0–2).** Lower layers fold raw wire frames, OS samples, and
  operation completions into a clean, deduplicated representation of world facts on a paired clock.
  Observation never makes scheduling decisions and never emits control actions directly. Late
  telemetry (`CPU`, `PEAK_MC`, `EXIT`, `OOM`, `NESTED`) is recorded cleanly before EOF rather than
  dropped at a lifecycle boundary.
- **Action depends only on the observation model, never raw wire data (Layers 3–4).** Layer 3
  consumes `&WorldState` (immutable) and re-renders a fresh `SchedulePlan` on every step—so step
  `t + 1` naturally revises step `t`'s view when better information arrives (a pool shrink, a burst
  sample, an early finish), and no derived scheduling decision is carried forward to go stale.
- **Explicit Commit before dispatch.** Immediately after Layer 3 produces `SchedulePlan`, the step
  commits the plan's capacity claims, pending async operations (`OpId`), `past_head`, `wait_by`
  accounting, and original grant decision context into `WorldState`, then Layer 4 projects the
  committed transition into `Vec<Effect>`. Because pending claims are committed synchronously inside
  `step`, a tick or arrival before an async FIFO/socket result returns can never double-spend
  capacity or issue duplicate creates.

Every piece of data is parsed once at the OS/socket boundary. Beyond Layer 0, nothing passes raw
strings, `serde_json::Value`, or untyped `u64` IDs. Distinct newtype IDs (`ConnId`, `TaskId`,
`LeaseId`, `WatcherId`, `RunId`, `OpId`, `ProcKey { pid, start_time }`) enforce at compile time
what each layer consumes. Higher layers never push derived packets back onto the input FIFO:

```
                               ┌── Observation (passive) ──┐   ┌── Action + Commit ──────────────────┐
sources ──► one FIFO ──► step: │ L0 WirePacket (batch)     │   │                                     │
(accept, readers,   ▲          │  └─► L1 Session+Decode    │   │ L3 project_schedule(&WorldState)    │
 ticker, sampler)   │          │       └─► L2 WorldState ──┼───┼──► Commit(plan, OpIds) ──► L4 Effect┼──► thin handlers
                    │          └───────────────────────────┘   └─────────────────────────────────────┘    (sockets, kill,
                    └──────────────────── WirePacket results (tagged by OpId) ◄──────────────────────────  fifos, files)
```

| Layer | Side | Consumes | Holds (carried) | Produces |
|---|---|---|---|---|
| **0. Edge / Wire** | Observation | OS sockets, timers, signals, handler results | none | `WirePacket { seq, batch_id, mono_ms, wall_ms, kind: WireKind }` |
| **1. Session + Decode** | Observation | `WirePacket` | `SessionState`: `ConnId -> ConnRole` | `DomainFact` (`TaskFact`, `LeaseFact`, `MachineFact`, `NestedFact`, `WatchFact`, `AdminFact`, `OpResult`) |
| **2. World (Facts)** | Observation | `DomainFact` | `WorldState`: tasks, leases, ownership tree, `PendingOps`, `Ctl`, latest `MachineFacts`, debt, `wait_by`, `config`, clocks | `WorldDelta` |
| **3. Decisions** | Action | `&WorldState` (immutable) | **nothing** (re-rendered every step) | `SchedulePlan`: unified queue, head + reservation + guards, reclaim/admit/grow, charges, `CapReason`, `BackfillKind`, wait reasons |
| **3b. Commit** | Commit | `&mut WorldState`, `SchedulePlan` | commits pending claims, `OpId`s, `past_head`, grant context | `CommitDelta` |
| **4. Outputs** | Action | `&WorldState`, `&WorldDelta`, `&CommitDelta`, `&SchedulePlan` | none | `Vec<Effect>` (canonical order) |

**Explicit batch boundary & paired clocks:**
- `step_batch(&mut EngineState, &[WirePacket]) -> Vec<Effect>` applies every packet sharing a
  `batch_id` through Layers 0–2 (observation), then runs Layers 3, 3b, and 4 once. Live daemons
  assign a fresh `batch_id` per dequeued packet; `sim.rs` groups equal-timestamp completions and
  arrivals under one `batch_id`. Replay honours `batch_id`, reproducing both live traces and batched
  simulator traces identically.
- The single dispatcher stamps every `WirePacket` upon dequeue/logging with `(seq, batch_id,
  mono_ms, wall_ms)` from one paired `(Instant, SystemTime)` source—never from concurrent source
  threads:
  - `mono_ms` is strictly monotonic (immune to wall-clock jumps) and drives all scheduling, overdue
    checks, `Ctl` dwell, `wait_by`, and idle-exit timers.
  - Record timestamps anchor to a task's `(arrival_mono_ms, arrival_wall_ms)` pair: `start_ms =
    arrival_wall_ms + (start_mono_ms - arrival_mono_ms)`, and `head_reserved_ms = start_ms +
    (reserved_mono_ms - start_mono_ms)` (signed offset). Thus `arrival_ms <= start_ms` holds even
    across a backwards wall-clock step.

**Compile-time packet contracts:**
- **Layer 0 (`WireKind`):**
  - `ConnOpened { conn: ConnId, peer: ProcKey }`
  - `Frame { conn: ConnId, frame: ClientFrame }` (`Want`, `Req(ReqObservation)`, `Pgid`, `Done`,
    `Cpu`, `Exit`, `Oom`, `PeakMc`, `Nested(RawNested)`, `Watch`, `Status`, `ShutdownIfIdle`,
    `Unknown`)
  - `ConnClosed { conn: ConnId }`
  - `Tick` (1 s cadence)
  - `Signal(TermSignal)` (`SIGTERM` / `SIGINT`)
  - `Sampled { op: OpId, sample: MachineSample }`
  - `FifoMade { op: OpId, lease: LeaseId, path: String }`
  - `TokensTaken { op: OpId, lease: LeaseId, n: usize }` (actual byte count read on partial I/O)
  - `TokensPut { op: OpId, lease: LeaseId, n: usize }` (actual byte count written on partial I/O)
  - `FifoRemoved { op: OpId, lease: LeaseId }`
  - `KillDone { op: OpId, target: OwnerId, killed: bool }`
  - `LeaveResult { op: OpId, outcome: LeaveOutcome }` (`Left` | `Busy` | `RestoreFailed(String)`)
  - `OpFailed { op: OpId, error: String }`
- **Layer 1 role binding & backwards compatibility:**
  - `Unknown` and `Nested` frames are **role-neutral** so existing wire compatibility holds (an
    unknown line is ignored and a `NESTED <json>` arriving before `WANT` records a typed task
    record with `kind: "task"` and `parent`, overwriting `t` and `kind` with server values and
    filling missing fields with `null`, without binding `ConnRole`).
  - `Want`, `Req`, `Watch`, `Status`, or `ShutdownIfIdle` binds `ConnRole` once. Thereafter, a
    cross-role frame (e.g., `Cpu` on a `Lease` connection) is rejected at Layer 1 and cannot be
    represented in Layer 2.
  - `Req` carries a **fresh, logged request-time ancestry observation** (`peer: ProcKey`,
    `peer_pgid: i32`, `ancestors: Vec<ProcKey>` walked all the way through PID 1, plus
    `pgrp_leader_parent: Option<ProcKey>` so reparented children still in a governed process group
    are recognised).
- **Purity enforcement:** `src/engine/` imports no `std::io`, `std::fs`, `libc`, `Instant`, or
  `SystemTime`, enforced by `clippy.toml` `disallowed-methods` and a source-check test. All maps in
  `EngineState` use `BTreeMap` for canonical iteration and deterministic effect order.

### 2. Async reconciliation (`OpId`), carried facts, and lifecycle boundaries

1. **Operation reconciliation by `OpId` (no leaked FIFOs, lost bytes, or setup leaks):**
   - Entity IDs (`ConnId`, `TaskId`, `LeaseId`) identify holders (monotonic, never reused).
   - `OpId` identifies each stateful async operation in `WorldState.pending_ops`.
   - Per-lease FIFO effects execute through a serialized per-lease handler queue (`MakeFifo` →
     `PutTokens` / `TakeTokens` → `RemoveFifo`).
   - **Setup failure & post-disconnect cleanup:** `MakeFifo` is atomic with respect to path
     creation: if `mkfifo` succeeds and opening the FIFO (or any in-handler setup) fails, the
     handler unlinks the path before posting `OpFailed`, so a failed `MakeFifo` leaves no path on
     disk. Once `FifoMade` succeeds for a multi-token grant, initial `PutTokens` is tracked in
     `pending_puts`. If the lease disconnects before `FifoMade`, or if initial `PutTokens` or
     `Send(GRANT)` fails after `FifoMade`, the lease enters `Closing`, emits `RemoveFifo` for the
     created path, and returns every unwritten or issued token to its source/pool once
     `RemoveFifo` settles. Created FIFOs are never leaked.
   - Closing a lease keeps its in-flight `PendingOps` accountable until `RemoveFifo` and any
     in-flight `Kill` settle.
2. **Stale scheduling decisions cannot exist:**
   - Derived state (`head`, `reservation`, `spares`, `waits_for`, `cap_reason`, `backfill_kind`) is
     never carried in `WorldState`.
   - Carried historical facts are explicitly named:
     - `past_head: Option<QueueId>` on a running task admitted as a spare-using backfill; retained
       until that `QueueId` actually leaves the queue (including across temporary priority
       displacement by a higher-class request), and honoured only when `t.past_head == Some(head)`.
     - `wait_by` on waiting tasks (`last_reason`, `last_change_mono_ms`, per-reason totals),
       charged on every step using `mono_ms`.
     - `grant_ctx` (the immutable admission snapshot persisted at grant commit for `#45` records).
     - `Ctl` and smoothed outside-load state, updated deterministically once per accepted `Sampled`
       operation (preserving warm-up, cadence, and telemetry even when feedback is disabled).
3. **Three distinct lifecycle moments:**
   - **`DONE`:** immediately revokes nesting owner eligibility (fixing #39's post-`DONE` priority
     leak). For a **task**, capacity is held until `ConnClosed` (EOF) so late `CPU`, `PEAK_MC`,
     `EXIT`, `OOM`, and `NESTED` frames arrive before sealing the record. For a **lease**, `DONE`
     revokes owner eligibility and initiates token release / FIFO teardown.
   - **`ConnClosed` (EOF):** releases task capacity (after any orphan promotion / kill settlement)
     and seals + emits the typed `TaskRecord`.
   - **Op settlement:** frees the `PendingOps` entry and settles reclaimed/returned tokens.

### 3. Unified queue and token-ownership model (#39 and #41)

Tasks and top-level leases share one priority queue:
- **`fifo` / `easy` sort key:** `(class_rank, arrival_seq)`.
- **`group` sort key:** `(class_rank, run_arrival_seq, longest_expected_desc, arrival_seq)`. A
  top-level lease acts as its own run arriving at `REQ` (with `longest_expected = None`), preserving
  longest-expected-first ordering among tasks within an older run.
  - *Amended 2026-12-14:* `longest_expected_desc` was dropped. The key is now
    `(class_rank, run_arrival_seq, arrival_seq)`, so tasks within a run go in arrival order. See
    `docs/how-it-works.md` (Runs and priority classes).

#### Ownership tree for nested requests

Every pool-charged grant is a root (`OwnerId = Task(TaskId) | Lease(LeaseId)`):

1. **Identity by `(ProcKey, active && !done)`:**
   - Owners match by `ProcKey { pid, start_time }` against request-time `ancestors` (including PID 1)
     or validated process-group relationship (`pgrp_leader_parent`).
   - Only holders with an active grant and `!done` are eligible owners. Layer 2 resolves
     `owner: Option<OwnerId>` as the nearest eligible owner.

2. **Nested `nicely run` inside a governed task (#41 — client half):**
   - Every task wrapper exports `NICELY_PARENT` (`n<pid>.sock`, preserving `sun_path` budget) and
     `NICELY_PARENT_START=<start_time>` as a pair at every nesting depth, and clears both on
     stale-parent fallback.
   - Under a live `NICELY_PARENT`, `nicely run -n N` creates a private jobserver FIFO holding
     `min(N, NICELY_CPUS) - 1` tokens (using the task's implicit token), sends nothing to the
     server, stays in its caller's process group, and runs in the task's single process tree.
   - **Non-blocking validation for older wrappers (preserving 41-6; removed in 0.11.0, where a
     parent without `NICELY_PARENT_START` is not trusted):** When `NICELY_PARENT_START`
     is absent, the client never calls `connect()` (which could block on a saturated listener). It
     performs a bounded non-connecting check: `lstat` confirms `n<pid>.sock` is a Unix socket
     (`S_ISSOCK`) owned by the current uid, the OS process table confirms `<pid>` is an ancestor
     (or process-group leader's parent), and on Linux (where readable and `st_ino <= u32::MAX`)
     uses netlink `SOCK_DIAG` (`UNIX_DIAG_VFS`) to map an open socket fd in `/proc/<pid>/fd` from
     its sockfs inode to the bound path's VFS `(dev, ino)` matching `lstat(n<pid>.sock)`. Because
     `UNIX_DIAG_VFS` carries a 32-bit inode field, any 64-bit filesystem inode (`st_ino > u32::MAX`,
     e.g. XFS) is treated as unavailable evidence—never truncated and never rejecting a live
     parent—and falls back (as on macOS or restricted `/proc`) to checking that `<pid>`'s start time
     predates the socket's `ctime` (within clock slop), documenting the clock-rollback heuristic as
     a legacy limit for wrappers predating `NICELY_PARENT_START`.
   - Governed tasks and top-level leases keep #41's `waitid(WNOWAIT)` cancellation sequence
     (signal group with `SIGTERM` while leader is an unreaped zombie, send `DONE` with a 2 s
     timeout, then reap) and dual jobserver publication (`--jobserver-fds` + `--jobserver-auth`).
   - **Accepted #41 limits (preserved explicitly):** a child inherits its caller's process group
     (which may be a shell job-control group), sibling private jobservers and nested wrappers
     inside one task each size against the task's width unless scoped by Linux `CPUQuota`, and
     `sudo` clears env (reaching the server's ancestry path if visible).

3. **Server-tracked nested leases (lease-in-lease, or legacy v0.4.1 client inside a task/lease):**
   - **Explicit slot and byte ledger (issued, pending, and delivered separated):** Each active
     lease tracks:
     - `implicit: ImplicitSlot` (`SelfHeld` | `LentTo(LeaseId)`) — the 1 non-FIFO token; never
       written to or read from a FIFO.
     - `issued_explicit: usize` — explicit tokens confirmed **delivered** into this lease's FIFO
       via `TokensPut` and not yet removed via `TokensTaken` (a client may hold any of these bytes
       outside the FIFO at any moment; `Sampled.fifo_free` is strictly an occupancy hint, never a
       ledger truth).
     - `pending_puts: BTreeMap<OpId, PendingPut { target, source, requested }>` — bytes allocated to
       an in-flight `PutTokens`, where `source` is `BorrowedFrom(OwnerId)` or `PoolRoot(LeaseId)`.
       Every terminal put result settles `op` with its actual written count `n` (`TokensPut { op,
       lease, n }`, or `OpFailed { op, .. }` treated as `n = 0` written), routed strictly by
       `target`'s own current state (disjoint branches):
       - If `target` is **active** (including a live child `G` reparented onto `P`, or promoted to
         root): the delivered `n` bytes enter `target.issued_explicit`. If `source` is
         `BorrowedFrom(owner)` (live owner), credit `owner.lent_bytes[target] += n` and return any
         unwritten `requested - n` to `owner` (if active and below target, else pool). If `source`
         is `PoolRoot(target)` (root lease or promoted child whose pending borrow was rebased on
         promotion), keep the delivered `n` on `target`'s root charge and release the unwritten
         `requested - n` directly to the **pool** (reducing `target`'s root charge by `(requested -
         n) * 1000 mc`).
       - If `target` is **`Closing` or retired**: **do not** recreate `parent.lent_bytes[target]`;
         settle all `requested` bytes (`n` written to the closing FIFO + `requested - n` unwritten)
         into `target`'s closing FIFO teardown ledger so they return **exactly once** to `source`'s
         current live accounting destination (`owner` if `BorrowedFrom(owner)` is active and below
         target, else pool) when `FifoRemoved` settles.
     - `pending_takes: BTreeMap<OpId, PendingTake { from, purpose, max }>` — in-flight reads where
       `TakePurpose` is `ReclaimToPool` | `TransferToChild(LeaseId)` | `FundChildImplicit(LeaseId)`.
       `TokensTaken { op, lease, n }` deducts `n` from `from.issued_explicit` and settles each read
       byte **exactly once** (never crediting `lent_bytes` until `TokensPut` confirms delivery!).
     - `lent_bytes: BTreeMap<LeaseId, usize>` — delivered explicit bytes currently held in each
       child's FIFO, plus `lent_implicit_from_explicit: BTreeMap<LeaseId, ()>` for any 2nd+ child
       whose implicit slot was funded by a real byte taken from this parent's FIFO.
   - **Immediate 1-token start & multi-token / 2nd-child funding:**
     - If `owner` is a **lease** with `implicit == SelfHeld`: `child` is admitted immediately at
       **1 token** by committing `owner.implicit = LentTo(child)` (0 FIFO IO, 0 extra pool charge;
       works on a 1-token pool, after a 2→1 shrink, and when a 4-token parent's FIFO is empty). If
       `child` wants `k > 1`, `step` arms `TakeTokens { op, lease: owner, max: k - 1 }` with
       `TakePurpose::TransferToChild(child)`.
     - If `owner.implicit` is already lent to `C1` and a 2nd child `C2` waits in `owner`'s local
       queue on a multi-token `owner`: `step` may arm `TakeTokens(max: 1,
       FundChildImplicit(C2))` from `owner`'s FIFO. Only after `TokensTaken(1)` physically removes
       1 byte does `C2` start at 1 token, recorded in `owner.lent_implicit_from_explicit` (when
       `C2` closes, that byte returns via `PutTokens(owner, 1)` if `owner` is active and below
       target, else to the pool—whereas closing `C1` returns `owner.implicit = SelfHeld` with **no**
       `PutTokens`). If `C1` closes before the take returns, `C2` immediately receives `owner.implicit`
       and the pending take is cancelled/reconciled by `OpId`.
     - **Queue-first settlement on `TokensTaken`:** When `TokensTaken { op, lease, n }` arrives,
       those `n` bytes remain charged to the subtree as unassigned in-transit tokens until routed
       (so the subtree does not appear falsely at target before routing). Layer 3 evaluates the
       subtree's **projected holdings** (`current_held + in_transit_n`) against unified queue demand
       first: if `projected_subtree_total > subtree_target` (due to involuntary debt or a higher/
       older blocked queue head), `min(n, projected_excess)` bytes route directly to the **pool /
       unified queue**, and only the remaining bytes forward to the child (`PutTokens` /
       `FundChildImplicit`).
     - Armed blocking takers are cancelled by `CancelTaker { lease }` (unblocking via wakeup fd
       and reconciling any byte read during cancellation by its `OpId`).
     - Because a POSIX FIFO cannot observe whether a parent is actively running on its implicit
       slot, a hard CPU ceiling across non-cooperative callers relies on synchronous nesting or OS
       scope enforcement.
   - **Legacy client inside a task owner (backing integer charge at lending time):**
     - A legacy v0.4.1 `nicely run` inside a task borrows `k = min(want, task.width)` slots.
     - If `task.charge_mc < k * 1000` (e.g., a 50 mc learned-peak task of width 2), `step` raises
       `task.charge_mc` to `k * 1000` at lending time (bounded by `task.width * 1000`, booking any
       shortfall over `pool_mc` as explicit `legacy_borrow_debt_mc`, excluded from spendable
       capacity and repaid first).
   - **Concurrent siblings and progress boundary:**
     - Each owner keeps a stable FIFO **owner-local queue** for nested requests when its implicit
       slot is already lent.
     - Progress is guaranteed for (a) synchronous recursive chains of any depth on pools `>= 1` and
       (b) independent concurrent siblings serialized through the owner-local queue (or funded by
       spare explicit bytes of a multi-token owner).
     - An owner-local waiter may also be funded by the global queue **only** when it reaches the
       front of the normal queue without violating FIFO/EASY head protection (never bypassing a
       blocked head, preventing 39-U3's rolling-child starvation).
     - Barrier-coupled siblings under an exhausted 1-token owner behind a blocked head are
       explicitly **unsupported** without cooperative slot handoff or wider owner grant (consistent
       with 1-token POSIX jobserver semantics).
   - **Mutually exclusive closing, backing-aware splicing, orphan promotion, and cancellation:**
     - When an owner `C` closes, `step` freezes `C`'s pending transfers first. In the **same commit**,
       `C`'s implicit slot and **every** surviving direct child of `C` are handled atomically:
       - If `C.implicit == SelfHeld`: return `C`'s implicit slot to `P` according to its backing
         (if `P.implicit == LentTo(C)`, set `P.implicit = SelfHeld`; if `C` is in
         `P.lent_implicit_from_explicit`, remove it and emit `PutTokens(P, 1)` or return to pool).
       - If `C.implicit == LentTo(G)` (intermediate close in `P -> C -> G`): **do not** free `P`'s
         slot; splice `G` into `P` using `C`'s exact backing (if `P.implicit == LentTo(C)`, set
         `P.implicit = LentTo(G)`; if `C` is in `P.lent_implicit_from_explicit`, replace `C` with
         `G` in `P.lent_implicit_from_explicit`, leaving `P.implicit` untouched!), and set
         `G.owner = Some(P)`.
       - **Reparent ALL surviving direct children of `C` (including `G` if `G` also holds explicit
         bytes):** in the same commit, move every entry in `C.lent_implicit_from_explicit` and
         `C.lent_bytes` into `P.lent_implicit_from_explicit` / `P.lent_bytes`, set
         `child.owner = Some(P)` for every surviving direct child, and retire `P`'s old backing
         entries for `C` (`P.lent_bytes.remove(&C)`, `P.lent_implicit_from_explicit.remove(&C)`).
         For unsettled `PendingOps`, reparent the **accounting destination** to `P` while preserving
         the original `OpId` and **physical FIFO endpoint** so late completions settle against the
         right FIFO.
       - When a root `P` closes with surviving children: in the same commit, promote all surviving
         direct children to roots (`child.owner = None`), transferring `P`'s already-backed
         committed charge exactly once, and **rebase** every `PendingPut { target: child, source:
         BorrowedFrom(P), .. }` to `source: PoolRoot(child)` backed by `child`'s promoted root
         charge (so late partial settlements keep delivered bytes on `child` and release unwritten
         bytes directly to the pool). **Promotion never increases committed charge (`sum_after <=
         sum_before`).**
     - **Cancellation through descendants and explicit charge-release rules:** If the server cancels
       an owner (`Kill`), cancellation propagates recursively through all live descendants
       (including spliced children). Terminal conditions for releasing a lease's charge are (with
       `FifoRemoved` awaited **only** when a FIFO was created for that lease):
       1. **Never granted with no in-flight `MakeFifo`** (closed while waiting): release pending
          commitment immediately (no `FifoRemoved` or `KillDone` awaited).
       2. **Closed while `MakeFifo` is unresolved (`Opening { op }`):** hold the commitment until
          `MakeFifo` either reports rollback (`OpFailed` → release immediately) or completes
          (`FifoMade` → suppress `GRANT`, emit `RemoveFifo`, and release once `FifoRemoved` settles).
       3. **Closed after `FifoMade` and before `GRANT` is sent (initial `PutTokens` in flight):**
          enter `Closing`, **suppress `Send(GRANT)`**, enqueue `RemoveFifo` behind the in-flight
          `PutTokens` on the per-lease FIFO worker, reconcile the terminal put settlement (whether
          `TokensPut { n }` or `OpFailed` with `n = 0`) against the closing FIFO ledger, and hold
          the commitment until both put settlement and `FifoRemoved` complete (returning all tokens
          once).
       4. **Clean close after grant** (`DONE` / clean EOF, never cancelled): release charge once
          `FifoRemoved` settles if a FIFO was created, or immediately if no FIFO was created (no
          `KillDone` awaited).
       5. **Cancelled with registered `pgid`:** emit `Kill`; hold charge until `KillDone` settles
          AND (if a FIFO was created) `FifoRemoved` settles.
       6. **Cancelled after `GRANT` before `PGID` arrived:** hold charge until `ConnClosed` (EOF)
          settles AND (if a FIFO was created) `FifoRemoved` settles; if `PGID` arrives before EOF,
          emit `Kill` immediately and also await `KillDone`.
     - **Group signaling:** On Linux kernels supporting `pidfd_send_signal` with
       `PIDFD_SIGNAL_PROCESS_GROUP` (Linux 6.9+), signal the pinned process group through `pidfd`;
       on earlier Linux kernels and macOS, revalidate `ProcKey` (and `pidfd` liveness where
       available) immediately before `killpg(SIGTERM)` and document the residual POSIX TOCTOU gap,
       pre-`PGID` client crash, and `SIGTERM`-ignoring processes (#46) as legacy limits.

#### Scheduling pass order and explicit #39 choices

Each Layer 3 `SchedulePlan` runs three strict sub-passes over `&WorldState`:

1. **Unified Reclaim:** Derive reclaim demand from the **entire** unified queue plus debt—not
   lease-only water-filling:
   - Reserve capacity for involuntary debt, blocked task heads, and a **1-token floor** for each
     eligible waiting lease in queue order; distribute any remaining lease capacity by class weight.
   - Reclaim physically recoverable idle explicit FIFO bytes (`issued_explicit - in_flight_takes`)
     from **whichever holder currently holds them** (parent OR nested child) whenever a subtree's
     total exceeds its current target, while always preserving every active holder's 1 implicit
     slot and bytes currently checked out by workers.
   - `Sampled.fifo_free` only guides `TakeTokens`; reclaimed capacity becomes spendable **only** on
     `TokensTaken`, which restarts the unified queue walk before `Grow`.
2. **Unified Queue Walk:** Walk waiting tasks and top-level leases in priority order:
   - **FIFO:** Stop at the first entry that cannot fit (intentionally reversing parked #39 limit
     L1 so younger leases cannot starve a FIFO head).
   - **EASY / group:** Compute both `honoured` and `real` timelines over running tasks (with
     expected ends) and running leases (unknown end, `order = 2`). If a running lease's holdings
     prevent the head from fitting even after all running tasks end, no backfill or `Grow` is
     permitted (39-12, 39-13, L7). Every admitted task or lease backfill debits **both** guards
     (`spare` and `unused`, in millicores and MB) before the next candidate is evaluated.
   - **Interactive credit:** An interactive request ranks ahead of a lower-class head and may draw
     interactive reserve even if that delays the lower-class head (explicitly preserving L3). An
     interactive request behind an older interactive head borrows only what that head's guards
     leave (39-5, 39-14).
   - **Zero-charge borrowing vs. #39 legacy tests:** Legacy nested requests still get admitted and
     complete (39-21/22/23/28), while accounting assertions change from negative overbooking (`free
     = -1/-2`) to conservation (`free >= 0` outside reserve/shrink/ratchet/legacy-upgrade debt).
3. **Grow:** Top up already-running leases (`granted >= 1`) only from free capacity remaining
   **after** the queue walk, strictly bounded by what any blocked head leaves (`0` in FIFO with a
   blocked head; head-guard spare/unused in EASY/group). `Grow` never admits a waiting lease.

### 4. Learned fractional CPU accounting and V0 parity

`--cpus N` (or `min..max`) continues to set the integral worker count (`{cpus}`, `GRANT`). The
pool and guards count millicores (`pool_mc = pool_cpus * 1000`).

- **Additive wire key:** Wrappers send optional `peak_mc=<u64>` on `WANT` (max 1 s peak across the
  last 10 clean runs, alongside `cores=`/`cap=`/`model=`). Older wrappers omit `peak_mc=` and fall
  back to whole-width charging (`w * 1000`).
- **Single shared candidate function (`pool::decide_mc`) with exact `V0Whole` parity:**
  Used by FIFO shares/clamps, EASY/group placements, both guards, and record replay, parameterized
  explicitly by `PolicyBounds::Fifo` vs. `PolicyBounds::EasyOrGroup`:
  - **`PolicyBounds::Fifo` oversized-minimum clamp (ported verbatim from v0.5.0 `clamped()`):**
    Let `credit = if rank == 0 { reserve } else { 0 }`, `declared = cpu_min.min(nominal +
    credit).max(1)`, and `mem = mem_fixed + declared * mem_per_worker`. Whenever `cpu_min > pool +
    credit || mem > mem_budget`, the clamped grant is `cpus = declared.min(pool + credit)` and
    `mem = mem.min(mem_budget)`, admitted as soon as free CPU (plus `credit`) and free memory fit
    that clamped grant (recording `cap_reason: "pool"` or `"memory_funded"` plus the effective
    `nominal`/`credit`/`declared` inputs).
  - **`PolicyBounds::EasyOrGroup` width range (ported verbatim from v0.5.0 `widths()`):**
    Let `used = hist_cap.map_or(cpu_max, |c| (c.ceil() as usize).max(cpu_min))`. Width bounds are
    `hi = cpu_max.min(used).min(nominal).min(pool).max(1)` and `lo = cpu_min.min(hi)` (capped at
    `pool`, never `pool + reserve`; interactive credit widens available room, not `hi`).
  - **FIFO share rule (preserved verbatim from `pool::fit`):** Share **free** capacity evenly with
    the `behind` requests waiting after this candidate (`share_cpus = free_cpus / (behind + 1)`
    for `V0Whole`, NOT dividing `pool` across already-running work). Thus with 1 worker active on
    an 8-CPU pool (`free = 7`) and 1 `1..8` waiter (`behind = 0`), it gets **7** workers.
  - **Charge function:**
    ```
    charge_mc(w, peak_mc, rule) = match rule {
        V0Whole => w * 1000,
        V1Peak  => peak_mc.map_or(w * 1000, |p| (w * 1000).min(ceil50(p).max(50))),
    }
    ```
  - Under `V0Whole`, `charge_mc(w) <= avail_mc` is identical to `w <= floor(avail_mc / 1000)`,
    matching v0.5.0 byte for byte.
  - Under `V1Peak`, worker width `w` is chosen in `eff_min..=eff_max` (respecting declared/pool/
    history/memory caps and FIFO share `share_mc = avail_mc / (behind + 1)` floored at
    `charge_mc(eff_min)`) such that `charge_mc(w) <= avail_mc` (signed `free_mc` plus interactive
    reserve where eligible) and memory fits. For example, with `450 mc` free and a `2..4` task
    whose `peak_mc = 400 mc`, `charge_mc(2..=4) = 400 mc <= 450 mc`, so it fits at its memory/share
    capped width without needing `2000 mc` free.
- **Burst ratchet & accounting guarantee:** While a task runs, any sample with `cpu_mc > charge_mc`
  raises `charge_mc` on the spot to `min(width * 1000, ceil50(cpu_mc))`, booking excess over
  `pool_mc` as involuntary debt repaid ahead of new ordinary admissions (interactive reserve
  remains governed by its explicit credit cap). This is an **accounting guarantee**, not an
  instantaneous OS cap between 1 s samples (unscoped work bursting between samples is reconciled on
  the next sample; Linux `CPUQuota` caps width).
- **Staged rollout in the same PR:** The rewrite first lands at `V0Whole` and proves exact parity
  against v0.5.0 tests and `sim.rs`, then `V1Peak` lands as dedicated commits in the same PR.

### 5. Self-contained sampling contract (fixing #39's CPU double-counting)

`Effect::SampleMachine { op, snapshot_roots, run_pids }` freezes the exact root set using
`ProcKey { pid, start_time }` (never bare PIDs, preventing PID reuse from substituting a different
tree). The sampler handler computes a single coherent interval `[t_start, t_end]` using monotonic
endpoints and per-`ProcKey` `(own_cpu, reaped_cpu)` snapshots:
- **`ours_mc`:** Disjoint union `U` of all PIDs belonging to any root in `snapshot_roots` (each PID
  counted once, never double-counted across nested trees).
- **Multi-generation subtree reaped-counter reconciliation:** For each `p` in `U(t_end)`:
  - If `p` was in `U(t_start)`: `delta_own(p) = (own_end - own_start).max(0)` and `delta_reaped(p)
    = (reaped_end - reaped_start).max(0)`.
  - If `p` is newly present in `U(t_end)`: contributes `own_end(p) + reaped_end(p)`.
  - A process `d` in `U(t_start)` is considered **exited** only if its `ProcKey` is absent from the
    **full OS process table** at `t_end` (not merely absent from `U(t_end)`, so a descendant that
    escaped or was reparented outside `P`'s tree while still alive is never subtracted from `P`'s
    reaped delta!). For each exited `d`, walk its `t_start` parent pointers upward (cycle-guarded)
    to its **nearest surviving ancestor** `a` in `U(t_end)` and subtract `d.own_start +
    d.reaped_start` once from `delta_reaped(a)` (clamped at 0). Because each alive process's
    `own_start + reaped_start` at `t_start` is disjoint, multi-generation reaping (`C` reaps `G`,
    then `P` reaps `C` within one interval) subtracts both baselines exactly once. Where a
    disappeared process was reparented out of `U` and also exited before `t_end`, reaper attribution
    is an OS estimate (exact where a Linux cgroup `cpu.stat` counter is used).
- **`yielding_mc`:** macOS background/maintenance QoS CPU over `[t_start, t_end]` strictly
  **outside** that same governed PID union `U` (unreadable `EPERM` processes count as competing, as
  in v0.5.0).
- **`per_root`:** Subtree CPU/RSS per root in `snapshot_roots` (using the same reaped
  reconciliation).
- **`run_liveness`:** Liveness of tracked run-owner PIDs (for deterministic `run_finish`).

Because `Sampled { op, sample }` is self-contained for its frozen `snapshot_roots`, Layer 1 folds
it without reading mutable Layer 2 roots. Each accepted `Sampled` interval **finalizes immediately**
when `Ctl` consumes `competing_mc` (never stalling feedback for a late wrapper frame):
- If a task wrapper's final `CPU <ms>` arrives **before** the interval's `Sampled` is accepted,
  Layer 2 stores `final_cpu_ms` on the closing task (without precomputing a delta). When that next
  `Sampled { op, sample }` is accepted with interval `dt_ms`, Layer 2 checks whether the task is
  disjoint from all other surviving governed roots in the sampled union (i.e., not nested inside
  another surviving governed root whose reaped-child counter could already include the wrapper's
  CPU):
  - When unambiguous (disjoint root): compute `uncounted_ms =
    final_cpu_ms.saturating_sub(last_sampled_cpu_ms + sample_interval_cpu_ms_for_task)`, credit
    `uncounted_ms * 1000 / dt_ms` into `ours_mc` once (clamped at `busy_mc`), and mark
    `final_cpu_ms` consumed.
  - When another surviving governed root's sampled union may already include that wrapper/reaper's
    CPU (ambiguous attribution): **skip** the `ours_mc` tail credit (still recording
    `TaskRecord.cpu_ms` verbatim) so the union never double-counts.
- If a task wrapper's final `CPU <ms>` arrives **after** `Sampled` already finalized the interval,
  it still populates `TaskRecord.cpu_ms`, while the already-finalized interval is not retroactively
  rewritten (the unobserved tail of an unscoped root reaped between polls without a surviving
  governed ancestor or cgroup `cpu.stat` counter is explicitly treated as an OS sampling estimate,
  matching v0.5.0). `per_root` updates only live/closing tasks.

### 6. Effects (`engine::Effect`) and thin handlers

| Effect | Handler |
|---|---|
| `Send { conn, frame: ServerFrame }` | serialises typed frame (`GRANT`, `WAIT`, `STATUS` text + EOF, `WATCH` snapshot, `BYE`, `BUSY`, `ERR`); failure posts `OpFailed` + `ConnClosed` |
| `Close { conn }` | shuts down the socket |
| `Kill { op, target, pgid, leader }` | uses Linux `pidfd_send_signal(PIDFD_SIGNAL_PROCESS_GROUP)` where available (Linux 6.9+), else revalidates `ProcKey`/`pidfd` before `killpg(SIGTERM)`, posts `KillDone` |
| `MakeFifo`, `PutTokens`, `TakeTokens`, `ArmTaker`, `CancelTaker`, `RemoveFifo` (all tagged `op`) | serialized per-lease fifo worker; reports actual byte counts (`FifoMade` / `TokensTaken` / `TokensPut` / `FifoRemoved`) or `OpFailed` (settling `op` with `n = 0` bytes on zero-write/read failure) |
| `SampleMachine { op, snapshot_roots, run_pids }` | coherent OS snapshot with full `(own + reaped)` reconciliation; posts `Sampled` |
| `Record(EventRecord)` | appends typed record struct to monthly `events-YYYY-MM.jsonl` |
| `DebugLog(DebugLine)` | appends structured line to `NICELY_LOG` when set (preserving existing contract) |
| `Publish(StatusLine)` | updates last-20 ring buffer and watcher queues |
| `StartWatch { conn, initial: Snapshot }` | sends initial snapshot first, then starts watcher writer |
| `Leave { op, requester }` | under the start lock, **moves the socket aside (`rename(sock, aside)`) first**, then checks `Door` (accepted non-exempt connections + backlog; preserving v0.5.0's `live.take()` exemptions for `WATCH` connections and the `SHUTDOWN_IF_IDLE` requester so neither keeps the server busy); on quiet removes `aside`, sends `BYE` to `requester`, removes identity, **retains the start lock open through server exit**, posts `LeaveResult(Left)`; on busy renames `aside` back to `sock`, sends `BUSY`, posts `LeaveResult(Busy)`; if rename-back fails, posts `LeaveResult(RestoreFailed)` and the engine enters `Draining` (finishes active connections, releases locks, exits cleanly) |

### 7. Input log, deterministic replay, #45 decision context, and OTel

- **Input segments:** `$XDG_STATE_HOME/nicely/inputs-YYYY-MM-DD-<instance>-<seq>.jsonl` files
  use `0600` permissions. Rotation happens between scheduler batches, after one hour or 64 MiB
  of input packets, whichever comes first. The active segment is protected from the 14-day
  cleanup. A failed rotation keeps appending to the previous segment and retries.
- **Checkpoint header:** The first JSON row contains `kind: "checkpoint"`, checkpoint and packet
  schema versions, scheduler version, the source revision when supplied by the build, daemon
  instance, capture time in Unix milliseconds, and the first packet's sequence number. Its
  `state` object is the engine state immediately before that packet's batch. The state encoding
  is internal and versioned. It includes pending operation IDs, with their outcomes supplied by
  subsequent input rows. Live descriptors, worker threads and buffers stay in the runtime.
- **Deterministic replay:** `nicely replay PATH` can start at any segment and steps logged
  `WirePacket`s grouped by `batch_id`. It also reads older traces that start with a
  `ServerStart` header. The replay oracle compares serialized `Vec<Effect>` intents in canonical
  order. Replay reproduces scheduler decisions offline.
- **#45 decision context as typed structs:** Monthly `events-YYYY-MM.jsonl` keeps `server_start`,
  `run_start`, `run_finish`, `task` (including nested task records with `parent`—never a new
  `nested` kind), and `sample` as strongly typed structs with explicit `null` for unknown
  `Option<T>` fields—no `json!` blobs. `TaskRecord` persists the full grant snapshot
  (`pool_at_grant`, `free_at_grant`, `free_mc_at_grant`, `behind`, `room_cpus`, `room_mc`,
  `mem_room_mb`, `mem_budget_mb`, `mem_floor_cpus`, `share`, `cap`, `cap_reason`, `backfill_kind`,
  `head_reserved_ms`, `hist_peak_mc`, `charge_mc`, `charge_rule_version`, `model` capped to 10
  runs) so `the_granted_width_follows_from_the_record_alone` holds in both `V0Whole` and `V1Peak`.
  - **`cap_reason` rule:** `declared` means `cpus_max < cpus_nominal`. When `cpus_max >=
    cpus_nominal` and no other limit binds, `cap_reason` is `none` even when interactive reserve
    makes `room_cpus > cpus_nominal`.
- **OTel:** Existing Collector `filelog` pipeline and privacy checks (`tests/otel/check.py`) stay
  focused on `events-YYYY-MM.jsonl`. Engine step/effect `tracing` spans are zero-cost when off;
  opt-in export (`NICELY_OTEL_TRACES_FILE`, `0600`, bounded payload) writes OTLP-JSON trace lines to
  a separate file (shipping spans requires adding an OTLP-JSON trace receiver to the Collector).
  *Removed in 0.11 (#253): the Collector recipe, its check and the span export had no user.*
- **Replaying v0.4.x / v0.5.0 `events` traces:** Converter builds an approximate `WirePacket`
  stream tagged as approximate. Lease holdings are missing, arrivals are reconstructed, samples are
  ten seconds apart, and task finishes stay fixed at their historical timestamps. Use these traces
  to inspect admissions and invariants. Comparing policy wait time requires replaying the same
  workload to completion under each policy.

### 8. Client-side parked PRs (#41 and #43)

- **#41:** Rebuilt per Section 3.
- **#43 (autostart default `nicely`):** Ported with five hardening fixes:
  1. **Per-socket authoritative identity:** `<sock>.identity.json` written atomically under the
     start lock and removed under the lock on clean exit, eliminating the two-socket read-then-unlink
     race while keeping legacy `server.json` updated for older clients (`server.json` removed in
     0.11.0).
  2. **Handoff to the actual winner:** If `start(candidate)` hits exit 75 and connects to an
     incumbent, select the handoff binary from the incumbent's per-socket identity (not blindly
     `candidate`), preserving the one-hop rule.
  3. **Bounded failure marker (both lookup and launch):** Always check for a live socket first.
     Key the short-lived marker (15 s TTL) by `(sock, "lookup_failed", mise_env_hash,
     mise_config_mtimes)` when `mise which` fails/times out, or `(sock,
     candidate_exe_dev_ino_mtime, config_hash)` when a candidate fails to start, so concurrent
     waiters behind `s.start` do not repeat delays serially while any live socket or tracked
     config/binary change recovers immediately (untracked mise config changes wait out the 15 s TTL).
  4. **Strict version & loaded-image executable identity (server launch AND wrapper handoff):**
     `identity::newer` parses one complete line (rejecting `\n`/`\r` anywhere, including after
     `-`/`+` suffixes). Per-socket identity records the server's own **loaded main image**
     `(exe_dev, exe_ino)` captured without reopening the pathname—via `fstat("/proc/self/exe")` on
     Linux and `PROC_PIDREGIONPATHINFO` on the mapped main executable image on macOS—alongside
     `pid`/`version`/`protocol`/`exe`.
     - **Server launch:** On Linux direct-exec (non-scoped), pin the validated executable by open fd
       (`O_RDONLY | O_CLOEXEC`, probing and launching via `fexecve` / `/proc/self/fd/<fd>`). On
       Linux `systemd-run --scope` (which waits for the scope job and closes non-standard inherited
       fds before `execvp`, creating a full spawn-to-exec swap window) and macOS (no `fexecve`),
       re-verify `(dev, ino)` before `spawn()`, verify after connecting that the connected peer PID
       (`SO_PEERCRED`/`LOCAL_PEERPID`) matches `identity.pid` and that `identity`'s loaded
       `(exe_dev, exe_ino)` is present and matches the probed candidate (if unavailable or
       mismatched, refuse handoff to the candidate and fall back to the client's own binary), and
       document the spawn-to-exec replacement window as an accepted OS limit.
     - **Every wrapper handoff (including to an incumbent server):** Validate the executable actually
       used for the wrapper handoff against the verified server's loaded `(exe_dev, exe_ino)`
       without relying on the replacement binary to cooperate. On Linux, open `identity.exe`
       (`O_RDONLY | O_CLOEXEC`), confirm `fstat(fd)` matches `(exe_dev, exe_ino)`, and `fexecve(fd,
       ...)` directly so the path cannot be swapped before exec. On macOS (no `fexecve`), spawn the
       candidate suspended **in its own process group** (`posix_spawn` with
       `POSIX_SPAWN_START_SUSPENDED | POSIX_SPAWN_SETPGROUP`, `pgroup = 0`, so a shell `SIGCONT` to
       the caller's process group cannot resume the unverified child early), independently inspect
       the stopped child's loaded main image via `PROC_PIDREGIONPATHINFO` before it executes any
       instruction, and resume only on an exact `(exe_dev, exe_ino)` match:
       - If the caller owns a controlling terminal (`tcgetpgrp(tty_fd) == caller_pgrp`), transfer
         foreground ownership to `child_pid` with `tcsetpgrp(tty_fd, child_pid)` (masking `SIGTTOU`)
         **before** sending `SIGCONT`, recording `transferred_tty = true`, so interactive commands
         like `nicely top` do not stop on `SIGTTIN`/`SIGTTOU`.
       - Supervise `-child_pid` (preserving stdio, forwarding `SIGINT`/`SIGTERM`/`SIGHUP`/`SIGQUIT`
         when not terminal-driven, and propagating exit status/signal). On child stop (`WIFSTOPPED`)
         or exit, restore `tcsetpgrp(tty_fd, caller_pgrp)` **with `SIGTTOU` masked, and only if
         `transferred_tty` succeeded and `tcgetpgrp(tty_fd) == child_pid`** (so a background job
         never steals the terminal from an unrelated foreground job). On child stop, mirror the
         stop to the parent shell; on subsequent `SIGCONT` (e.g., `fg`), recheck
         `tcgetpgrp(tty_fd) == caller_pgrp` before re-transferring foreground ownership (with
         `SIGTTOU` masked) and sending `SIGCONT` to `-child_pid`.
       - If metadata is unavailable or mismatched, `SIGKILL` and reap the stopped child, refuse
         handoff, and run with the original client binary instead.
  5. **Explicit compatibility notes:** Carry forward 43-U1 (pre-#43 wrappers treat exit 75 as
     ungoverned fallback) and gate all `NICELY_TEST_*` hooks to debug/test builds
     (`cfg(debug_assertions)`), resolving 43-U4.

### 9. Verification: safety invariants, bounded progress, parity, and OS tests

- **Step-level safety invariants (`proptest`, checked after every generated step):**
  1. Conservation: `sum(root.charge_mc) <= pool_mc + reserve_mc + debt_mc` and `used_mem <= budget`.
  2. Debt discipline: promotion never increases committed charge; ordinary top-level admission never
     increases involuntary debt.
  3. Ownership & FIFO accounting: `implicit`, `issued_explicit`, `pending_puts`, `pending_takes`,
     `lent_bytes`, and `lent_implicit_from_explicit` reconcile with zero leaked FIFOs, zero
     double-lent implicit slots, zero stranded children pointing at closed owners, zero recreated
     retired backing on late `TokensPut`, and zero double-allocated bytes; no `DONE`/inactive owner
     confers nesting priority; charge release follows the exact six terminal conditions in Section 3
     (including holding an unresolved `MakeFifo` until rollback `OpFailed` or `FifoMade ->
     RemoveFifo -> FifoRemoved`, suppressing `GRANT` and holding through put settlement (`TokensPut`
     or `OpFailed` with `n = 0`) + `FifoRemoved` when closed post-`FifoMade`/pre-`GRANT`, awaiting
     `FifoRemoved` only if a FIFO was created, and `KillDone` only if a `Kill` was emitted for a
     registered `pgid`).
  4. At-most-once `GRANT` per task or lease; no state mutation for unowned/dead `OpId`s.
  5. Canonical byte-for-byte replay of `Vec<Effect>` intents (including `batch_id` boundaries).
- **Bounded progress scenarios (fake deterministic executor with explicit completion/delivery
  assumptions):** 1-token nested chains (including 2→1 shrink and 3-deep `P->C->G` with
  intermediate close), empty-FIFO multi-token lending, 2nd-child explicit-byte implicit funding,
  partial FIFO reads/writes, setup failures after `FifoMade`, cancellations before/after
  `FifoMade`/`GRANT`/`PGID`, rolling nested replacements vs. queued gate (39-U3),
  displaced-and-restored head (`past_head`), younger lease non-overtaking (39-U4), and the
  documented two-sibling barrier boundary.
- **Simulator parity (`src/sim.rs`):** Uses `step_batch` with equal-timestamp `batch_id`s to prove
  exact parity with the v0.5.0 baseline table under `V0Whole`, then adds `V1Peak` timed-sample runs
  measuring burst debt, repayment, competing work, and reservation movement.
- **Real OS e2e tests (Linux & macOS):** Existing `tests/` suite unchanged, plus ported #39/#41/#43/#45
  regressions covering PID 1, `ProcKey`, saturated-listener older wrappers (41-6), process groups,
  `waitid(WNOWAIT)`, backpressure, older wrappers, and 39-U7's quoted binary path + kill-and-reap
  timeout cleanup.

### 10. Deleted

- `Ev`, the monolithic `serve` match loop, and `Server`'s raw `UnixStream`s, `File`s, `tx`,
  `clock`, and `os_avail_mb`.
- `last_cpu` inside the engine (moved to the sampler handler), the 20 ms busy loop, and `Instant`
  arithmetic in scheduling/idle exit.
- `machine::fixed()` branches inside scheduling logic (tests feed `MachineSample` directly).

## Consequences

- Every scheduling decision is deterministic, reproducible from records, and replayable from a
  per-instance `inputs-*.jsonl` stream.
- Pending capacity commitments, `OpId` reconciliation, and separated implicit/issued/pending token
  ledgers eliminate async double-spending, leaked FIFOs, double-lent slots, and orphan charge
  inflation.
- Rescheduling runs on every delivered batch and every 1 s tick (rather than a 20 ms poll), so
  time-based transitions take effect within 1 s.
- Keeping `NICELY_LOG`, monthly `events-YYYY-MM.jsonl` (including `kind: "task"` for nested
  records), atomic start-lock-held `Leave`, and additive wire keys preserves backwards
  compatibility with existing wrappers, tools, and Collector pipelines.
