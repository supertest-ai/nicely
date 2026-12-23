# ADR 0005: standing share bookings for work nicely can't measure per task

Status: accepted.

## Context

On our build hosts, nicely overbooks Docker image builds. Each build task books 4–8 GB, but most use
under 2 GB. The hosts queue work at 87–91% of the memory budget booked while about 16 GB is free.

Docker's embedded BuildKit runs a build's `RUN` steps in its own cgroup, outside the task's slice,
so nicely can't measure one build. Two builds can also share one step execution, so its cost
can't be split between them. Running BuildKit as a separate service was tried and parked. We keep
the embedded builder.

Up to 0.11, nicely can express neither of the two things we need:

- A booking held for a group of tasks rather than for any one of them. A `nicely run --mem` lease
  could stand in for it, but only while a process stays alive to hold it. The lease also holds a
  CPU token, and it gives no cap.
- A cap on how many tasks of one kind run at once. `--class` is a fixed priority
  (`interactive`, `gate`, `background`), and `--key` names a history.

## Decision

The server declares each share. A task joins a share by name:

```sh
nicely serve --share docker-build:16G:2               # NAME:MEM:MAX, repeatable
nicely --cpus 4 --share docker-build -- docker build .
```

- **Standing booking.** A share's `MEM` comes off the memory budget once, at server start. The
  share holds it whether or not a member runs, so a cold build always finds its memory. A share that
  would leave no budget for anything else, or a name given twice, stops `serve` with exit `64`.
- **Members book only their own cost.** A member is sized like any task, from its declaration or
  its history. For `docker build` that cost is the measured client, about 110 MB.
- **At most `MAX` members run.** Further members wait with reason `share`. Free slots go to members
  in queue order, so a member never passes one that arrived earlier. A member waiting for a slot is
  left out of the queue walk, so it is never the head. It holds no reservation and blocks no work
  behind it.
- **Defaults are unchanged.** A server without `--share` behaves as before. A task naming a share
  the server doesn't have is an ordinary task. Wrappers send the name as the additive `share=` wire
  key. A wrapper with `--share` won't hand off to a server older than 0.12.0. It waits to replace
  that server instead.

Size `MEM` as `MAX` times a cold build's peak, for example 2 × 8 GB.

### How the share meets real free memory

Admission uses `min(budget − bookings, available memory)`. The share sits on the budget side only.
It is never subtracted from the available memory the server samples.

- BuildKit's real use lowers available memory. Admission takes the smaller of the budget side and
  available memory and never adds them, so memory BuildKit really uses inside its share is counted
  once.
- When BuildKit uses more than its share, the excess shows in available memory. It then limits
  admission like any other use outside nicely.
- While no build runs, the budget side keeps the share free for the next build.

The engine test
`a_share_books_its_memory_once_and_real_use_inside_it_is_not_counted_again` holds this rule.

## Accepted limits

- A share holds no CPUs. Members book their own `--cpus`. On a saturated host, `--feedback` counts
  BuildKit's CPU as outside load and may shrink the pool for it. A member can also pass
  `--unmeasured`, which makes its booked CPUs offset that outside load. With `--unmeasured`, a member
  books no client memory unless it declares `--mem`.
- `mem_budget_mb` in `nicely status` and in events is the budget after shares.
- Shares come off the host budget. On macOS, while a `--container-mem` task is booked, the host
  budget is derived from physical RAM minus the Docker VM, and shares are not subtracted from it.
  The VM already holds the builds. Shares are meant for Linux build hosts.
- Shares are server flags. Changing them takes a server restart, for example with
  `nicely retire --when-idle` under a supervisor.
- A member whose wrapper dies frees its slot at once. Docker cancels the build when its client
  goes, so its builder memory is released soon after. Until then, available memory still shows that
  builder memory.
- `nicely replay --events` doesn't restore shares. Replaying an input log does.
