# ADR 0003: shared server through host configuration

Status: accepted. Supersedes [ADR 0002](0002-host-wide-server.md).

## Context

Shared Linux dev nodes have several developers, each with their own account, user manager and
agents running heavy builds. Per-user servers can't see each other, so their jobs are all admitted
and then fight in the kernel. ADR 0002 added a system mode for this; no host adopted it and #250
removed it. A spike on Ubuntu 24.04 then showed that 0.11 already works as one server for several
users, with no code for it: the per-connection uid, user-scoped runs and slice kill handles stayed.

## Decision

No new mode and no config file. A host shares one server through host configuration and settings
that already exist:

- A system unit runs `nicely serve --supervised --status-http ADDR` as a `nicely` system user, with
  `NICELY_SOCK=/run/nicely/nicely.sock` and `XDG_STATE_HOME=/var/lib/nicely`. `UMask=0007` makes
  the socket, its identity file and the events log usable by group `nicely`.
- Every developer is in group `nicely` and has linger on: each task's slice and kill handle live in
  the developer's own `user@<uid>.service`.
- `NICELY_SOCK`, `NICELY_SUPERVISED=1` and `NICELY=1` are set for every way a user's process can
  start. profile.d covers login shells only. `/etc/environment` (pam_env) covers `ssh host cmd`,
  cron and `su`. `/etc/environment.d` covers the user manager and its units. A context that misses
  them starts a private per-user server, and the host then has two governors.

The README's "One server for several users" has the unit.

## Trust model

The users are cooperative colleagues. nicely stays a scheduler, not a security boundary. Everyone in
group `nicely` can see every task: its command, pid, uid and repository, in `nicely status`, `top`,
`/v1/status` and the events log. A user outside the group can't reach the socket and runs
ungoverned.

## Accepted limits

- Restarting the server keeps the single-user behaviour: running tasks keep running but are not
  re-registered, so the new server can over-admit until they finish. Restart at an idle gap.
- A stale `NICELY_SOCK`, for example in a tmux server started before the host was configured, takes
  that user out of the shared queue: their wrappers use or start a server at the old path. Restart
  the session to pick up the new environment.
- The server stops slices and sweeps stale ones only for its own user, `nicely`. When a developer's
  wrapper dies, the kill handle still kills its work, and that developer's next task sweeps the
  empty slice unit it leaves. Work whose wrapper died while the server was down runs on, outside
  the new server's accounting, until that developer's next task.

## Consequences

- Laptops, CI build servers and every other single-user host are unchanged.
- Any code change it needs must also be right for one user, such as a wrapper sweeping its own
  user's stale slices.
