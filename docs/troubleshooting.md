# Versions, Handoff, and Troubleshooting

This guide explains how multiple versions of `nicely` coexist safely on one machine, how automatic
startup and binary handoff work, and how to diagnose common issues.

## Multiple versions on one machine

Different repositories and git branches often pin different `nicely` versions (for example via
`mise.toml`), while one shared server governs the machine.

When `nicely serve` starts on a socket `SOCK`, it writes **`<SOCK>.identity.json`** atomically. It
records `pid`, `version`, `protocol`, canonical `exe`, `sock`, and the server's loaded main
executable image `(exe_dev, exe_ino)` captured directly from the OS without reopening the path. The
file is removed when the server exits cleanly.

To see which server runs on the default socket, run `nicely status`, or read the file directly:
`cat "$XDG_RUNTIME_DIR/nicely-$(id -u)/nicely.sock.identity.json"` (the runtime directory falls back
to `$TMPDIR` or `/tmp`; see [Files and directories](reference.md#files-and-directories)). Releases before 0.11.0 also wrote
`$XDG_STATE_HOME/nicely/server.json`; it is no longer written or read, and a leftover copy can be
deleted.

### How a wrapper handles version differences

Before asking for a grant (and before `nicely status` or `nicely top` connects), the client checks
whether another live executable is serving the socket:

1. **Same executable:** Connect directly and send the request.
2. **Older idle server + newer wrapper:** A wrapper whose semver is strictly newer sends
   `SHUTDOWN_IF_IDLE`. If nothing is granted or waiting and no non-watcher client is connected, the
   old server replies `BYE` and exits cleanly; the newer wrapper waits for its lock to release and
   starts a new server. A **busy** server is never restarted, and neither is a supervised one
   (`nicely serve --supervised` replies `SUPERVISED`). With `supervised = true` in `config.toml`,
   the wrapper doesn't ask at all.
3. **Different executable (same/older wrapper, or busy older server):**
   - **Compatible request:** When the request uses no flag newer than the running server's version,
     the client **hands off** to the server's executable with the exact same arguments and
     `NICELY_HANDOFF` set to the server's version (stripped before `CMD` runs), so client and
     server always speak the exact same wire protocol. If that server has been replaced by another
     version by the time the handed-off binary connects, it hands off again to the new one.
     `nicely run` hands off the same way.
   - **Flag newer than the older server:** Some task-wrapper flags require a minimum server version:
     `--off-cpus` needs `0.8.6`, `--unmeasured` needs `0.8.9`, `--container-mem` needs `0.8.14`,
     `--container-mem-per-worker` needs `0.8.21`, and `--docker` needs `0.12.0`.
     If the running server is older than that version (or its version cannot be parsed), the wrapper
     **never hands off**, because the old binary would reject the flag with exit `64`. Instead, it
     prints a waiting notice to stderr:
     `nicely: server <pid> is <old-ver>, older than this request needs (<flag> ≥ <min-ver>); waiting for it to go idle to replace it`.
     It waits for the old server to go idle or exit, retires it with `SHUTDOWN_IF_IDLE`, and repeats
     the notice every 60 s so the wait never looks hung. The wait has no time limit: steady
     compatible requests from other wrappers can starve it until traffic lulls or you stop the older
     server (`kill <pid>`). If waiting is unsafe, the wrapper prints the same message ending
     `; refusing` and exits [`76`](reference.md#exit-codes). Waiting is unsafe when:
     - the server is supervised (`--supervised` or `supervised = true`);
     - the server predates `SHUTDOWN_IF_IDLE` (older than `0.2.0`); or
     - this wrapper runs inside one of the busy server's own tasks or a `nicely run` lease, which
       would self-deadlock.
   - **Verified handoff:** When `<SOCK>.identity.json` includes `(exe_dev, exe_ino)`, the
     client verifies the loaded image matches before running a single instruction of it—via
     `fexecve` on Linux, and via suspended `posix_spawn` + `PROC_PIDREGIONPATHINFO` (with foreground
     TTY handoff/restore when the wrapper leads the terminal's foreground process group with all
     three standard descriptors referring to that terminal, plus a supervisor watchdog) on macOS.
   - **Fail closed:** If the server's executable was deleted, replaced, or fails verification, the
     wrapper exits `70` with an error naming the server's PID and runs nothing. It never silently
     runs ungoverned behind a live server's back.
4. **No server listening (autostart):** Racing wrappers serialize on `<SOCK>.start`. If the socket
   is still down, the wrapper probes `mise which nicely` from `$HOME` (with a 5 s deadline and
   auto-install disabled) to see if the user's global default `nicely` is a newer version; if so it
   starts that binary (caching lookup or launch failures in a 15 s marker file so concurrent waiters
   do not stall serially), otherwise it starts itself. If another server wins the race (`exit 75`),
   the wrapper hands off to it. If that winner predates a flag in the request, the wrapper does not
   hand off; instead it waits to retire the older server or refuses with exit
   [`76`](reference.md#exit-codes), as described above. With `supervised = true`, the wrapper starts
   nothing: it waits up to 30 s for the supervisor to bring the server back, then runs ungoverned.
5. **Idle exit:** By default (`--idle-exit 600`), a server exits after 10 minutes with nothing
   granted or waiting and no non-watcher client connected (`nicely top` does not hold it open and
   reconnects automatically). A server whose socket file was deleted also exits once idle, even with
   `--idle-exit 0`. A supervised server never idle-exits, but still exits once idle when its socket
   file is deleted, for the supervisor to restart it.

```mermaid
flowchart TD
    start["Governed wrapper starts"] --> check{"Live server on socket?"}
    check -- "No" --> sup{"supervised = true?"}
    sup -- "No" --> lock["Acquire socket start lock"]
    sup -- "Yes" --> wait{"Server answers within 30 s?"}
    wait -- "Yes" --> connect
    wait -- "No" --> off["Run ungoverned at the off width"]
    lock --> probe{"Newer default via mise which?"}
    probe -- "Yes" --> startNew["Start default binary serve"]
    probe -- "No or failed" --> startSelf["Start own binary serve"]
    startNew --> connect["Connect and request grant"]
    startSelf --> connect

    check -- "Yes, same binary" --> connect
    check -- "Yes, other binary" --> newer{"Wrapper newer, not supervised = true, and server idle and unsupervised?"}
    newer -- "Yes (SHUTDOWN_IF_IDLE -> BYE)" --> lock
    newer -- "No (busy, supervised, or same/older)" --> flagSkew{"Request uses flag newer than server?"}
    flagSkew -- "No" --> verify{"Verify server exe image"}
    flagSkew -- "Yes, safe to wait" --> waitIdle["Print notice (every 60 s), wait for idle, retire"]
    waitIdle --> lock
    flagSkew -- "Yes, unsafe (supervised / self-deadlock)" --> refuse["Print refusing and exit 76"]
    verify -- "OK" --> handoff["Hand off with NICELY_HANDOFF=<server version>"]
    verify -- "Missing or changed" --> fail["Exit 70 (never run ungoverned)"]
```

## Troubleshooting

### My command ran ungoverned

Check what your current shell resolves:

```sh
nicely status
```

Look at the final line (`governing: on/off (...)`), or inspect with JSON:

```sh
nicely status --json | jq '.governing'
```

Common causes:

- **`governing: off (default)`:** Neither `NICELY=1` nor `govern = true` in
  `~/.config/nicely/config.toml` is set. Create `~/.config/nicely/config.toml` with `govern = true`.
- **`governing: off (NICELY=0)` (or any value other than `1`):** The environment overrides
  `config.toml`. Unset `NICELY` or set `NICELY=1`.
- **`nicely: ignoring .../config.toml: ...` on stderr:** `config.toml` has a TOML syntax error or
  wrong field type (for example `govern = "yes"` instead of `govern = true`, or `serve = [...]`
  instead of a single string). Fix the named line.
- **Worked in your terminal, ungoverned in a coding agent:** You probably set `NICELY=1` only in
  `mise.local.toml` or `.zshrc`. Move `govern = true` into `~/.config/nicely/config.toml`.
- **No server running and autostart failed:** When a governed wrapper cannot reach or start a
  server, it prints `nicely: no server at ...: running ungoverned with N CPUs`. Check
  `$XDG_STATE_HOME/nicely/serve.log` for why `nicely serve` exited. With `supervised = true` it says
  it waited for the supervised server: check the supervisor's unit (`systemctl --user status
  nicely`, or its launchd agent's or pitchfork's log).

### A task looks hung

Check the live queue before killing anything:

```sh
nicely status --brief
```

Or open the live dashboard (or print a one-shot frame in scripts and agent shells; plain `nicely top`
requires a TTY and exits `2` without one):

```sh
nicely top                 # interactive terminal dashboard
nicely top --once          # one plain-text frame (≥ 0.9.3; optional WxH, default TTY or 160x40)
```

What the `blocked by` reason means:

| Reason | What is holding the task |
|---|---|
| `cpu` | Waiting for free CPU capacity in the governed pool. |
| `cpu_feedback` | Competing outside CPU load shrank the pool (`--feedback`) below nominal; the task would fit at nominal. |
| `mem` | Waiting for host memory budget (or OS available memory), including declared `--container-mem`. |
| `container_mem` | Waiting on the macOS Docker VM container memory budget (75% of the VM's RAM), or on the initial lazy `docker info` probe. |
| `reservation` | Fits in the current room, but held behind the queue head's EASY reservation or no-backfill rule so it does not delay the head. |
| `backstop` | OS memory pressure paused new memory grants (`mem_backstop`). |
| `priority` | Fits in the current room, but a higher priority class (`interactive` or `gate`) holds the head. |
| `share` | Its `--share` already runs as many members as the server allows; it starts when a member ends. |
| `parent` | Nested task waiting for room inside its parent wrapper's grant. |

If you want earlier stderr progress messages from waiting wrappers, lower `NICELY_WAIT_EVERY`
(default `15` seconds).

### Task killed with `exceeded memory grant`

```text
nicely: killed, exceeded memory grant 400 MB (cap 656 MB, peak 702 MB)
```

`nicely` sets the hard memory cap to `max(⌊1.5·grant⌋, grant + 256)` MB (with swap disabled
on Linux) only when memory is declared (`--mem`, `--mem-per-worker`, or `--container-mem*` on a
Linux task slice).

- On the **next run** of a **measured** task, `nicely` automatically doubles the killed peak in its
  task history so the task should fit immediately without manual edits.
- **`--unmeasured` tasks:** Hard caps still apply to `CMD` when memory is declared, and OOM kills
  are never doubled automatically (see
  [Floors, hard caps, and `--unmeasured`](sizing.md#floors-hard-caps-and---unmeasured)).
- **No hard cap when undeclared:** removing `--mem` / `--mem-per-worker` turns off the hard kill cap
  and lets history size the task instead (see [Sizing Tasks](sizing.md)). If the OS kernel still
  OOM-kills an undeclared task under host-wide exhaustion, `nicely` logs
  `nicely: the kernel OOM-killed in the task (no memory declared, so no cap)` and sets `oom: false`.
- If a task's history has drifted too high or too low, inspect or delete its history file under
  `$XDG_STATE_HOME/nicely/mem/` (files are named `<sanitized-key>-<hash>`).
- To audit memory usage across all tasks, run Query 2 in
  [docs/analysis.md](analysis.md#2-memory-estimate-and-grant-against-what-was-used).

### Task stopped by `SIGTTOU`, `SIGTTIN`, `SIGSTOP`, or `SIGTSTP` (exits 145–150)

When a wrapped command stops without interactive job control, `nicely` refuses to hold its CPU and
memory grant indefinitely and prints one of these lines to stderr:

```text
nicely: child (pid 12345) stopped by SIGTTOU (background process group on controlling terminal); terminating and releasing grant
nicely: child (pid 12345) stopped by SIGSTOP; will terminate and release grant in 30s if not resumed
nicely: child (pid 12345) still stopped by SIGSTOP after 30s; terminating and releasing grant
```

`nicely` terminates the stopped child (`SIGTERM` + `SIGCONT`, escalating to `SIGKILL` after
500 ms), releases the grant immediately, excludes the run from task sizing history, records
`stopped_sig` on the local `task` event (and in `nicely top`'s Events pane), and exits
`128 + stop_sig`:

| Signal | Exit code (Linux) | Exit code (macOS) | Grace period |
|---|---|---|---|
| `SIGTTIN` | `149` | `149` | 0 s (fail fast) |
| `SIGTTOU` | `150` | `150` | 0 s (fail fast) |
| `SIGSTOP` | `147` | `145` | 30 s (fixed) |
| `SIGTSTP` | `148` | `146` | 30 s (fixed) |

Common causes and fixes:

- **Backgrounded task touching the terminal (`nicely … &`):** A job started in a background process
  group on a controlling terminal receives `SIGTTIN` on terminal reads or `SIGTTOU` on terminal
  attribute changes (such as Python `libedit` `import readline` / `pytest` or `stty`). Run it in the
  foreground, or redirect its standard descriptors away from the terminal (for example
  `< /dev/null`).
- **External `SIGSTOP` (or non-job-control `SIGTSTP`):** Resume the command with `SIGCONT` within
  30 s to let the task continue. (Interactive foreground `Ctrl-Z` / `fg` in a job-control shell
  still mirrors stops and resumes without a timeout.)

### Handoff failed: server binary missing or changed

```text
nicely: this machine's server (pid 12345, nicely 0.9.4) runs /path/to/nicely, which failed verification: loaded image mismatch ...
```

This happens when the binary that started the currently running server was rebuilt in place,
upgraded, or uninstalled (for example via `mise uninstall` or `cargo install --force`) while the
old server process stayed running.

Fix:

1. Stop the old server cleanly (wait for active runs to finish first, or check `nicely status --brief`):

   ```sh
   kill <pid>
   ```

2. Re-run your command; the next governed wrapper will auto-start a server from the current binary.

### `nicely: cannot reach server` (exit 70)

- `nicely status` does **not** auto-start a server. Start one explicitly with `nicely serve`, or
  run any governed task wrapper or `nicely run` first. A governed `nicely run` starts a server as a
  task wrapper does. It exits `70` when no server starts or answers, when the socket path is too
  long, when the server refuses the request, or when a hand-off to the server's binary fails
  verification.
- Check whether `NICELY_SOCK` points to a custom socket path that does not match the running server.
- Inspect `$XDG_STATE_HOME/nicely/serve.log` if an auto-started server failed to come up.
- If you see `socket path ... is N bytes (limit is ... bytes)`, shorten `XDG_RUNTIME_DIR`, `TMPDIR`,
  or `NICELY_SOCK` (Unix domain sockets have a ~104-byte path limit on macOS and 108 bytes on Linux).

### Nicely works in your terminal but Codex cannot reach it on macOS

Check that the daemon is already running and that both sessions use the same socket. The
connection error shows the socket path. To give a sandboxed Codex session access, use a
[Codex permission profile](https://learn.chatgpt.com/docs/permissions) that extends
`:workspace` and allows the exact Nicely socket. For example, save the following in
`$CODEX_HOME/nicely.config.toml` (default `~/.codex/nicely.config.toml`) and replace the
example path with the absolute socket path reported by Nicely.

```toml
default_permissions = "nicely"

[features]
network_proxy = true

[permissions.nicely]
extends = ":workspace"

[permissions.nicely.network]
enabled = true

[permissions.nicely.network.unix_sockets]
"/absolute/path/to/nicely.sock" = "allow"
```

Start a fresh session with `codex --profile nicely` and run `nicely status` inside it.
The network proxy enforces the socket allowlist. With no allowed domains, general network
access for shell commands stays blocked. Legacy `sandbox_mode` settings, including
`--sandbox` supplied by a launcher, take precedence over this profile. Check your Codex
configuration and how the session is launched if the profile has no effect.

### The CPU pool shrank unexpectedly (`competing load`)

CPU feedback is enabled by default (`--no-feedback` disables it) and shrinks the governed pool to
share the machine with outside work (never below half the nominal cores), only while the host is
saturated or under CPU pressure (gate in [how-it-works](how-it-works.md#4-machine-backstops)).

1. Check `nicely status --brief` or `nicely status --json` (`cpus_pool`, `cpus_nominal`,
   `cpus_outside`, `cpus_competing`).
2. If `cpus_competing` stays high while the machine looks idle, find the outside work (`top`, or
   Activity Monitor) and stop or reschedule it.
3. If that load is steady and you want the governed pool to ignore it, turn feedback off with
   `--no-feedback` in `config.toml`'s `serve` line (or `NICELY_SERVE_ARGS` when `serve` is unset).
   `--baseline` and `nicely sample` were removed in 0.11.

### Linux systemd scope issues

`nicely` uses `systemd-run --user --scope` on Linux when `systemd-run` is on `PATH` and the user bus
at `/run/user/<uid>/bus` exists.

- In containers or headless sessions without a systemd user manager, tasks run without a scope
  (the 200 ms memory watchdog still applies when memory is declared) and each prints one warning
  naming what's missing; auto-started servers run directly. Set `NICELY_CGROUP=0` to run so
  without the warning. `nicely status --json` marks such tasks `unscoped`.
- If you want worker counts governed without a hard kernel `CPUQuota` ceiling, set
  `NICELY_CPU_LIMIT=none`.
