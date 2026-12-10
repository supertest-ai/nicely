# Live Status Page & iOS Widget

`nicely serve` can serve a read-only, mobile-first status page (`GET /`) and a matching JSON
projection (`GET /v1/top`) alongside the existing `GET /v1/status` endpoint, so you can check one
or more build servers from an iPhone or browser.

The status page and `/v1/top` are **off by default**. Running `nicely serve --status-http ADDR`
alone serves only `GET /v1/status` and returns `404` for `/`, `/v1/top`, `/v1/peers`, the web app
manifest, and the icon. Pass `--status-page` explicitly to enable them.

## Enabling the status page

Start the server with `--status-http` (loopback only) and `--status-page`:

```sh
nicely serve --supervised --sched group --feedback \
  --status-http 127.0.0.1:9448 \
  --status-page
```

To show multiple hosts on one page, pass `--status-http-peer URL` (repeatable) on each host with
the `https://` origin of every peer you want rendered alongside it. Configure peers mutually so
either host's page can fetch the other's `/v1/top`:

```sh
# On tkol:
nicely serve --supervised --sched group --feedback \
  --status-http 127.0.0.1:9448 \
  --status-page \
  --status-http-peer https://orchestra.bicorn-sirius.ts.net:9448

# On orchestra:
nicely serve --supervised --sched group --feedback \
  --status-http 127.0.0.1:9448 \
  --status-page \
  --status-http-peer https://tkol.bicorn-sirius.ts.net:9448
```

Peer URLs must be `https://` origins with no path beyond `/` (no query string, fragment, or
userinfo). The server sends `Access-Control-Allow-Origin: <origin>` and `Vary: Origin` on
`/v1/top` **only** when the request `Origin` exactly matches a configured `--status-http-peer`;
otherwise it sends no CORS headers (never `*`). With no `--status-http-peer` flags, CORS is
completely off.

## What a reader can see (and what is omitted)

All endpoints on `--status-http` are **strictly read-only** (`GET` and `HEAD` only; all other
methods return `405`). Enabling `--status-page` exposes task and run labels to anyone who can
reach the listener.

`GET /v1/top` serves an allowlisted projection (`PublicTop`), **not** the full internal `Snapshot`.
Every field exposed by `/v1/top` (and rendered on `/`) is listed below:

- **Host & machine figures:**
  - `schema`, `version` (nicely package version), `host` (short hostname), `t_ms` (snapshot Unix
    timestamp in ms), `sched` (`fifo` | `easy` | `group`).
  - `cpus_nominal`, `cpus_pool`, `cpus_used`, `cpus_outside`, `cpus_competing` (optional).
  - `mem_budget_mb`, `mem_reserved_mb`, `mem_avail_mb`, `mem_ceiling_mb` (optional numeric cap;
    the cgroup path is omitted), `container_budget_mb` and `container_reserved_mb` (optional).
  - `load1`, `cores_busy_peak` (optional), `psi_cpu_pct` (optional), `mem_pressure`,
    `mem_backstop`.
- **Queue head summary (`head`, optional):**
  - `index` (0-based position in `queue`), `reservation_in_s` (optional).
- **Runs (`runs[]`):**
  - `group` (opaque sequential run number `"1"`, `"2"`, … — never the raw PID or `NICELY_GROUP`),
    `label` (`NICELY_LABEL`, else git branch name, else working directory basename), `class`,
    `done`, `running`, `queued`, `finish_in_s` (optional).
- **Running tasks (`running[]`):**
  - `group` (opaque sequential number matching `runs[].group`), `run` (same source as
    `runs[].label`), `task` (`MOON_TARGET`, else `--key`, else executable basename only), `class`.
  - `cpus`, `mem_mb` (booked host memory), `current_mb` (optional), `peak_mb`, `cores` (optional),
    `cores_now` (optional), `cores_peak` (optional), `unmeasured` (optional), `daemon_current_mb`
    / `daemon_peak_mb` / `daemon_shared` (optional), `elapsed_s`, `expected_s` (optional).
- **Queued tasks (`queue[]`):**
  - `group`, `run`, `task`, `class`, `want_cpus`, `want_mem_mb`, `need_cpus`, `need_mem_mb`,
    `elapsed_s`, `expected_s` (optional), `blocked` (reason category), `why` (scheduler capacity
    explanation in CPUs/MB/seconds), `start_in_s` (optional), `start_at_least`.

**Intentionally omitted from `/v1/top` and `/`:** command lines and argv arguments, environment
variables, full working directory paths, OS PIDs and PGIDs, T3 thread IDs, `task_id` values,
Linux cgroup paths, and usernames. (Note: if a task is launched directly in `$HOME` outside any
git repo without `NICELY_LABEL`, the directory basename fallback in `run` is the home directory's
name.)

`GET /v1/peers` (also gated by `--status-page`) returns `host`, `version`, and the configured
`peers` origin list so the page knows which peers to poll. `GET /v1/status` is unchanged and is
not affected by `--status-page` or `--status-http-peer`.

## Exposing it beyond loopback

`nicely serve --status-http` refuses non-loopback bind addresses. To reach the page from your
iPhone, front the loopback port with a **tailnet-only** `tailscale serve` mapping on its own port:

```sh
tailscale serve --bg --https=9448 http://127.0.0.1:9448
```

- **Never use `tailscale funnel`** for `--status-http` — Funnel publishes the port to the public
  internet.
- **Restrict the port with a Tailscale ACL** so only the users or devices who should see build
  host status can connect to TCP port `9448` (for example, restrict `tag:build-host:9448` to your
  own user or build-ops group in your tailnet policy).

## Add the status page to your iPhone Home Screen

1. Make sure **Tailscale** is connected on your iPhone.
2. Open your host's URL in **Safari**, for example
   `https://tkol.bicorn-sirius.ts.net:9448/`.
3. Tap the **Share** button and choose **Add to Home Screen**.
4. Tap **Add**. Launching the icon opens the status page standalone (full-screen, dark/light aware,
   polling every 2 seconds while visible and pausing in the background).

## iOS Home Screen Widget (Scriptable)

To see all of your build hosts at a glance in one Home Screen widget:

1. Install **[Scriptable](https://scriptable.app)** from the iOS App Store.
2. Open Scriptable, tap **+**, and paste the contents of
   [`contrib/ios/nicely-widget.js`](../contrib/ios/nicely-widget.js).
3. Edit the `HOSTS` array at the top of the script with your hosts' tailnet HTTPS URLs:
   ```js
   const HOSTS = [
     { name: "tkol", url: "https://tkol.bicorn-sirius.ts.net:9448" },
     { name: "orchestra", url: "https://orchestra.bicorn-sirius.ts.net:9448" },
   ];
   ```
   (The widget queries each host's `/v1/status` directly and does not require `--status-page` or
   CORS, though tapping the widget opens the first host's `/` status page.)
4. Tap the **Play** button inside Scriptable once to verify it connects (Tailscale must be on).
5. Long-press your iPhone Home Screen, tap **+**, search for **Scriptable**, and add a **Small**,
   **Medium**, or **Large** widget.
6. Long-press the new widget, tap **Edit Widget**, and set **Script** to your `nicely` script.

The widget requests a refresh roughly every 5 minutes (subject to iOS widget refresh budgets) and
shows a clear per-host unreachable state if Tailscale is off or a host is down.
