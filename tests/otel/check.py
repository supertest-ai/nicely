"""Checks docs/otel against a real otelcol-contrib: python3 tests/otel/check.py OTELCOL_CONTRIB

It runs the documented configs with HOME set to a temporary directory, over
tests/otel/events.jsonl, and asserts what the recipe promises: through local.yaml's file exporter,
and through collector.yaml's own OTLP exporter and its persistent queue. NICELY_OTEL_UTS=1 adds
a run on a synthetic OS host name (Linux, root or passwordless sudo: CI sets it).
"""

import gzip
import hashlib
import http.server
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FIXTURE = REPO / "tests/otel/events.jsonl"
COLLECTOR = REPO / "docs/otel/collector.yaml"
LOCAL = REPO / "docs/otel/local.yaml"
HOST = REPO / "tests/otel/host.yaml"  # test only: the host name from OTEL_RESOURCE_ATTRIBUTES
INFO = REPO / "tests/otel/info.yaml"  # test only: logs at info, which prints the OS host name
SALT = "0123456789abcdef0123456789abcdef"
DEADLINE_S = 60
CANARY = "canary-"  # every plain label in the fixture contains it, and nothing else does

# What docs/analysis.md promises is sent: these fields, of these types, for these kinds.
LABELS = {"task", "run", "group"}
NUMBERS = {
    "t", "cpus_min", "cpus_max", "mem_per_worker_mb", "mem_fixed_mb", "est_ms", "est_mem_mb",
    "width", "mem_mb", "wait_ms", "start_ms", "duration_ms", "peak_mb", "cpu_ms", "exit", "tasks",
    "finish_ms", "cpus_nominal", "cpus_pool", "cpus_granted", "cores_busy", "cores_ours",
    "cores_outside", "cores_yielding", "mem_budget_mb", "mem_reserved_mb", "mem_avail_mb", "load1",
    "psi_cpu_pct", "running", "queued",
    # A task's decision context and peak cores.
    "arrival_ms", "free_at_grant", "pool_at_grant", "share", "cap", "room_cpus", "room_mem_mb",
    "pred_ms_at_width", "pred_ms_at_min", "knee", "head_reserved_ms", "peak_mc", "hist_cap",
    "mem_floor_cpus",
    # The pool controller's decision, in a sample.
    "pool_target", "cores_competing_ema", "pool_dwell",
    # A server's settings.
    "protocol", "pid", "reserve", "baseline", "governed_share_floor", "idle_exit_s",
    "shrink_dwell_s", "grow_dwell_s", "band", "ema_alpha",
}
BOOLS = {"ran", "backfill", "oom", "clean", "reclaimed", "mem_backstop", "feedback"}
ENUMS = {
    "class": r"interactive|gate|background",
    "enforce": r"cgroup|watchdog",
    "pressure": r"normal|warn|critical|unknown|psi [0-9]+(\.[0-9]+)?%",
    "cap_reason": r"history_peak|declared|pool|memory_funded|none",
    "backfill_kind": r"none|ends_before_head|in_head_minimum_spare|unusable_by_head",
    "pool_reason": r"nominal|competing_share|floor|band_hold",
    "sched": r"fifo|easy|group",
    "version": r"[0-9]+\.[0-9]+\.[0-9]+(-(alpha|beta|rc)\.[0-9]+)?",
}
KINDS = {"task", "run_start", "run_finish", "sample", "server_start"}
WAIT_REASONS = {"cpu", "mem", "reservation", "backstop", "priority", "unknown", "parent"}
ALLOW = {
    "task": LABELS | {
        "class", "cpus_min", "cpus_max", "mem_per_worker_mb", "mem_fixed_mb", "est_ms",
        "est_mem_mb", "enforce", "ran", "width", "mem_mb", "backfill", "wait_ms", "wait_by",
        "start_ms", "duration_ms", "peak_mb", "cpu_ms", "exit", "oom", "clean", "reclaimed",
        "arrival_ms", "free_at_grant", "pool_at_grant", "share", "cap", "cap_reason", "room_cpus",
        "room_mem_mb", "mem_budget_mb", "cpus_nominal", "pred_ms_at_width", "pred_ms_at_min",
        "knee", "head_reserved_ms", "backfill_kind", "peak_mc", "hist_cap", "mem_floor_cpus",
    },
    "run_start": {"group", "run", "class"},
    "run_finish": {"group", "run", "class", "tasks", "start_ms", "finish_ms", "duration_ms"},
    "sample": {
        "cpus_nominal", "cpus_pool", "cpus_granted", "cores_busy", "cores_ours", "cores_outside",
        "cores_yielding", "mem_budget_mb", "mem_reserved_mb", "mem_avail_mb", "load1", "psi_cpu_pct",
        "pressure", "mem_backstop", "running", "queued", "pool_target", "pool_reason",
        "cores_competing_ema", "pool_dwell",
    },
    "server_start": {
        "version", "protocol", "pid", "sched", "feedback", "reserve", "baseline", "mem_budget_mb",
        "cpus_nominal", "governed_share_floor", "idle_exit_s", "shrink_dwell_s", "grow_dwell_s",
        "band", "ema_alpha", "cpus_pool", "pool_reason",
    },
}


def is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def expected(line):
    """The attributes a fixture line must arrive with."""
    kind = line["kind"] if isinstance(line.get("kind"), str) and line["kind"] in KINDS else "other"
    out = {"kind": kind}
    for key in {"t"} | ALLOW.get(kind, set()):
        v = line.get(key)
        if key in LABELS and isinstance(v, str):
            out[key] = salted(v)
        elif key in NUMBERS and is_number(v):
            out[key] = v
        elif key in BOOLS and isinstance(v, bool):
            out[key] = v
        elif key in ENUMS and isinstance(v, str) and re.fullmatch(ENUMS[key], v):
            out[key] = v
        elif key == "wait_by" and isinstance(v, dict):
            out[key] = {r: n for r, n in v.items() if r in WAIT_REASONS and is_number(n)}
    return out


def decode(value):
    """An OTLP JSON AnyValue as plain JSON."""
    if "intValue" in value:
        return int(value["intValue"])
    if "kvlistValue" in value:
        return {kv["key"]: decode(kv["value"]) for kv in value["kvlistValue"].get("values", [])}
    if "arrayValue" in value:
        return [decode(v) for v in value["arrayValue"].get("values", [])]
    if "doubleValue" in value:
        return float(value["doubleValue"])  # OTLP JSON may write 4.0 as 4
    for k in ("stringValue", "boolValue"):
        if k in value:
            return value[k]
    return None


def salted(name):
    return hashlib.sha256((SALT + name).encode()).hexdigest()


def run_collector(otelcol, home, salt, configs, xdg=None, endpoint=None, host=None, os_host=None):
    """`host`: the host name the Collector sees through OTEL_RESOURCE_ATTRIBUTES (None: the OS's).
    `os_host`: the OS's host name, in a UTS namespace of its own (Linux, as root or with sudo -n)."""
    env = {"PATH": os.environ["PATH"], "HOME": str(home)}
    attrs = f"host.name={host}" if host is not None else None
    for name, value in (
        ("NICELY_SALT", salt), ("XDG_STATE_HOME", xdg), ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint),
        ("OTEL_RESOURCE_ATTRIBUTES", attrs),
    ):
        if value is not None:
            env[name] = str(value)
    configs = configs + ([HOST] if host is not None else [])
    args = [otelcol] + [f"--config={c}" for c in configs]
    if os_host is not None:
        # Set the namespace's host name as root, then run the Collector as ourselves.
        drop = f"setpriv --reuid={os.getuid()} --regid={os.getgid()} --clear-groups"
        args = ["unshare", "--uts", "sh", "-c", f'hostname "$0" && exec {drop} "$@"', os_host] + args
        if os.geteuid() != 0:
            args = ["sudo", "-n", "env"] + [f"{k}={v}" for k, v in env.items()] + args
    return subprocess.Popen(args, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def complete_lines(path):
    try:
        text = path.read_text()
    except FileNotFoundError:
        return []
    return text.splitlines()[: text.count("\n")]


def records(lines):
    """Each OTLP JSON line's log records, with resource attributes alongside."""
    out = []
    for line in lines:
        for rl in json.loads(line)["resourceLogs"]:
            res = {a["key"]: decode(a["value"]) for a in rl.get("resource", {}).get("attributes", [])}
            for sl in rl["scopeLogs"]:
                for lr in sl["logRecords"]:
                    attrs = {a["key"]: decode(a["value"]) for a in lr.get("attributes", [])}
                    out.append((res, attrs, lr))
    return out


def valid_lines():
    lines = FIXTURE.read_text().splitlines()
    inputs = []
    for line in lines:
        try:
            want = json.loads(line)
        except ValueError:
            continue
        if isinstance(want.get("t"), int):
            inputs.append(want)
    assert len(inputs) < len(lines), "the fixture needs lines that must be dropped"
    return sorted(inputs, key=lambda line: line["t"])


def stage(state):
    state = state / "nicely"
    state.mkdir(parents=True)
    (state / "events-2026-01.jsonl").write_bytes(FIXTURE.read_bytes())


def wait_for(p, done, what):
    deadline = time.monotonic() + DEADLINE_S
    try:
        while not done():
            assert p.poll() is None, f"collector exited {p.returncode}:\n{p.stdout.read()}"
            assert time.monotonic() < deadline, f"timed out waiting for {what}"
            time.sleep(0.05)
    finally:
        p.terminate()
        log, _ = p.communicate(timeout=DEADLINE_S)
    assert p.returncode == 0, f"collector exited {p.returncode}:\n{log}"
    return log


def assert_private(home, log, where, plain):
    """None of `plain` (strings that must never appear) in the Collector's log or its storage."""
    store = home / ".local/state/otelcol/storage"
    assert store.stat().st_mode & 0o077 == 0, f"storage directory is {oct(store.stat().st_mode)}"
    stored = b"".join(f.read_bytes() for f in store.rglob("*") if f.is_file())
    for s in plain:
        assert s not in log, f"{s!r} in the Collector's log ({where}):\n{log}"
        assert s.encode() not in stored, f"{s!r} in the storage directory ({where})"
    return stored


def assert_resource(res, host):
    """A record's resource: the host name hashed, and the OS type; nothing else."""
    assert res == {"host.name": salted(host), "os.type": res.get("os.type")}, res
    assert isinstance(res["os.type"], str), res


def check_fails_closed(otelcol, salt):
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        stage(home / ".local/state")
        p = run_collector(otelcol, home, salt, [COLLECTOR, LOCAL])
        try:
            output, _ = p.communicate(timeout=DEADLINE_S)
        except subprocess.TimeoutExpired:
            p.kill()
            raise AssertionError(f"collector with NICELY_SALT={salt!r} kept running")
        assert p.returncode != 0, f"collector with NICELY_SALT={salt!r} exited 0:\n{output}"
        assert "nicely.salt_is_required" in output, output
        assert not (home / ".local/state/otelcol/nicely.jsonl").exists()
        print(f"ok: refuses to start with NICELY_SALT={salt!r}")


def check_ships(otelcol, use_xdg, host=None):
    """Through the file export, with the real host name or `host`: each record's decoded fields are
    exactly what's allowed, so a host name that is also a field or a value can't confuse it."""
    inputs = valid_lines()
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        xdg = home / "xdg-state" if use_xdg else None
        stage(xdg or home / ".local/state")
        out = home / ".local/state/otelcol/nicely.jsonl"
        p = run_collector(otelcol, home, SALT, [COLLECTOR, LOCAL], xdg, host=host)
        log = wait_for(p, lambda: len(records(complete_lines(out))) >= len(inputs), "the file export")
        got = records(complete_lines(out))
        assert_private(home, log, "file export", [CANARY, SALT])

    assert len(got) == len(inputs), f"{len(got)} records for {len(inputs)} valid lines"
    got.sort(key=lambda r: int(r[2]["timeUnixNano"]))
    for (res, attrs, lr), line in zip(got, inputs):
        assert int(lr["timeUnixNano"]) == line["t"] * 1_000_000, (lr, line)
        assert "body" not in lr or lr["body"] == {}, f"body kept: {lr['body']}"
        assert_resource(res, host if host is not None else socket.gethostname())
        want = expected(line)
        assert json.dumps(attrs, sort_keys=True) == json.dumps(want, sort_keys=True), (
            f"\n got: {attrs}\nwant: {want}\nfrom: {line}"
        )
    where = ("XDG_STATE_HOME" if use_xdg else "HOME") + (f", host {host!r}" if host is not None else "")
    print(f"ok ({where}): {len(got)} records with exactly the allowed fields and types, nothing leaked")


class Refuse(http.server.BaseHTTPRequestHandler):
    """An OTLP endpoint that keeps every request and answers 503, so the queue keeps them too."""

    bodies = []

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        Refuse.bodies.append(body)
        self.send_response(503)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def check_queue(otelcol):
    """Through the OTLP exporter and its queue, on a host name no field or value can contain: the raw
    bytes it logs, stores and sends hold no plain label, salt or host name."""
    host = "nicelyhost" + secrets.token_hex(8)
    hashes = {v.encode() for line in valid_lines() for k, v in expected(line).items() if k in LABELS}
    hashes.add(salted(host).encode())
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Refuse)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with tempfile.TemporaryDirectory() as home:
            home = Path(home)
            stage(home / ".local/state")
            endpoint = f"http://127.0.0.1:{server.server_address[1]}"
            p = run_collector(otelcol, home, SALT, [COLLECTOR], endpoint=endpoint, host=host)
            log = wait_for(p, lambda: all(h in b"".join(Refuse.bodies) for h in hashes), "the OTLP requests")
            stored = assert_private(home, log, "OTLP queue", [CANARY, SALT, host])
            assert any(h in stored for h in hashes), "the persistent queue holds none of the records"
    finally:
        server.shutdown()
    sent = b"".join(Refuse.bodies)
    for s in (CANARY, SALT, host):
        assert s.encode() not in sent, f"{s!r} in an OTLP request"
    print(f"ok: {len(Refuse.bodies)} OTLP requests and the persistent queue hold no plain label")


def ship_on_os_host(otelcol, os_host, extra=()):
    """The shipped config, file export, on OS host name `os_host`: the raw bytes it logs, stores and
    exports, and the resource's host name."""
    inputs = valid_lines()
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        stage(home / ".local/state")
        out = home / ".local/state/otelcol/nicely.jsonl"
        p = run_collector(otelcol, home, SALT, [COLLECTOR, LOCAL, *extra], os_host=os_host)
        log = wait_for(p, lambda: len(records(complete_lines(out))) >= len(inputs), "the file export")
        got = records(complete_lines(out))
        exported = out.read_bytes()
        assert len(got) == len(inputs), f"{len(got)} records for {len(inputs)} valid lines"
        for res, _, _ in got:
            assert_resource(res, os_host)  # the detector saw the synthetic name
        assert_private(home, log, "OS host name", [CANARY, SALT, os_host])
        assert os_host.encode() not in exported, f"{os_host!r} in the export"


def check_os_host(otelcol):
    """The shipped detector's own path for the host name: on a synthetic OS host name no field or
    value contains, nothing the Collector writes holds it plain. And the check has teeth: at info,
    which logs the plain host name, it fails. It needs a Linux UTS namespace and root or
    passwordless sudo, so it runs only when NICELY_OTEL_UTS=1 asks for it (CI sets it)."""
    if os.environ.get("NICELY_OTEL_UTS") != "1":
        print("not run: the synthetic OS host name check (set NICELY_OTEL_UTS=1; CI does)")
        return
    assert sys.platform.startswith("linux"), "NICELY_OTEL_UTS=1 needs Linux: a UTS namespace"
    ship_on_os_host(otelcol, "nicelyos" + secrets.token_hex(8))
    try:
        ship_on_os_host(otelcol, "nicelyos" + secrets.token_hex(8), [INFO])
    except AssertionError as e:
        assert "in the Collector's log" in str(e), e
    else:
        raise AssertionError("the plain OS host name logged at info went unnoticed")
    print("ok: on a synthetic OS host name, nothing holds it plain; logged at info, it's caught")


def check_resource_check():
    # A host called like a value the recipe sends: hashed, it passes; plain, it's caught.
    for host in ("nominal", "feedback"):
        assert_resource({"host.name": salted(host), "os.type": "linux"}, host)
        try:
            assert_resource({"host.name": host, "os.type": "linux"}, host)
        except AssertionError:
            continue
        raise AssertionError(f"a plain host name {host!r} passed")
    print("ok: a host name is checked as the resource's field, whatever it's called")


def main():
    otelcol = sys.argv[1]
    check_resource_check()
    check_fails_closed(otelcol, None)
    check_fails_closed(otelcol, "")
    check_ships(otelcol, use_xdg=False)
    # Hosts called like a value (a pool_reason) and a field the recipe sends.
    check_ships(otelcol, use_xdg=True, host="nominal")
    check_ships(otelcol, use_xdg=False, host="feedback")
    check_queue(otelcol)
    check_os_host(otelcol)


if __name__ == "__main__":
    main()
