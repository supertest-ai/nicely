"""Checks docs/otel against a real otelcol-contrib: python3 tests/otel/check.py OTELCOL_CONTRIB

It runs the documented configs (collector.yaml + local.yaml) with HOME set to a temporary
directory, over tests/otel/events.jsonl, and asserts what the recipe promises.
"""

import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FIXTURE = REPO / "tests/otel/events.jsonl"
CONFIGS = [REPO / "docs/otel/collector.yaml", REPO / "docs/otel/local.yaml"]
SALT = "0123456789abcdef0123456789abcdef"
DEADLINE_S = 60
CANARY = "canary-"  # every plain label in the fixture contains it, and nothing else does

# The allowlist docs/analysis.md promises: any other field, and any kind not listed, is not sent.
LABELS = {"task", "run", "group"}
WAIT_REASONS = ("cpu", "mem", "reservation", "backstop", "priority", "unknown", "parent")
ALLOW = {
    "task": LABELS
    | {
        "class", "cpus_min", "cpus_max", "mem_per_worker_mb", "mem_fixed_mb", "est_ms",
        "est_mem_mb", "enforce", "ran", "width", "mem_mb", "backfill", "wait_ms", "start_ms",
        "duration_ms", "peak_mb", "cpu_ms", "exit", "oom", "clean", "reclaimed",
    }
    | {f"wait_by.{r}" for r in WAIT_REASONS},
    "run_start": {"group", "run", "class"},
    "run_finish": {"group", "run", "class", "tasks", "start_ms", "finish_ms", "duration_ms"},
    "sample": {
        "cpus_nominal", "cpus_pool", "cpus_granted", "cores_busy", "cores_ours", "cores_outside",
        "mem_budget_mb", "mem_reserved_mb", "mem_avail_mb", "load1", "psi_cpu_pct", "pressure",
        "mem_backstop", "running", "queued",
    },
}


def run_collector(otelcol, home, salt, xdg=None):
    env = {"PATH": os.environ["PATH"], "HOME": str(home)}
    if salt is not None:
        env["NICELY_SALT"] = salt
    if xdg is not None:
        env["XDG_STATE_HOME"] = str(xdg)
    args = [otelcol] + [f"--config={c}" for c in CONFIGS]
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
            res = {a["key"]: a["value"] for a in rl.get("resource", {}).get("attributes", [])}
            for sl in rl["scopeLogs"]:
                for lr in sl["logRecords"]:
                    attrs = {a["key"]: a["value"] for a in lr.get("attributes", [])}
                    out.append((res, attrs, lr))
    return out


def strings(value):
    """Every string in an OTLP AnyValue, map keys included."""
    if "stringValue" in value:
        yield value["stringValue"]
    for kv in value.get("kvlistValue", {}).get("values", []):
        yield kv["key"]
        yield from strings(kv["value"])
    for v in value.get("arrayValue", {}).get("values", []):
        yield from strings(v)


def flat(want):
    """A fixture line as the allowlist sees it: scalar fields, with wait_by flattened."""
    out = {k: v for k, v in want.items() if not isinstance(v, (dict, list))}
    if isinstance(want.get("wait_by"), dict):
        for reason, v in want["wait_by"].items():
            if not isinstance(v, (dict, list)):
                out[f"wait_by.{reason}"] = v
    return out


def salted(name):
    return hashlib.sha256((SALT + name).encode()).hexdigest()


def stage(state):
    state = state / "nicely"
    state.mkdir(parents=True)
    (state / "events-2026-01.jsonl").write_bytes(FIXTURE.read_bytes())


def check_fails_closed(otelcol, salt):
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        stage(home / ".local/state")
        p = run_collector(otelcol, home, salt)
        try:
            output, _ = p.communicate(timeout=DEADLINE_S)
        except subprocess.TimeoutExpired:
            p.kill()
            raise AssertionError(f"collector with NICELY_SALT={salt!r} kept running")
        assert p.returncode != 0, f"collector with NICELY_SALT={salt!r} exited 0:\n{output}"
        assert "nicely.salt_is_required" in output, output
        assert not (home / ".local/state/otelcol/nicely.jsonl").exists()
        print(f"ok: refuses to start with NICELY_SALT={salt!r}")


def check_ships(otelcol, use_xdg):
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
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        xdg = home / "xdg-state" if use_xdg else None
        stage(xdg or home / ".local/state")
        out = home / ".local/state/otelcol/nicely.jsonl"
        p = run_collector(otelcol, home, SALT, xdg)
        deadline = time.monotonic() + DEADLINE_S
        try:
            while len(records(complete_lines(out))) < len(inputs):
                assert p.poll() is None, f"collector exited {p.returncode}:\n{p.stdout.read()}"
                assert time.monotonic() < deadline, f"timed out; output so far: {complete_lines(out)}"
                time.sleep(0.05)
        finally:
            p.terminate()
            log, _ = p.communicate(timeout=DEADLINE_S)
        assert p.returncode == 0, f"collector exited {p.returncode}:\n{log}"
        got = records(complete_lines(out))
        store = home / ".local/state/otelcol/storage"
        assert store.stat().st_mode & 0o077 == 0, f"storage directory is {oct(store.stat().st_mode)}"
        stored = b"".join(f.read_bytes() for f in store.rglob("*") if f.is_file())
        assert CANARY not in log, f"a plain label in the Collector's log:\n{log}"
        assert CANARY.encode() not in stored, "a plain label in the storage directory"

    assert len(got) == len(inputs), f"{len(got)} records for {len(inputs)} valid lines"
    got.sort(key=lambda r: int(r[2]["timeUnixNano"]))
    host = salted(socket.gethostname())
    for (res, attrs, lr), want in zip(got, inputs):
        assert int(lr["timeUnixNano"]) == want["t"] * 1_000_000, (lr, want)
        assert "body" not in lr or lr["body"] == {}, f"body kept: {lr['body']}"
        assert attrs["kind"]["stringValue"] == want["kind"]
        assert res["host.name"]["stringValue"] == host, f"host.name {res['host.name']} != {host}"
        assert set(res) <= {"host.name", "os.type"}, res
        allowed = {"t", "kind"} | ALLOW.get(want["kind"], set())
        assert set(attrs) <= allowed, f"not on the allowlist: {set(attrs) - allowed}"
        want = flat(want)
        for key in LABELS & allowed:
            if isinstance(want.get(key), str):
                assert attrs[key]["stringValue"] == salted(want[key]), (key, attrs[key], want[key])
            else:
                assert key not in attrs, (key, attrs[key])
        for key in (allowed - LABELS) & set(want):
            assert key in attrs, f"{key} dropped from {want}"
        values = [s for k, v in [*attrs.items(), *res.items()] for s in (k, *strings(v))]
        leaked = [s for s in values if CANARY in s]
        assert not leaked, f"plain labels in the output: {leaked}"
    where = "XDG_STATE_HOME" if use_xdg else "HOME"
    print(f"ok ({where}): {len(got)} records, allowlist, salted hashes, nothing leaked to output, log or storage")


def main():
    otelcol = sys.argv[1]
    check_fails_closed(otelcol, None)
    check_fails_closed(otelcol, "")
    check_ships(otelcol, use_xdg=False)
    check_ships(otelcol, use_xdg=True)


if __name__ == "__main__":
    main()
