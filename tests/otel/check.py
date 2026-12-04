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


def run_collector(otelcol, home, salt):
    env = {"PATH": os.environ["PATH"], "HOME": str(home)}
    if salt is not None:
        env["NICELY_SALT"] = salt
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


def salted(name):
    return hashlib.sha256((SALT + name).encode()).hexdigest()


def check_fails_closed(otelcol, salt):
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        stage(home)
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


def stage(home):
    state = home / ".local/state/nicely"
    state.mkdir(parents=True)
    (state / "events-2026-01.jsonl").write_bytes(FIXTURE.read_bytes())


def check_ships(otelcol):
    inputs = [json.loads(l) for l in FIXTURE.read_text().splitlines()]
    with tempfile.TemporaryDirectory() as home:
        home = Path(home)
        stage(home)
        out = home / ".local/state/otelcol/nicely.jsonl"
        p = run_collector(otelcol, home, SALT)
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
        raw = out.read_text()
        got = records(complete_lines(out))

    assert len(got) == len(inputs), f"{len(got)} records for {len(inputs)} lines"
    got.sort(key=lambda r: int(r[2]["timeUnixNano"]))
    secrets = {socket.gethostname(), socket.gethostname().split(".")[0]}
    for (res, attrs, lr), want in zip(got, inputs):
        assert int(lr["timeUnixNano"]) == want["t"] * 1_000_000, (lr, want)
        assert "body" not in lr or lr["body"] == {}, f"body kept: {lr['body']}"
        assert attrs["kind"]["stringValue"] == want["kind"]
        assert "thread" not in attrs and "parent" not in attrs, attrs
        for key in ("task", "run", "group"):
            if key in want:
                assert attrs[key]["stringValue"] == salted(want[key]), (key, attrs[key], want[key])
                secrets.add(want[key])
        for key in set(want) - {"task", "run", "group", "thread", "parent"}:
            assert key in attrs, f"{key} dropped from {want}"
        host = res["host.name"]["stringValue"]
        assert len(host) == 64 and int(host, 16) >= 0, f"host.name not hashed: {host}"
        secrets.update(v for k, v in want.items() if k in ("thread", "parent"))
    leaked = sorted(s for s in secrets if s in raw)
    assert not leaked, f"plain values in the output: {leaked}"
    print(f"ok: {len(got)} records, timestamps, salted hashes, no thread/parent, nothing leaked")


def main():
    otelcol = sys.argv[1]
    check_fails_closed(otelcol, None)
    check_fails_closed(otelcol, "")
    check_ships(otelcol)


if __name__ == "__main__":
    main()
