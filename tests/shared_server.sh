#!/usr/bin/env bash
# Two users share one server, set up as the README's "One server for several users" says
# (ADR 0003). Run as root on a disposable Linux host with systemd and cgroup v2, with a debug
# build: sudo tests/shared_server.sh target/debug/nicely
set -euo pipefail
cd "$(dirname "$0")/.."
bin=$(realpath "$1")
sock=/run/nicely/nicely.sock
t=$(mktemp -d)
chmod 0777 "$t"

# Tasks still running at exit would hold the output open, and a failed run would never end.
trap 'pkill -u alice,bob' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
# wait_for WHAT CMD...: polls CMD until it succeeds, for up to 60 s.
wait_for() {
  local what=$1; shift
  for _ in $(seq 600); do "$@" && return 0; sleep 0.1; done
  fail "timed out waiting for $what"
}
uid() { id -u "$1"; }
# as USER CMD...: runs CMD as USER, with the environment the README puts in /etc/environment.
as() {
  local u=$1; shift
  sudo -u "$u" env XDG_RUNTIME_DIR="/run/user/$(uid "$u")" \
    NICELY_SOCK=$sock NICELY_SUPERVISED=1 NICELY=1 "$@"
}
status() { as bob nicely status --json; }
count() { [ "$(status | jq "$1")" = "$2" ]; }

install -m 0755 "$bin" /usr/local/bin/nicely
groupadd --system nicely
useradd --system --gid nicely --home-dir /var/lib/nicely --no-create-home \
  --shell /usr/sbin/nologin nicely
for u in alice bob; do
  useradd --create-home --groups nicely "$u"
  loginctl enable-linger "$u"
done
for u in alice bob; do wait_for "$u's user bus" test -S "/run/user/$(uid $u)/bus"; done
# alice's own client is a copy at another path: it must hand off to the server's binary.
install -o alice -m 0755 "$bin" /home/alice/nicely
echo "alice ALL=(bob) NOPASSWD:SETENV: ALL" >/etc/sudoers.d/shared-server-test

# The unit exactly as the README has it, on a fixed machine so verdicts don't depend on the runner.
awk '/^### One server for several users/ {s = 1} s && /^```ini/ {p = 1; next} p && /^```/ {exit} p' \
  README.md >/etc/systemd/system/nicely.service
mkdir -p /etc/systemd/system/nicely.service.d
printf '[Service]\nEnvironment=NICELY_TEST_MACHINE=cpus=4,mem_avail=8000\n' \
  >/etc/systemd/system/nicely.service.d/test.conf
systemctl daemon-reload
systemctl start nicely.service
wait_for "the shared socket" test -S $sock

# alice fills 3 of 4 CPUs. Her task, once told, starts a lease as bob from inside it.
cat >"$t/a1.sh" <<EOF
#!/bin/sh
until [ -e $t/lease.go ]; do sleep 0.1; done
sudo -n -u bob --preserve-env=NICELY_PARENT,NICELY_PARENT_START,NICELY_SOCK,NICELY \\
  nicely run -n 1 -- touch $t/borrowed 2>$t/lease.err
echo \$? >$t/lease.rc
exec sleep infinity
EOF
chmod 0755 "$t/a1.sh"
# Its stderr to a file: the SIGKILL below is meant.
as alice /home/alice/nicely --cpus 3 --key shared-a1 -- "$t/a1.sh" 2>"$t/a1.err" &
wait_for "alice's task to run" count "[.running[] | select(.uid == $(uid alice))] | length" 1
apid=$(status | jq ".running[] | select(.uid == $(uid alice)) | .pid")

# bob takes the last CPU, and his next task queues behind alice's.
as bob nicely --cpus 1 --key shared-b1 -- \
  sh -c "until [ -e $t/b1.go ]; do sleep 0.1; done; touch $t/b1.done" &
b1=$!
wait_for "bob's task to run" count '.running | length' 2
as bob nicely --cpus 2 --key shared-b2 -- touch "$t/b2.ran" &
wait_for "bob's second task to queue" count "[.queue[] | select(.uid == $(uid bob))] | length" 1
[ ! -e "$t/b2.ran" ] || fail "bob's second task ran on a full pool"

[ "$(readlink "/proc/$apid/exe")" = /usr/local/bin/nicely ] ||
  fail "alice's client did not hand off to the server's binary"
http=$(curl -sf http://127.0.0.1:9448/v1/status)
[ "$(jq '[.running, .queued]' -c <<<"$http")" = "[2,1]" ] || fail "/v1/status: $http"
# The host's governed memory covers both users' task slices.
wait_for "both users' slice memory in /v1/status" bash -c \
  "curl -sf http://127.0.0.1:9448/v1/status | jq -e '.mem_ours_nonreclaimable_mb != null' >/dev/null"

# bob's lease inside alice's task must not borrow alice's spare CPUs.
touch "$t/lease.go"
wait_for "bob's lease to end" test -s "$t/lease.rc"
[ ! -e "$t/borrowed" ] || fail "bob's lease borrowed from alice's task"

# A SIGKILLed wrapper: its work dies, its CPUs free, and the other user's task runs on.
kill -9 "$apid"
wait_for "alice's task's work to die" bash -c "! pgrep -u alice -x sleep >/dev/null"
wait_for "bob's queued task to run" test -e "$t/b2.ran"
touch "$t/b1.go"
wait "$b1" || fail "bob's running task failed"
[ -e "$t/b1.done" ] || fail "bob's running task did not finish"

# alice's next task sweeps the slice her killed wrapper left.
as alice nicely --cpus 1 --key shared-a2 -- timeout 60 \
  sh -c "until ! systemctl --user -q is-active nicely_$apid.slice; do sleep 0.1; done" ||
  fail "alice's killed wrapper's slice was never swept"
for u in alice bob; do
  wait_for "$u's slices to go" bash -c "[ -z \"\$(sudo -u $u XDG_RUNTIME_DIR=/run/user/$(uid $u) \
    systemctl --user list-units --plain --no-legend 'nicely_*.slice')\" ]"
done

# The events log is the group's: alice reads bob's task's record.
wait_for "alice to read bob's task's record" \
  as alice grep -qs shared-b1 /var/lib/nicely/nicely/events-*.jsonl
as alice nicely report --json >/dev/null || fail "alice's report did not find the server's events"
echo "PASS"
