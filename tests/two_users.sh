#!/usr/bin/env bash
# Two Unix users on one host-wide server (ADR 0002, Delivery: the Linux two-user job). Makes
# throwaway users, so it runs as root on a disposable host only (CI's ubuntu-24.04 job):
#
#   sudo tests/two_users.sh target/debug/nicely
#
# - a server running as its own `nicely` user, with no capabilities, in system mode;
# - alice and bob, each with their own systemd user manager, in group `nicely`.
#
# It checks that an orphan alice's task leaves behind is killed through her slice's kill handle
# after her wrapper is SIGKILLed (the server can neither signal her processes nor reach her bus),
# and that bob's queued task gets the CPUs only once her slice is empty; and that bob's lease,
# started under alice's task, is charged to the pool rather than borrowing her task's slots; and
# that each user's wrapper sweeps their own empty slices, never another user's.
set -euo pipefail

[ "$(id -u)" = 0 ] || { echo "two_users.sh: run as root on a throwaway host" >&2; exit 64; }
bin=$1
# One run at a time: runs share the users, the installed binary and $T.
exec 9>/tmp/nicely-2u.lock
flock 9
T=/tmp/nicely-2u
N=/usr/local/bin/nicely-2u

fail() { echo "two_users.sh: FAIL: $*" >&2; exit 1; }
# Waits for a condition: the command succeeds. A hang guard, not a timing assumption.
until_ok() {
	local what=$1; shift
	for _ in $(seq 600); do "$@" && return 0; sleep 0.05; done
	fail "never: $what"
}

setup() {
	getent group nicely >/dev/null || groupadd --system nicely
	id nicely >/dev/null 2>&1 ||
		useradd --system --gid nicely --no-create-home --shell /usr/sbin/nologin nicely
	for u in alice bob; do
		id "$u" >/dev/null 2>&1 || useradd --create-home --groups nicely --shell /bin/sh "$u"
		loginctl enable-linger "$u"
		until_ok "$u's user bus" test -S "/run/user/$(id -u "$u")/bus"
	done
	echo 'alice ALL=(bob) NOPASSWD: ALL' >/etc/sudoers.d/nicely-two-users
	chmod 0440 /etc/sudoers.d/nicely-two-users

	rm -rf "$T"
	install -d -m 0755 "$T"
	install -d -m 0750 -o nicely -g nicely "$T/run" "$T/lib"
	for u in alice bob; do install -d -m 0700 -o "$u" "$T/$u" "$T/state-$u"; done
	printf 'socket = "%s"\nsupervised = true\n' "$T/run/nicely.sock" >"$T/system.toml"
	chmod 0644 "$T/system.toml"
	install -m 0755 "$bin" "$N"
}

# Runs `nicely ARGS...` as USER, in system mode, with USER's own runtime directory and bus.
as_user() {
	local u=$1; shift
	local uid; uid=$(id -u "$u")
	sudo -u "$u" -H env -i PATH=/usr/local/bin:/usr/bin:/bin HOME="/home/$u" \
		XDG_RUNTIME_DIR="/run/user/$uid" XDG_CONFIG_HOME=/nonexistent XDG_STATE_HOME="$T/state-$u" \
		NICELY=1 NICELY_CGROUP=1 \
		NICELY_TEST_SYSTEM_CONFIG="$T/system.toml" NICELY_TEST_MACHINE="cpus=4,mem_avail=8000" \
		"$@"
}

serve() {
	sudo -u nicely env -i PATH=/usr/bin:/bin STATE_DIRECTORY="$T/lib" \
		NICELY_TEST_SYSTEM_CONFIG="$T/system.toml" NICELY_TEST_MACHINE="cpus=4,mem_avail=8000" \
		"$N" serve --supervised --no-feedback --charge-rule whole --pool 3 --reserve 0 --mem-budget 4000 2>"$T/serve.err" &
	server=$!
	until_ok "the server's socket" test -S "$T/run/nicely.sock"
}

status() { as_user bob "$N" status --json; }

# Lists task labels in status list $1 (running, queue).
listed() { status | python3 -c "import json,sys; print('\n'.join(str(t.get('task')) for t in json.load(sys.stdin).get('$1', [])))"; }
is_listed() { listed "$1" | grep -qx "$2"; }

cleanup() {
	pkill -9 -u alice || true
	pkill -9 -u bob || true
	if [ -n "${server:-}" ]; then
		kill "$server" 2>/dev/null || true
		# sudo exits once the server has: the next run, waiting on the lock, then finds no old
		# server that could still remove its socket.
		wait "$server" 2>/dev/null || true
	fi
}
trap cleanup EXIT

orphan_kill_across_uids() {
	local a=$T/alice uid_a; uid_a=$(id -u alice)
	# alice's task leaves an orphan outside its process group that ignores SIGTERM.
	as_user alice sh -c "echo \$\$ > $a/wrapper.pid; exec $N --cpus 2 --key 2u-orphan -- sh -c '
		printf %s \"\$NICELY_CGROUP_PARENT\" > $a/slice.tmp && mv $a/slice.tmp $a/slice
		setsid sh -c \"trap \\\"\\\" TERM; echo \\\$\\\$ > $a/orphan.tmp && mv $a/orphan.tmp $a/orphan.pid; exec sleep 300\" </dev/null >/dev/null 2>&1 &
		exec sleep 300'" 2>"$T/alice.err" &
	until_ok "alice's orphan" test -s "$a/orphan.pid"
	until_ok "alice's slice" test -s "$a/slice"
	local slice; slice=$(cat "$a/slice")
	local dir=/sys/fs/cgroup/user.slice/user-$uid_a.slice/user@$uid_a.service/$slice
	grep -qx 'populated 1' "$dir/cgroup.events" || fail "alice's slice isn't populated"
	is_listed running 2u-orphan || fail "alice's task isn't running"

	# bob needs the whole pool: he waits on alice's charge.
	as_user bob "$N" --cpus 3 --key 2u-bob -- sh -c "
		cat $dir/cgroup.events > $T/bob/seen 2>/dev/null || echo gone > $T/bob/seen" \
		2>"$T/bob.err" &
	local bob=$!
	until_ok "bob queued" is_listed queue 2u-bob

	kill -9 "$(cat "$a/wrapper.pid")"
	wait "$bob" || fail "bob's task failed: $(cat "$T/bob.err")"
	local seen; seen=$(cat "$T/bob/seen")
	[ "$seen" = gone ] || grep -qx 'populated 0' "$T/bob/seen" ||
		fail "bob got the pool while alice's slice still ran: $seen"
	local orphan; orphan=$(cat "$a/orphan.pid")
	until_ok "alice's orphan killed through her kill handle" sh -c "! kill -0 $orphan 2>/dev/null"
	echo "two_users.sh: ok: an orphan killed across uids, bob queued behind it"
}

lease_across_uids() {
	local x=$T/shared
	install -d -m 1777 "$x"
	# alice's task takes 2 of the pool's 3 CPUs and runs bob's `nicely run -n 1` under it. Once
	# granted, bob's command records the server's lease accounting: a lease of his own is charged to
	# the pool, one borrowed from alice's task is not.
	as_user alice "$N" --cpus 2 --key 2u-lease -- sh -c "
		sudo -n -u bob env XDG_RUNTIME_DIR=/run/user/$(id -u bob) NICELY_TEST_SYSTEM_CONFIG=$T/system.toml \
			sh -c '$N run -n 1 -- sh -c \"$N status > $x/at-grant.tmp && mv $x/at-grant.tmp $x/at-grant\" \
				</dev/null >/dev/null 2>$x/run.err'
		test -s $x/at-grant" </dev/null >/dev/null 2>"$T/alice.err" || fail "alice's task failed: $(cat "$x/run.err" "$T/alice.err")"
	grep -q 'granted_leases=1 ' "$x/at-grant" ||
		fail "bob's lease borrowed alice's task's slots: $(cat "$x/at-grant")"
	echo "two_users.sh: ok: a lease across uids is charged to the pool, not lent by another user's task"
}

sweep_own_slices_only() {
	local uid_b; uid_b=$(id -u bob)
	# bob's empty task slice that no wrapper holds, named above any pid.
	local name=nicely_999999999.slice
	local dir=/sys/fs/cgroup/user.slice/user-$uid_b.slice/user@$uid_b.service/$name
	as_user bob env DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$uid_b/bus" sh -c "
		busctl --user call org.freedesktop.systemd1 /org/freedesktop/systemd1 \
			org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' $name fail 0 0 >/dev/null &&
		systemctl --user start $name" || fail "bob's empty slice couldn't be made"
	test -d "$dir" || fail "bob's empty slice isn't there"
	# alice's wrapper sweeps her own slices only.
	as_user alice "$N" --cpus 1 --key 2u-sweep-alice -- true 2>"$T/alice.err" ||
		fail "alice's task failed: $(cat "$T/alice.err")"
	test -d "$dir" || fail "alice's wrapper stopped bob's slice"
	as_user bob "$N" --cpus 1 --key 2u-sweep-bob -- true 2>"$T/bob.err" ||
		fail "bob's task failed: $(cat "$T/bob.err")"
	test ! -d "$dir" || fail "bob's wrapper left an empty slice of bob's"
	echo "two_users.sh: ok: each user's wrapper sweeps their own empty slices, never another's"
}

setup
serve
orphan_kill_across_uids
lease_across_uids
sweep_own_slices_only
