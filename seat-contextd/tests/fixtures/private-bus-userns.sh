#!/bin/sh
# Root-userns-only fallback for kernels refusing nested bind mounts. Tests the
# native context/master/authority API, NOT protected manifest/control routing.
set -eu
[ "$(id -u)" = 0 ] || exit 77
[ "$#" = 3 ] || exit 1
fixture=$1
address=unix:path=$fixture/bus.sock
printf '%s\n' "<busconfig><type>system</type><listen>$address</listen><auth>EXTERNAL</auth><policy context=\"default\"><allow own=\"*\"/><allow send_destination=\"*\"/><allow receive_sender=\"*\"/></policy></busconfig>" > "$fixture/bus.conf"
bus_pid= daemon_pid=
cleanup() {
    [ -z "$daemon_pid" ] || kill -TERM "$daemon_pid" 2>/dev/null || :
    [ -z "$daemon_pid" ] || wait "$daemon_pid" 2>/dev/null || :
    [ -z "$bus_pid" ] || kill -TERM "$bus_pid" 2>/dev/null || :
    [ -z "$bus_pid" ] || wait "$bus_pid" 2>/dev/null || :
}
trap cleanup EXIT HUP INT TERM
dbus-daemon --nofork --config-file="$fixture/bus.conf" > "$fixture/bus.log" 2>&1 &
bus_pid=$!
for i in $(seq 1 100); do
    [ ! -S "$fixture/bus.sock" ] || break
    kill -0 "$bus_pid" 2>/dev/null || exit 1
    sleep .02
done
[ -S "$fixture/bus.sock" ] || exit 1
"$2" --bus-address "$address" --lock-file "$fixture/context.lock" --manifest-directory "$fixture/nonexistent-manifests" > "$fixture/context.log" 2>&1 &
daemon_pid=$!
sleep .2
if ! timeout 20 "$3" check "$address"; then
    while IFS= read -r line; do printf '%s\n' "$line" >&2; done < "$fixture/context.log"
    while IFS= read -r line; do printf '%s\n' "$line" >&2; done < "$fixture/bus.log"
    exit 1
fi
kill -TERM "$daemon_pid"
wait "$daemon_pid"
daemon_pid=
printf '%s\n' 'PASS: private-bus context/master/authority API; protected routing fixture skipped'
