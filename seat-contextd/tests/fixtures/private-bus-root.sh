#!/bin/sh
# Called ONLY by private-bus.sh after isolated namespace creation.
set -eu
[ "$(id -u)" = 0 ] || exit 77
[ "$#" = 3 ] || exit 1
# Refuse accidental direct root execution before creating paths or mounting.
# Baselines come from the launcher before unshare, not from namespace PID 1.
isolated() {
    [ -n "$2" ] && [ "$(readlink "/proc/self/ns/$1")" != "$2" ] || {
        printf 'SKIP: fixture requires a new %s namespace\n' "$1" >&2
        exit 77
    }
}
isolated mnt "${SEAT_CONTEXTD_FIXTURE_PARENT_MNT:-}"
isolated net "${SEAT_CONTEXTD_FIXTURE_PARENT_NET:-}"
isolated pid "${SEAT_CONTEXTD_FIXTURE_PARENT_PID:-}"
isolated user "${SEAT_CONTEXTD_FIXTURE_PARENT_USER:-}"
root=$1/root
mkdir -p "$root/usr" "$root/proc" "$root/dev" "$root/fixture/manifests" "$root/etc"
chmod 700 "$root/fixture" "$root/fixture/manifests"
mount --make-rprivate / || exit 77
mount --bind /usr "$root/usr" || exit 77
mount -o remount,bind,ro "$root/usr" || exit 77
mount -t proc proc "$root/proc" || exit 77
# libdbus initializes standard streams through /dev/null even with redirected
# logs. Expose only this standard sink, never a host device tree or physical node.
touch "$root/dev/null"
mount --bind /dev/null "$root/dev/null" || exit 77
ln -s usr/lib "$root/lib"
ln -s usr/lib "$root/lib64"
ln -s usr/bin "$root/bin"
# Read-only bind executable files, rather than copying SDK/build trees.
touch "$root/fixture/seat-contextd" "$root/fixture/probe"
mount --bind "$2" "$root/fixture/seat-contextd"
mount -o remount,bind,ro "$root/fixture/seat-contextd"
mount --bind "$3" "$root/fixture/probe"
mount -o remount,bind,ro "$root/fixture/probe"
printf 'root:x:0:0:root:/fixture:/bin/sh\n' > "$root/etc/passwd"
printf 'root:x:0:\n' > "$root/etc/group"
printf '0123456789abcdef0123456789abcdef\n' > "$root/etc/machine-id"
printf '%s\n' '<busconfig><type>system</type><listen>unix:path=/fixture/bus.sock</listen><auth>EXTERNAL</auth><policy context="default"><allow own="*"/><allow send_destination="*"/><allow receive_sender="*"/></policy></busconfig>' > "$root/fixture/bus.conf"
bus_pid= daemon_pid=
cleanup() {
    [ -z "$daemon_pid" ] || kill -TERM "$daemon_pid" 2>/dev/null || :
    [ -z "$daemon_pid" ] || wait "$daemon_pid" 2>/dev/null || :
    [ -z "$bus_pid" ] || kill -TERM "$bus_pid" 2>/dev/null || :
    [ -z "$bus_pid" ] || wait "$bus_pid" 2>/dev/null || :
}
trap cleanup EXIT HUP INT TERM
chroot "$root" /usr/bin/dbus-daemon --nofork --config-file=/fixture/bus.conf > "$root/fixture/bus.log" 2>&1 &
bus_pid=$!
for i in $(seq 1 100); do
    [ ! -S "$root/fixture/bus.sock" ] || break
    kill -0 "$bus_pid" 2>/dev/null || { read -r line < "$root/fixture/bus.log"; printf '%s\n' "$line" >&2; exit 1; }
    sleep .02
done
[ -S "$root/fixture/bus.sock" ] || exit 1
chroot "$root" /fixture/seat-contextd --bus-address unix:path=/fixture/bus.sock --lock-file /fixture/context.lock --manifest-directory /fixture/manifests > "$root/fixture/context.log" 2>&1 &
daemon_pid=$!
# Allow explicit name acquisition before opening the synchronous SDK.
sleep .2
if ! chroot "$root" /usr/bin/timeout 20 /fixture/probe check unix:path=/fixture/bus.sock; then
    while IFS= read -r line; do printf '%s\n' "$line" >&2; done < "$root/fixture/context.log"
    exit 1
fi
kill -TERM "$daemon_pid"
wait "$daemon_pid"
daemon_pid=
printf '%s\n' 'PASS: isolated private-bus native context contract (no hardware acceptance)'
