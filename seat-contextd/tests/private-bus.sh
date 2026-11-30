#!/bin/sh
# Entire fixture runs in private user/mount/PID/network namespaces. No host bus,
# PAM, VT, physical-device, ACL, cgroup, service or machine power effects are accessed.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
for tool in unshare mount chroot dbus-daemon readlink; do
    command -v "$tool" >/dev/null 2>&1 || { echo "SKIP: missing $tool" >&2; exit 77; }
done
unshare -Ur true 2>/dev/null || { echo 'SKIP: user namespaces unavailable' >&2; exit 77; }
# Explicit caller-supplied binary overrides support cross-repository harness use.
target_dir=${CARGO_TARGET_DIR:-$(dirname -- "$repo")/target}
daemon=${SEAT_CONTEXTD_TEST_BINARY:-$target_dir/debug/seat-contextd}
probe=${SEAT_CONTEXTD_TEST_PROBE:-$target_dir/debug/examples/contract-probe}
[ -x "$daemon" ] && [ -x "$probe" ] || {
    echo 'Build first: cargo build --locked -p seat-contextd --bin seat-contextd -p lib-seat-context --example contract-probe (or supply explicit fixture binaries)' >&2
    exit 77
}
fixture=$(mktemp -d "${TMPDIR:-/tmp}/seat-contextd-private.XXXXXXXX")
trap 'rm -rf -- "$fixture"' EXIT HUP INT TERM
status=0
SEAT_CONTEXTD_FIXTURE_PARENT_MNT="$(readlink /proc/self/ns/mnt)" \
SEAT_CONTEXTD_FIXTURE_PARENT_NET="$(readlink /proc/self/ns/net)" \
SEAT_CONTEXTD_FIXTURE_PARENT_PID="$(readlink /proc/self/ns/pid)" \
SEAT_CONTEXTD_FIXTURE_PARENT_USER="$(readlink /proc/self/ns/user)" \
unshare --user --map-root-user --mount --pid --fork --net \
    /bin/sh "$repo/tests/fixtures/private-bus-root.sh" "$fixture" "$daemon" "$probe" || status=$?
[ "$status" != 77 ] || {
    echo 'SKIP: mount-isolated protected routing fixture; testing context API in root user namespace only' >&2
    unshare --user --map-root-user --net \
        /bin/sh "$repo/tests/fixtures/private-bus-userns.sh" "$fixture" "$daemon" "$probe"
    exit $?
}
exit "$status"
