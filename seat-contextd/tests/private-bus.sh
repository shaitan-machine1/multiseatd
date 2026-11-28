#!/bin/sh
# Entire fixture runs in private user/mount/PID/network namespaces. No host bus,
# PAM, VT, device, ACL, cgroup, service or machine power effects are accessed.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
for tool in unshare mount chroot dbus-daemon; do
    command -v "$tool" >/dev/null 2>&1 || { echo "SKIP: missing $tool" >&2; exit 77; }
done
unshare -Ur true 2>/dev/null || { echo 'SKIP: user namespaces unavailable' >&2; exit 77; }
# Explicit caller-supplied binary overrides support cross-repository harness use.
daemon=${SEAT_CONTEXTD_TEST_BINARY:-$repo/target/debug/seat-contextd}
probe=${SEAT_CONTEXTD_TEST_PROBE:-$repo/target/debug/examples/contract-probe}
[ -x "$daemon" ] && [ -x "$probe" ] || {
    echo 'Build first: cargo build --workspace --bins --examples (or supply explicit fixture binaries)' >&2
    exit 77
}
fixture=$(mktemp -d "${TMPDIR:-/tmp}/seat-contextd-private.XXXXXXXX")
trap 'rm -rf -- "$fixture"' EXIT HUP INT TERM
status=0
unshare --user --map-root-user --mount --pid --fork --net \
    /bin/sh "$repo/tests/fixtures/private-bus-root.sh" "$fixture" "$daemon" "$probe" || status=$?
[ "$status" != 77 ] || {
    echo 'SKIP: mount-isolated protected routing fixture; testing context API in root user namespace only' >&2
    unshare --user --map-root-user --net \
        /bin/sh "$repo/tests/fixtures/private-bus-userns.sh" "$fixture" "$daemon" "$probe"
    exit $?
}
exit "$status"
