#!/bin/sh
# No native daemon startup: the probe instantiates recording effects, a fake
# backlight catalog and a real private D-Bus server in an isolated user/net NS.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
command -v unshare >/dev/null 2>&1 && command -v dbus-run-session >/dev/null 2>&1 || exit 77
unshare -Urn true 2>/dev/null || { echo 'SKIP: isolated root user/network namespace unavailable' >&2; exit 77; }
target_dir=${CARGO_TARGET_DIR:-$(dirname -- "$repo")/target}
probe=${SEAT_POWERD_TEST_PROBE:-$target_dir/debug/examples/private-bus}
[ -x "$probe" ] || { echo 'SKIP: cargo build --locked -p seat-powerd --example private-bus first, or supply SEAT_POWERD_TEST_PROBE' >&2; exit 77; }
unshare -Urn dbus-run-session --config-file="$repo/tests/fixtures/bus.conf" -- "$probe"
