#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
# Explicit disposable stage containing usr/{include,lib}; never connects to a bus.
set -euo pipefail
[[ $# == 1 && $1 == /* ]] || { echo 'usage: c-smoke.sh ABSOLUTE_STAGE' >&2; exit 64; }
stage=$1
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
work=$(mktemp -d /tmp/seat-power-c-smoke.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
export PKG_CONFIG_PATH="$stage/usr/lib/pkgconfig"
export PKG_CONFIG_SYSROOT_DIR="$stage"
read -r -a flags <<< "$(pkg-config --cflags --libs lib-seat-power)"
cc -std=c11 -Wall -Wextra -Werror "$repo/tests/c-smoke.c" "${flags[@]}" \
    -Wl,-rpath,"$stage/usr/lib" -o "$work/smoke"
"$work/smoke"
printf '#include <seat-power.h>\nint main() { return 0; }\n' > "$work/header.cc"
c++ -std=c++17 -Wall -Wextra -Werror -I"$stage/usr/include" -c "$work/header.cc" -o "$work/header.o"
grep -oE 'seat_power_[a-z_]+\(' "$stage/usr/include/seat-power.h" | tr -d '(' | sort -u > "$work/expected"
nm -D --defined-only "$stage/usr/lib/libseat_power.so" | awk '{print $3}' | sort > "$work/actual"
diff -u "$work/expected" "$work/actual"
readelf -d "$stage/usr/lib/libseat_power.so" | grep 'SONAME' | grep -F '[libseat_power.so]'
if readelf -d "$stage/usr/lib/libseat_power.so" | grep 'NEEDED' | grep -E 'lib(pam|systemd|elogind|polkit|seat_context)'; then exit 1; fi
printf '%s\n' 'PASS: power SDK C/C++ header, invalid-mode runtime and exact exports (no bus/effects)'
