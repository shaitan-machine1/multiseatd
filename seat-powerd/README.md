# seat-powerd

Independent native power, FD inhibition, root physical-event policy and kernel
backlights. No session inventory, idle manager, authentication, hibernation,
login1 compatibility or desktop termination API is provided.

## Build and validate

Rust 1.88+, pkg-config, libdbus and libudev development libraries are required.
The internal context and udev libraries come from this Cargo workspace. See the
[workspace README](../README.md) for combined validation. From this component
directory:

```sh
make check
make
cargo build --locked -p seat-powerd --example private-bus
tests/private-bus.sh
```

The private-bus probe uses isolated user/network namespaces, recording machine
effects and disposable backlight/kernel files. Missing prerequisites exit 77.
It never starts the native hardware daemon, touches real sysfs or invokes init.
These results do not certify actual suspend, low-power residency or physical
hardware. `make sdk DESTDIR=<staging-directory>` stages the separate C shared
library and header; C/C++ consumers use `pkg-config lib-seat-power`.
To check the staged C ABI without connecting to a bus or executing effects:

```sh
make sdk PREFIX=/usr LIBDIR=/usr/lib DESTDIR=/absolute/disposable-stage
tests/c-smoke.sh /absolute/disposable-stage
```

The check compiles C/C++ headers, exercises invalid-mode rejection, and verifies
that only the power header's entrypoints are exported, not dependency SDK APIs.

## APIs and authority

Canonical [D-Bus XML](crates/lib-seat-power/dbus/org.SGLogin.SeatPowerd.xml) belongs
to the Rust SDK. Public observation uses `org.SGLogin.SeatPowerd.Observer` at
`/org/SGLogin/SeatPowerd`: read-only standard properties, Can* queries and
`ActionStarting(s)`, `ActionStopped(s)`, and `ButtonPressed(s)` signals require
no authority FD. Can* reports backend support, not current blockers.

Ordinary effect/inhibitor clients open `seat-powerd` through seat-contextd
and hold the returned lifetime-only FD. Subsequent calls use
`org.SGLogin.SeatPowerd.Access` at `/org/SGLogin/SeatPowerd`; they pass no FD
or access ID. Every call authenticates its unique sender with a bus ProcessFD
and checks exact PID/start time and grant liveness. Each process can have one
live grant; a second open is Busy. Disabled contexts retain authorization.
Final service FD close, opener death, context closure or manager connection
loss removes its inhibitors, but does not cancel accepted machine operations.

All interfaces use the well-known bus name `org.SGLogin.SeatPowerd`.
UID0 uses the `org.SGLogin.SeatPowerd.System` interface at
`/org/SGLogin/SeatPowerd/System` without a context. The UID check also applies
when addressing the bus connection by its unique name. `PowerOffWithFlags(16)`
bypasses shutdown blocks, not delays; zero is ordinary poweroff and other bits
are unsupported. Root inhibitors follow their FD lifetime, not desktop context
lifetime. With `InhibitFor`, a trusted root front end can pass its authenticated
caller's UID and PID as display metadata, not as authorization credentials.
Direct Access and System holds report their opener's credentials.

Only `System.ListInhibitors()` returns individual holds: first the System array,
then the Access array, both with `(what, who, why, mode, uid, pid)` rows. Holds
created via `InhibitFor` are System holds regardless of the reported UID.

`lib-seat-power` is the synchronous Rust implementation. `lib-seat-power-c` is
only its C ABI, installed as libseat_power.so and seat-power.h. Neither starts a
thread/executor or retries an operation. Caller loops must dispatch regularly,
including messages buffered by synchronous calls (not just socket readability).
Construction subscribes before registration/query; inspect the initial snapshot.
Trusted services retain their CLOEXEC authority FD/environment; temporary library
duplicates do not consume it. Reconnect explicitly after owner/control loss.
Reconnect releases that SDK handle's previous grant before acquiring another.

## Preparation and policy

Only suspend/poweroff/reboot and block/delay `sleep`, `shutdown` or canonical
`sleep:shutdown` inhibition are supported. One operation is admitted at a time.
Accepted means server ownership, not completed sleep. Matching new inhibitors
are rejected during preparation. Delay is bounded (default 5s, maximum 60s).
`ActionStarting` signals admission before the bounded delay. `ActionStopped`
means resume or post-admission end, not proof of successful sleep.
Post-acceptance backend failure logs and resets preparation. A successful init
handoff remains preparing until init stops the daemon; no false result is made up.

The native daemon requires root and a protected control socket parent. Power
and sleep keys emit one observation per evdev press, not releases or repeats;
lid state is an observable property. Neither starts an action. No idle or
handle-* inhibitor is accepted. The control socket defaults to
`/run/seat-powerd/control.sock`. The socket can accept connections before the
power D-Bus routes are ready. Supervisors can pass `--ready-fd FD` with an
inherited write-only pipe (FD >= 3); the daemon writes one newline and closes
it after initialization and after claiming `org.SGLogin.SeatPowerd`.
Startup failure does not send a notification.
A powerd restart invalidates held inhibitors.

Suspend uses kernel mem, optional kernel-default/s2idle/deep, and one wakeup-count
attempt. Poweroff and reboot delegate to the installed `/usr/bin/poweroff` or
`/usr/bin/reboot` respectively, without arguments. The executable and any
aliases must be in root-owned non-writable-by-others directories; symlink
aliases are invoked by their original names. Missing commands are unsupported;
execution failures are reported. No forced fallback, hook scan, session
teardown or arbitrary request argv.
Actual target acceptance/installation is separate from source work.

Backlights are machine-wide for authorized Access and System callers. IDs
refer to pinned kernel identities, not caller paths or assumed Wayland
connector names. Hotplug invalidates obsolete IDs. DDC/CI, keyboard backlights and battery data
remain outside this API; empty kernel enumeration is normal.

New project code is GPL-3.0-only. Existing consumers retain their notices/licenses;
distributing combined builds must satisfy all applicable licensing obligations.
