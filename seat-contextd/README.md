# seat-contextd

All-seat context authority, authenticated master lifetime, active-context policy
and Linux VT coordination for SGLogin. Devices and power effects belong to
independent configured subdaemons. The context service does not implement a seatd
replacement, session containment or a user-service manager.

The system-bus API is `org.SGLogin.SeatContextd` at `/org/SGLogin/SeatContextd`,
interface `org.SGLogin.SeatContextd.Manager`. See [API](docs/API.md) and the
[canonical XML](crates/lib-seat-context/dbus/org.SGLogin.SeatContextd.Manager.xml).

## Build and test

Dependencies: Rust 1.88+, a C compiler, pkg-config and libdbus development headers.
See the [workspace README](../README.md) for combined validation. From this
component directory:

```sh
make check
make
cargo build --locked -p seat-contextd --bin seat-contextd -p lib-seat-context --example contract-probe
tests/private-bus.sh
```

The private-bus probe uses disposable namespaces; unavailable prerequisites
are reported as skips, not hardware acceptance.

`make sdk PREFIX=/usr DESTDIR=<staging-directory>` stages the C SDK without
running or configuring a service. C consumers use `pkg-config lib-seat-context`.
No implicit cross-checkout dependencies or SDK-owned executor/thread exist.

The daemon requires root. No VT is claimed by default: explicitly configure a
disjoint `--vts` set for the compiled VT-bound seat (`seat0`). Other seat-prefixed
names are non-VT, including empty seats. Never claim recovery terminals or run
this daemon on real devices as a substitute for isolated source tests.

`--bus-address` and `--manifest-directory` select explicit private test fixtures.
Normal defaults use the system bus and `/etc/seat-contextd/manifest`. With
`--ready-fd 3`, the daemon writes one newline and closes the inherited pipe
once it owns its VTs and its D-Bus API is ready. Providers are not probed at
startup. `OpenService` waits for its provider within the request deadline.
Manifests contain protected root-owned control socket paths, not programs or
client-facing sockets. Use one supervised daemon; overlapping launches are
not supported.

## Components

- `lib-seat-context`: synchronous Rust SDK. Trusted services retain their
  authority FD and environment variable.
- `lib-seat-context-c`: C `seat_context_open_seatd()` bootstrap around the Rust SDK.
- `seat-control`: bounded native control codec, SCM_RIGHTS transport and reusable
  shadow-context lifecycle; optional server-side async integration, no VT policy.
- `linux-vt`: explicitly owned native VT thread and terminal lifecycle.
- `seat-wrapper`: synchronous exec workers. `with-device -- COMMAND` opens a
  fresh managed seatd stream, closes the marked authority FD, unsets its
  marker, and sets `SEATD_FD` and `LIBSEAT_BACKEND=seatd`. `without-seat` only
  drops the marked authority FD and marker. Both preserve unrelated inherited
  FDs and environment, including Dinit readiness. Neither searches for
  duplicate capabilities: trusted callers must not pass unmarked authority
  or device FDs. These wrappers do not revoke UID ACLs or act as sandboxes.

The optional `with-device` exec test uses Python with PyGObject, `dbus-daemon`,
and a disposable mapped-root namespace. It does not use hardware or the host
system bus. From the Cargo workspace root:

```sh
cargo build --locked -p seat-wrapper --bin with-device
unshare -Urn python3 seat-contextd/tests/with-device.py target/debug/with-device
```

Code extracted from Multiseatd retains its provenance in [SOURCE.md](SOURCE.md).
New project code is GPL-3.0-only; preserve the notices of imported code.
