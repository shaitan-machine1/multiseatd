# Native context and control contract

## Public bus API

Name `org.SGLogin.SeatContextd`, object `/org/SGLogin/SeatContextd`, interface
`org.SGLogin.SeatContextd.Manager`. Canonical method signatures are in
`crates/lib-seat-context/dbus/org.SGLogin.SeatContextd.Manager.xml`.

Context, connection and access identifiers are canonical lowercase RFC4122 UUIDv7.
They are identifiers, not credentials or session IDs. Facts are
`(ssuutbbb)`: context ID, seat, VT, exact master PID, master start-time ticks,
active, foreground, effective. No device/connection/ACL/inhibitor inventory lives
in this daemon. All readers are public and never perform cleanup or cache facts.
`StateChanged(t revision)` is a coarse invalidation hint, not an atomic cross-daemon
snapshot. Exact-master lookup returns NotFound or AmbiguousContext rather than
choosing a context by UID or PID alone.

A seat is bounded UTF-8 metadata beginning `seat` (255 bytes maximum, no control
characters). It is never a filesystem path or hardware registration. `seat0` is
the compiled VT seat; creation requires a VT in the explicitly claimed set.
Other seats require VT zero and allow one active context each. The VT seat allows
one active context per VT; only the foreground active context is device-enabled.
Occupied activation, including same-ID activation, is Busy. MoveToForeground
requests and observes actual native switching without implicitly activating.

CreateContext requires UID0 and the bus-authenticated ProcessFD; no supplied PID
or numeric-PID acquisition fallback. Master identity never changes on delegation.
Authority is a distinct Unix stream capability checked by kernel socket identity.
Both master and authority lifetime are necessary. Final authority close, write
shutdown, unexpected data, master exit or explicit removal fence new operations
and schedule checked subdaemon context cleanup. Removal-only retry tombstones
are bounded and never authorize an open/query after invalidation.

Trusted services retain `SEAT_CONTEXTD_AUTHORITY_FD` and its FD. SDKs borrow or
duplicate it without consuming/unsetting the original and mark it CLOEXEC.
Only deliberate trusted-child exec transfers a copy; unrelated children must
receive neither the FD nor its environment variable. C libseat calls
`seat_context_open_seatd()` to get a fresh independently owned seatd stream.
SDK handles pin a root unique bus owner, reject replacement/fork use, disable
autostart and have no background thread/executor. Serialize use on the owning
caller thread; after fork, exec/_exit rather than using or dropping an inherited
bus client. Returned authority and seatd endpoints are CLOEXEC Unix streams with
root peers. Environment FD numbers are duplicated through the kernel before any
Rust borrow; the trusted service must keep its original open throughout the call.

## Routing and service payloads

`/etc/seat-contextd/manifest/<service>` contains one absolute control socket path.
Names contain at most 63 ASCII alphanumerics, hyphens or underscores. Manifests,
ancestors and endpoint parents are root-owned and not group/world writable; no
implicit symlink policy. A caller cannot supply an arbitrary socket, executable,
D-Bus destination or generic payload type.

- seat-deviced OpenConnection: empty bytes; one seatd application endpoint.
- seat-deviced OpenAccess: byte `1`, then big-endian u32 explicit UID; reject
  UINT32_MAX and trailing bytes. One immutable ACL demand per access.
- seat-powerd OpenAccess: empty bytes; process-bound power D-Bus authorization.

Authority authenticates the owning context on open/CloseAccess. The service
validates access membership. Original requester PID/start time is independently
authenticated and forwarded for open; it is not a new resource master. Only
seat-powerd applies a local exact-process death watch to its accesses.

## Control framing

`seat-control` owns the codec. Version 1 uses a 32-byte network-order header:

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 4 | ASCII SGSC magic |
| 4 | 2 | major version 1 |
| 6 | 2 | opcode; bit 15 marks response |
| 8 | 8 | nonzero request ID |
| 16 | 4 | payload length |
| 20 | 2 | descriptor count |
| 22 | 2 | reserved zero |
| 24 | 4 | result status, zero on requests |
| 28 | 4 | reserved zero |

Opcodes 1..7: open_context, open_connection, open_access, close_access,
enable_context, disable_context, close_context. Request payload begins with the
16 raw UUID bytes. open_context appends a u16 byte length, seat UTF-8 and a strict
0/1 enabled boolean. Resource opens append u32 requester PID, u64 process start
ticks, u32 opaque length and its bytes. close_access appends the access UUID.
Other context operations have no additional fields. No VT or authority FD crosses
the control connection. Unsupported versions/flags/schema fail before effects.

Successful resource opens return 16 raw resource UUID bytes. Only successful
open_connection replies carry exactly one SCM_RIGHTS application endpoint; other
messages carry none. Empty successful context/close replies have no payload.
Error replies contain bounded UTF-8 diagnostic text and a named Status code.
Status values are defined in `seat-control/src/lib.rs`. Ancillary rights attach
once to the frame's first byte. Partial I/O, truncated/extra rights, reserved
bits, invalid booleans and trailing payload bytes are checked. Installed rights
are owned and closed even on truncated ancillary data.

Limits: 64KiB frame, 4KiB service/error payload, 128 pending control requests,
4096 contexts globally and 4096 resources per context/service. The bus admission
queue and concurrent handlers each have 64 slots. The SDK budget is 10 seconds;
server effects share a cumulative 6-second deadline including admission. VT
release/access withdrawal precedes native release acknowledgement. Acquisition
never sends VT_ACKACQ. No global context mutex is held through remote effects.

## Cleanup and restart limits

Final application endpoint close is enough for stream cleanup; no daemon/helper
may retain a hidden client-end duplicate. Disabling preserves connection/access
records, with seat-deviced withdrawing resources while seat-powerd retains
live-context power authorization and inhibitors. Old normal withdrawal must
complete before enabling conflicting access. Timeout/EOF is not revocation proof.

seat-contextd loss makes surviving subdaemons close all association-owned shadow
connections/accesses and finish their cleanup before accepting replacement
introduction. Subdaemon exit attempts best-effort cleanup; surviving seat-contextd
retains independently live contexts and does not replay old resources. A contextd
restart does not adopt former authorities or masters. Root/system resources are
independent. Accepted machine operations remain subdaemon-owned after access loss.

SIGKILL/abort/kernel stalls can defeat cleanup. ACL entries/open FDs may survive;
a replacement process cannot certify old physical revocation. No persistent
recovery journal or cross-restart failure fence is provided. Lost OpenAccess
replies can leave bounded unnamed client resources until context cleanup; do not
blindly retry creation. Clients explicitly reacquire with retained authority only
while their context remains live.
