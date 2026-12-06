# Native context and control contract

## Public bus API

Name `org.SGLogin.SeatContextd`, object `/org/SGLogin/SeatContextd`, interface
`org.SGLogin.SeatContextd.Manager`. Canonical method signatures are in
`crates/lib-seat-context/dbus/org.SGLogin.SeatContextd.Manager.xml`.

Context identifiers are canonical lowercase RFC4122 UUIDv7. They are not
credentials or login-session IDs. Service instances have no public ID. Facts are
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

Claimed Linux VTs remain in `VT_PROCESS` mode for the daemon's lifetime. An
idle claimed VT is a text console with translated kernel keyboard input, not
a login prompt. Only an effective foreground context needs graphics mode and
`K_OFF`: the VT owner switches modes before enabling providers, and restores
the idle modes after confirmed withdrawal. An unresolved mode change or
withdrawal blocks replacement; a release acknowledgement follows both
withdrawal and idle-mode restoration. Orderly daemon shutdown restores the
original saved modes.

`OpenContext(seat, vt)` requires UID0 and the bus-authenticated ProcessFD; no
supplied PID or numeric-PID acquisition fallback. Master identity never changes
on delegation. Authority is a distinct Unix stream capability checked by kernel
socket identity. Both master and authority lifetime are necessary. Final
close, write shutdown, unexpected data or master exit fence new operations and
schedule cleanup. Root `CloseContextById` also fences new operations and waits
for confirmed provider cleanup. Automatic closure is not a cleanup receipt.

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

D-Bus `OpenService(service_provider, payload, authority_fd)` returns exactly
one owned `service_fd`, with no public instance ID or separate close method.
An unknown provider returns `NotFound`. Before sending any frame, the daemon
can wait for a temporarily unavailable socket without holding the seat lock.
Unsafe paths or unauthenticated peers are not retried. Connection timeout
returns `NotReady` naming the provider. Connection and protocol exchange use
one deadline; a successful connect does not extend it.

- seat-deviced, empty bytes: seatd application endpoint.
- seat-deviced, byte `1` then big-endian u32 explicit UID: lifetime-only FD for
  one immutable ACL demand. Reject UINT32_MAX and trailing bytes.
- seat-powerd, empty bytes: lifetime-only FD for exact-process power D-Bus
  authorization.

Authority authenticates the owning context. The original requester PID/start
time is independently authenticated and forwarded; it is not the context master.
Only seat-powerd also applies a local exact-process death watch to its grants.

## Control framing

`seat-control` owns the codec. Version 2 uses a 32-byte network-order header:

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 4 | ASCII SGSC magic |
| 4 | 2 | major version 2 |
| 6 | 2 | opcode; bit 15 marks response |
| 8 | 8 | nonzero request ID |
| 16 | 4 | payload length |
| 20 | 2 | descriptor count |
| 22 | 2 | reserved zero |
| 24 | 4 | result status, zero on requests |
| 28 | 4 | reserved zero |

Opcodes: `1` open_context, `2` open_service, `5` enable_context, `6`
disable_context, `7` close_context. Request payload begins with the 16 raw context
UUID bytes. open_context appends a u16 byte length, seat UTF-8 and a strict 0/1
enabled boolean. open_service appends u32 requester PID, u64 process start
ticks, u32 opaque length and its bytes. Other context operations have no
additional fields. No VT or authority FD crosses the control connection.
Unsupported versions, flags and schemas fail before effects.

Successful replies have no payload; only a successful open_service reply
carries exactly one SCM_RIGHTS endpoint. Error replies carry no FD and contain
bounded diagnostic text and a named Status code.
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

Providers own their endpoints and clean up on final client endpoint close.
No daemon may keep a hidden client-end copy. Lifetime-only endpoints have no
application data; peer write shutdown or unexpected bytes also end the grant.
Disabling preserves live instances: seat-deviced withdraws device/ACL access,
while seat-powerd retains live grants and inhibitors. Old normal withdrawal
must complete before enabling conflicting access.

Manager loss makes surviving providers close association-owned instances and
finish cleanup before accepting replacement introduction. Provider exit
attempts best-effort cleanup. The surviving manager does not replay resources
or reattach a context whose state on that provider is unconfirmed. Checked
closure and conflicting activation cannot treat a lost association as proof of
withdrawal. The manager retains unresolved contexts for its lifetime; this is
not a persistent cross-restart fence. A manager restart does not adopt former
authorities or masters. Root/system resources and accepted power operations
remain independent of grant loss.

SIGKILL, abort or kernel stalls can leave ACL entries or device FDs behind; a
replacement process cannot certify old physical revocation. Dropping an
undelivered service endpoint triggers ordinary provider cleanup; do not blindly
retry an uncertain open.
