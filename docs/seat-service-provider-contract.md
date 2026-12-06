# Seat service provider contract

`seat-contextd` owns seat contexts, their authority and master lifetimes, and
activation/foreground policy. A seat service provider owns the resources it
opens for those contexts. It runs independently: the context manager neither
starts the provider nor proxies its application protocol. `seat-deviced` and
`seat-powerd` are providers. See [Opening seat services from
clients](seat-service-client-contract.md) for the library side of this contract.

## Register a provider

Listen on a root-protected Unix stream control socket. Install a root-owned
manifest named for the provider under `/etc/seat-contextd/manifest/`. Its only
content is the absolute socket path (an optional final newline is allowed).
Provider names are at most 63 ASCII alphanumerics, hyphens or underscores.
Manifests and socket directory paths must not be group/world writable or use
symlinks. Authenticate the root peer with Unix socket credentials before
processing requests. Use the shared [`seat-control` crate and wire contract][wire].

A supervisor starts the provider independently. `seat-contextd` does not read
manifests or probe listeners for startup readiness. On `OpenService`, it
establishes and authenticates the working association lazily, retrying temporary
connection errors before sending any protocol frame. The connection wait and
provider exchange share the same six-second end-to-end request deadline.

## Handle the five control requests

| Request | What the manager expects |
| --- | --- |
| `OpenContext(context, seat, enabled)` | Introduce a provider-local record for this context on this association. The supplied seat is metadata, not a path. Respect the initial enabled state. |
| `OpenService(context, payload, requester)` | Validate the provider-specific payload and the introduced context. Create one instance and return exactly one FD, with no public instance ID. |
| `EnableContext(context)` | Apply enabled-state grants to live instances. Reply with the actual outcome. |
| `DisableContext(context)` | Fence new enabled-only operations and settle required withdrawal before replying successfully. Keep still-live instances for re-enable. |
| `CloseContext(context)` | Fence and close every instance under the context, even if callers still hold their FDs. Confirm success only after required withdrawal settles. |

Reject bad versions and malformed requests before performing effects. Keep
work bounded and send one correlated result per request; do not send unsolicited
messages on this socket. Reject operations for contexts that do not belong to
this association. The manager does not send the client's authority FD. The
context ID identifies a record, not a credential; the requester PID and start
time come from the manager's authenticated D-Bus caller, not the payload. If
an application API is process-bound, the provider must pin/validate that
identity and independently authenticate subsequent callers. The provider does
not select which context is active or which VT is in front.

## Own the FD and its resources

Document each accepted payload and the purpose of the returned FD. The provider
keeps only its own endpoint. The client gets the other endpoint through the
manager via `SCM_RIGHTS` and D-Bus; neither daemon keeps a hidden client-end
copy. Do not require clients to present a separate service ID. For the shipped
providers:

- **Device stream:** an empty `seat-deviced` payload returns the seatd stream.
  The application talks directly to the provider. Device enable/disable
  notifications and acknowledgements travel over that stream. An enabled,
  live connection on the compiled VT seat can request a Linux VT switch via
  the seatd `SWITCH_SESSION` operation. Deviced submits the request to the
  kernel and does not wait for acquisition. Contextd still handles kernel
  release/acquire and confirms withdrawal before releasing the old VT.
- **Direct ACL demand:** `seat-deviced` takes byte `1` followed by the final
  UID as a big-endian `u32` (`UINT32_MAX` is invalid). The FD is lifetime-only.
  The demand applies while both the FD and the context's enabled state live.
- **Power grant:** an empty `seat-powerd` payload returns a lifetime-only FD.
  The opener uses `org.SGLogin.SeatPowerd.Access` at `/org/SGLogin/SeatPowerd`.
  No setup data or FD is passed to the power methods. There is one grant per
  exact process, even across contexts; a second open returns `Busy`. Disable
  does not revoke power access, but opener death does.

A duplicate FD keeps the instance alive. Final close ends it without a
`CloseService` request. Lifetime-only handles carry no application protocol;
write shutdown or unexpected data also ends the grant. Close an undeliverable
endpoint so its normal lifetime cleanup runs. Do not blindly retry an open
with an uncertain result.

## Settle cleanup before allowing replacement access

For example, a client opens a device service in an inactive context. The
manager introduces the disabled context, then sends `OpenService`. The provider
returns an FD but grants no enabled-only access. A later enable applies the
grants. On disable, the provider withdraws brokered access and removes obsolete
ACL grants before acknowledging; the FD itself can survive. On context close,
all the instances are retired and the provider confirms the cleanup result.
Removing an ACL entry does not revoke a device FD already opened through it.

Control EOF fences all instances on that association and initiates cleanup.
A surviving provider must settle that cleanup before accepting introduction
on a replacement association. The manager does not replay old instances.
Do not report a timeout, EOF, or a canceled wait as successful withdrawal.
Crashes and kernel stalls can prevent cleanup; a replacement process cannot
certify that old physical access was revoked. Accepted machine power actions
and independent root resources are not context-owned and are not canceled by
context or grant loss.

[wire]: ../seat-contextd/docs/API.md
