# Opening seat services from clients

Client libraries use `seat-contextd` to **open** a seat service. After that,
they talk directly to the seat service provider. The same open call can return
an application stream, as with libseat, or a lifetime handle for an independent
D-Bus API, as with `lib-seat-power`.

## Open a service with context authority

1. The application runs in a trusted process that was deliberately given a
   seat context authority FD. The native SDKs can duplicate it from
   `SEAT_CONTEXTD_AUTHORITY_FD` without consuming the original. The FD
   authorizes opens in its context; a context ID or `XDG_SEAT` cannot
   substitute for it. Opening a service neither creates nor activates a context.
2. The client library uses `lib-seat-context` to call
   `OpenService(provider, payload, authority_fd) → service_fd` on the
   `org.SGLogin.SeatContextd.Manager` interface. The SDK pins the root-owned
   D-Bus owner, does not autostart it, and returns one owned close-on-exec FD
   on success. The provider defines the payload and what the returned FD does.
3. The seat context manager checks the authority, routes the request to the
   registered provider, and forwards the authenticated requester's identity,
   not the authority FD. The provider owns the service instance. The manager
   returns the client endpoint and does not relay the application protocol or
   keep a copy of the endpoint. The client need not keep its context SDK
   connection open to keep the instance alive.

## libseat → seat-deviced: the FD is the connection

With the native `seat-contextd` backend selected, `libseat_open_seat()` calls
`seat_context_open_seatd()`, the context SDK's C helper. It opens `seat-deviced`
with an empty payload. Libseat uses the returned FD as a seatd stream: device
open/close requests, device FD passing, enable/disable notifications and disable
acknowledgments all go directly between libseat and `seat-deviced`.

A context can open the stream before it is enabled; opening the stream does not
by itself grant device access. On the first seat open on a fresh connection with
an already valid grant, the broker can queue the open reply and first enable in
one buffer. This does not guarantee one read or a synchronous enable callback.
If the context is inactive, the open reply is sent alone and enable arrives only
when access is ready. The compositor dispatches libseat events and,
when notified of disable, stops using the devices and acknowledges with
`libseat_disable_seat()`. Disabling the context withdraws device access without
closing the stream, so it can be used again after enable. This stream is separate from the direct UID ACL service a
[greeter's PAM worker](greeter-seat-contract.md) may hold.

## lib-seat-power → seat-powerd: the FD keeps a grant alive

A normal `lib-seat-power` client opens `seat-powerd` with an empty payload and
keeps the returned FD in its client handle. It does not read a setup message from
the FD or send it with calls. Power methods go directly to
`org.SGLogin.SeatPowerd.Access` at `/org/SGLogin/SeatPowerd`, with no per-client
path or access ID. The provider checks the D-Bus caller's exact process against
the live grant. Passing the FD to another process does not authorize that process.

Each process can hold only one live power grant; a second open returns `Busy`.
Disabling the context does not revoke it. Final FD close, opener death, context
closure or loss of the provider's control association revokes the grant and its
inhibitors. An inhibitor also has its own FD so the client can release it without
giving up power access. Public `Observer` and root-only `System` clients talk to
`seat-powerd` directly without opening a context service.

## Close and recover

Close the client handle when finished. Final endpoint close ends the instance;
a duplicated endpoint can keep it alive, and there is no `CloseService` call.
Context closure or loss of the provider's control association can end the
instance even if the client still holds its FD. Do not blindly retry an open
whose outcome is uncertain or assume an old instance survives a daemon restart.
Reopen explicitly with valid authority when appropriate. If `seat-contextd`
restarted, the launcher must establish a new context; old authority is not
adopted. Neither FD close nor connection loss confirms that device withdrawal
completed; a privileged launcher that needs that confirmation uses checked
`CloseContextById`.

See the [context API](../seat-contextd/docs/API.md), the
[provider contract](seat-service-provider-contract.md), and the
[power API and dispatch rules](../seat-powerd/README.md#apis-and-authority).
