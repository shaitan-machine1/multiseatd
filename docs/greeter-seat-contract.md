# Greeter seat contract

This is the integration contract for a display manager that runs a greeter
or launches a graphical login using `seat-contextd` and `seat-deviced`.
A **seat context** is not a login session. The seat daemons do not authenticate
users, own PAM, start the compositor, or contain a login's processes.

| Process | Responsibility |
| --- | --- |
| Display-manager controller | Starts and supervises independent PAM workers. It does not hold seat authority or ACL service FDs. It waits for a positive device-teardown result before handing the seat to a successor. |
| Privileged, exec'd PAM worker | Owns PAM and is the context master. Holds the authority FD and the direct ACL service FD. Obtains a checked context close. |
| Trusted graphical entrypoint | Receives seat authority deliberately. Its compositor uses native libseat to open an independent seatd stream. |
| Greeter UI | Uses the display manager's normal greeter IPC. It needs neither raw authority nor an ACL service FD. |

## Launch in this order

1. **Open a context from the worker.** The privileged PAM worker calls
   `OpenContext(seat, vt)` using its own authenticated D-Bus connection.
   Use a fresh context for each independent greeter or desktop launch; its
   creating process remains the master. Keep the returned authority FD open.
   Select an explicitly claimed VT for `seat0`, or use VT `0` for a non-VT
   seat. Supply seat metadata to PAM and the launched command (`XDG_SEAT`,
   and `XDG_VTNR` and PAM TTY metadata only when appropriate). The context
   manager owns native VT coordination; do not switch or reset its VTs behind
   its back.
2. **Complete PAM and request access for the final UID.** After the overall
   PAM stack succeeds, resolve the final `PAM_USER`: a module can change it.
   Call `OpenService("seat-deviced", payload, authority_fd)`, where the ACL
   payload is byte `1` plus the UID as a big-endian `u32`. Hold the returned
   FD in the PAM worker; it is a lifetime handle, not a device FD or a seatd
   connection. The demand becomes effective only when the context is enabled.
3. **Activate and, if intended, switch foreground.** Call
   `ActivateContext(context_id)`. On a VT seat, active does not necessarily
   mean foreground or device-enabled. Use `MoveToForeground(context_id)` only
   when the launch policy calls for an actual VT switch. Do not replace a busy
   active context or assume that a successor may steal the foreground.
4. **Exec the trusted graphical entrypoint.** Deliberately pass a copy of
   the authority FD and set `SEAT_CONTEXTD_AUTHORITY_FD` to its number for
   the trusted command. With native libseat, select `LIBSEAT_BACKEND=seat-contextd`.
   The compositor opens a distinct broker stream (`OpenService` with an empty
   `seat-deviced` payload through the libseat backend). `seat-deviced` owns
   device brokering and the enable/disable protocol; the PAM worker's ACL
   grant is for devices opened directly by UID, not brokered access.

Do not pass the ACL lifetime FD to the compositor, controller, greeter UI,
or unrelated processes. A trusted entrypoint retains the authority and can
delegate only to other explicitly trusted processes. For ordinary children,
including applications started via activation, strip both the authority FD
and its environment marker. Close-on-exec alone does not remove the marker.
A trusted entrypoint can use `without-seat` to close the single FD named by
`SEAT_CONTEXTD_AUTHORITY_FD` and remove its marker before exec. An unset
marker is a no-op; an invalid or non-Unix-stream FD is an error. This helper
preserves all unrelated descriptors and variables (including readiness and
backend markers), and does not find or close duplicate capabilities. The
entrypoint must not delegate unmarked authority or device FDs to it.

## Obtain checked teardown before handoff

On normal completion, cancellation, or partial startup failure, the PAM
worker calls root `CloseContextById(context_id)` while it still owns the
FDs. The seat context manager fences the context and waits for required
provider cleanup, including device withdrawal and ACL reconciliation. Report
that checked result to the controller **before closing PAM**. Close the FDs
as the worker unwinds. On a positive result, the controller can proceed with
a normal handoff to a fresh context. Report PAM-close errors separately from
the device-teardown result.

An authority FD closing for the last time or a context master dying triggers
automatic closure. Neither event proves that withdrawal has completed.
Likewise, releasing the ACL FD, a missing result, a timeout, or control loss is
not a cleanup receipt. Do not force a normal successor in those cases, and do
not kill the PAM worker as part of killing an uncooperative compositor if the
worker can still finish checked teardown. ACL removal does not revoke FDs
already opened through the ACL or isolate processes of the same UID.

See the [context API and wire contract][wire], the [seat service provider
contract](seat-service-provider-contract.md), and the [greetd integration][greetd]
for the reference configuration and fixture.

[wire]: ../seat-contextd/docs/API.md
[greetd]: https://github.com/shaitan-machine1/greetd/blob/master/README.multiseat.md
