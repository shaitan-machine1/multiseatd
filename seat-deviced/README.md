# seat-deviced

One native all-seat device broker and explicit-UID ACL owner. It implements
seat-contextd's pinned `seat-control` protocol and maintained C libseat's seatd
application stream. It does not select active contexts, operate VTs, provide
login1 compatibility, or require that an empty seat have hardware.

## Build and validate

Rust 1.88+, pkg-config, libudev and libacl development libraries are required.
Disposable regular-file ACL tests also require `getfacl`.

```sh
cargo fmt --all -- --check
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --workspace --release
```

Never run the native daemon on host devices for a source test. Unit fixtures own
only disposable paths; synthetic device I/O is test-feature-only. Real DRM/input/
VT acceptance requires separately authorized hardware testing. Source tests do
not certify physical revocation after an uncatchable crash.

## Native contract

The root-protected control socket defaults to `/run/seat-deviced/control.sock`.
`--control-socket ABSOLUTE_PATH` explicitly selects another protected endpoint.
The example manifest belongs in seat-contextd's manifest directory. There is no
mandatory startup ordering: contextd attaches lazily.

- OpenConnection payload is empty; returns one owned CLOEXEC seatd stream and a
  fresh UUIDv7. Final application close is sufficient; no hidden endpoint copy.
- OpenAccess payload is byte `1` plus a big-endian u32 UID, excluding UINT32_MAX.
  Each immutable access contributes one refcounted direct-ACL UID while enabled.
- Enable/disable preserve records; disable waits for actual required withdrawal.
  ACK/EOF and effects progress independently of the serialized policy owner.
- CloseAccess checks context membership. Context close and control EOF fence and
  dispose their own resources. A new association cannot skip outstanding cleanup.
- The application switch-session request returns EOPNOTSUPP. No reverse VT request,
  direct-open/logind fallback or dummy success is provided.

Inventories exist only while a seat has shadow contexts. Monitor-before-enumerate
reconciliation handles add/remove/change, path replacement and assignment moves.
All old broker/ACL withdrawal precedes any new destination grant, including moves
out of tracked seats. No manual refresh/flush stage is part of the workflow.

Primary DRM, evdev and supported hidraw are brokered; render/DDC/uaccess devices
use direct ACL demands. ACL removal cannot revoke existing descriptors or isolate
same-UID sessions. Kernel failure is not a successful withdrawal receipt. Abrupt
process death is best effort; replacement processes do not reconstruct resources
or certify physical revocation. See [SOURCE.md](SOURCE.md) for extraction history.
