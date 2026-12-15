# seat-deviced

One native all-seat device broker and explicit-UID ACL owner. It implements
seat-contextd's native `seat-control` protocol and maintained C libseat's seatd
application stream. It does not select active contexts, operate VTs, provide
login1 compatibility, or require that an empty seat have hardware.

## Build and validate

Rust 1.88+, pkg-config, libudev and libacl development libraries are required.
Disposable regular-file ACL tests also require `getfacl`. See the
[workspace README](../README.md) to include the device libraries in validation.
To build and test the daemon independently:

```sh
cargo test --locked -p seat-deviced --all-targets --all-features
cargo clippy --locked -p seat-deviced --all-targets --all-features -- -D warnings
cargo build --locked -p seat-deviced --release --no-default-features
```

To verify initial and delayed enable with real C libseat, supply a build with
inherited `SEATD_FD` support. Build the opt-in broker test as a normal user,
then run the test executable printed by Cargo inside a disposable user and
network namespace. The mapped UID 0 satisfies libseat's peer credential check;
no host devices or services are used.

```sh
cargo test --locked -p dev-broker --test libseat_initial_enable --no-run
SGLOGIN_LIBSEAT_INCLUDE=/absolute/libseat/include \
SGLOGIN_LIBSEAT_LIBRARY=/absolute/libseat/build/libseat.so.1 \
  unshare --user --map-root-user --mount --net --propagation private \
  /absolute/path/to/libseat_initial_enable-test-executable --ignored
```

Never run the native daemon on host devices for a source test. Unit fixtures own
only disposable paths; synthetic device I/O is test-feature-only. Real DRM/input/
VT acceptance requires separately authorized hardware testing. Source tests do
not certify physical revocation after an uncatchable crash. The read-only live
udev inventory probe is ignored by default; running it explicitly also requires
separate authorization for the target's live device inventory.

For explicitly authorized disposable root-namespace integration fixtures only,
`--features test-support` adds `--fixture-root ABSOLUTE_PATH`. That protected,
root-owned directory contains an `inventory` of `seat-name<TAB>basename` lines
and caller-created regular files. Symlinks, hard links and special files are
rejected. This replaces discovery entirely: no monitor, udev scan or brokered
hardware is admitted, including the synthetic `/dev/null` opening. Real ACL
operations apply only to the pinned disposable files. Do not ship this feature
in production packages; missing namespace/root-runner prerequisites are skips,
not evidence that the integration passed.

## Native contract

The root-protected control socket defaults to `/run/seat-deviced/control.sock`.
`--control-socket ABSOLUTE_PATH` explicitly selects another protected endpoint.
The example manifest belongs in seat-contextd's manifest directory. There is no
mandatory startup ordering: contextd attaches lazily.

- `OpenService` with an empty payload returns one owned CLOEXEC seatd stream.
  Final application close is sufficient; no hidden endpoint copy.
- `OpenService` with byte `1` plus a big-endian u32 UID (excluding UINT32_MAX)
  returns a lifetime-only FD. Each live FD-backed demand contributes a direct ACL
  grant for that UID while enabled. Final close ends that demand, not siblings.
- Enable/disable preserve live instances; disable waits for required withdrawal.
  ACK/EOF and effects progress independently of the serialized policy owner.
- Context close and control EOF fence and dispose their own resources. A new
  association cannot skip outstanding cleanup.
- Only a live enabled connection on the compiled VT seat (`seat0`) can request
  a switch using the seatd application protocol. Targets are Linux VTs 1–63,
  including VTs not claimed by contextd. Deviced requests `VT_ACTIVATE`
  directly and reports whether the kernel accepted it, not whether the switch
  completed. Contextd handles release/acquire and withdrawal. Non-VT seats and
  synthetic test brokers do not issue kernel switches.

Inventories exist only while a seat has shadow contexts. Monitor-before-enumerate
reconciliation handles add/remove/change, path replacement and assignment moves.
All old broker/ACL withdrawal precedes any new destination grant, including moves
out of tracked seats. No manual refresh/flush stage is part of the workflow.
Discovery-owner loss fences broker/ACL admission immediately and triggers finite
best-effort shutdown; it never silently leaves a stale inventory serving requests.

Primary DRM, evdev and supported hidraw are brokered; render/DDC/uaccess devices
use direct ACL demands. ACL removal cannot revoke existing descriptors or isolate
same-UID sessions. Kernel failure is not a successful withdrawal receipt. Abrupt
process death is best effort; replacement processes do not reconstruct resources
or certify physical revocation. See [SOURCE.md](SOURCE.md) for extraction history.
