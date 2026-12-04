# Multiseatd

This repository contains three independent SGLogin seat services. They share a
Cargo workspace and lockfile, not a process or an installation unit. The seat
context manager coordinates contexts and routes requests to independent seat
service providers.

- [seat-contextd](seat-contextd/README.md) owns seat contexts, authority and VT
  coordination. It provides the context SDK and native control protocol.
- [seat-deviced](seat-deviced/README.md) brokers device access and manages direct
  UID ACL grants and udev seat assignments.
- [seat-powerd](seat-powerd/README.md) provides machine-power policy, FD-backed
  inhibitors and kernel backlight control, with Rust and C SDKs.

## Integration contracts

- [Seat service provider contract](https://github.com/shaitan-machine1/sglogin/blob/master/docs/seat-service-provider-contract.md)
- [Greeter seat contract](https://github.com/shaitan-machine1/sglogin/blob/master/docs/greeter-seat-contract.md)

## Build and test

On Linux, install Rust 1.88 or newer, a C compiler, pkg-config and the libdbus,
libudev and libacl development libraries. Disposable ACL tests require `getfacl`.
Run from the repository root:

```sh
cargo fmt --all -- --check
cargo test --locked --workspace --all-targets --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked --workspace --release
```

To build one service, use `cargo build --locked --release -p seat-contextd`
(or `-p seat-deviced` or `-p seat-powerd`). Leave test-only features disabled for
production builds. Workspace crates resolve one another locally. External Rust
consumers can pin the required crate to an exact commit of this repository; C
consumers use the SDKs via `pkg-config`.

To stage the C SDKs without installing them on the host, run the two Makefile
SDK targets with an absolute disposable `DESTDIR`:

```sh
make -C seat-contextd sdk PREFIX=/usr DESTDIR=/absolute/disposable-stage
make -C seat-powerd sdk PREFIX=/usr DESTDIR=/absolute/disposable-stage
```

Builds use the root `target/` directory by default. Component Makefiles also
accept `TARGET_DIR` or `CARGO_TARGET_DIR`; private-bus scripts accept
`CARGO_TARGET_DIR` or explicit fixture binaries. See the component READMEs for
isolated validation. Source tests do not certify physical hardware or real
machine-power operations.

Project code is [GPL-3.0-only](LICENSE). Component provenance and imported
notices remain with their sources.
