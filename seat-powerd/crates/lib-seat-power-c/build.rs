// SPDX-License-Identifier: GPL-3.0-only
fn main() {
    // Dependency SDK C entrypoints are not part of the power library's ABI.
    println!("cargo:rustc-cdylib-link-arg=-Wl,--exclude-libs,ALL");
    println!("cargo:rustc-cdylib-link-arg=-Wl,-soname,libseat_power.so");
}
