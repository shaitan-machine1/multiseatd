// SPDX-License-Identifier: GPL-3.0-only
fn main() {
    // An SDK in a caller-supplied build root must not bake its path into libseat.
    println!("cargo:rustc-cdylib-link-arg=-Wl,-soname,libseat_context.so");
}
