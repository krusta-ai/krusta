//! Rebuild the crate when the built UI changes.
//!
//! In release builds rust-embed only tracks the files that existed at compile time, so a
//! UI built (or rebuilt) after the first compile would otherwise not be picked up. Cargo
//! scans a directory given to `rerun-if-changed` for any modification.

fn main() {
    println!("cargo::rerun-if-changed=assets");
}
