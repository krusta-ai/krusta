//! Rebuild the crate when the built UI changes.
//!
//! In release builds rust-embed only tracks the files that existed at compile time, so a
//! UI built (or rebuilt) after the first compile would otherwise not be picked up. Cargo
//! scans a directory given to `rerun-if-changed` for any modification.

use std::path::Path;

fn main() {
    if Path::new("assets").exists() {
        println!("cargo::rerun-if-changed=assets");
    } else {
        // A missing path would make Cargo rebuild the crate every time. Watch the crate
        // directory instead: it changes when `assets/` is created.
        println!("cargo::rerun-if-changed=.");
    }
}
