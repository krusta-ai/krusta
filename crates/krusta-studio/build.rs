//! Rebuild the crate when the built UI changes, and refuse to build without it on request.
//!
//! In release builds rust-embed only tracks the files that existed at compile time, so a
//! UI built (or rebuilt) after the first compile would otherwise not be picked up. Cargo
//! scans a directory given to `rerun-if-changed` for any modification.
//!
//! With `KRUSTA_STUDIO_REQUIRE_UI=1` (unset, empty or `0` turn it off; any other value
//! is an error) the build fails when `assets/index.html` is missing,
//! so a release build (the Docker image, `cargo publish`) cannot ship a Studio that only
//! answers "not built". Without it a missing UI is allowed, for contributors who only work
//! on Rust.

use std::env::VarError;
use std::path::Path;

/// Set to `1` to make a missing UI a build error.
const REQUIRE_UI: &str = "KRUSTA_STUDIO_REQUIRE_UI";

fn main() {
    println!("cargo::rerun-if-env-changed={REQUIRE_UI}");
    if Path::new("assets").exists() {
        println!("cargo::rerun-if-changed=assets");
    } else {
        // A missing path would make Cargo rebuild the crate every time. Watch the crate
        // directory instead: it changes when `assets/` is created.
        println!("cargo::rerun-if-changed=.");
    }
    let required = match std::env::var(REQUIRE_UI).as_deref() {
        Err(VarError::NotPresent) | Ok("" | "0") => false,
        Ok("1") => true,
        Err(VarError::NotUnicode(other)) => {
            println!(
                "cargo::error={REQUIRE_UI} must be `1` or `0`, not `{}`",
                other.display()
            );
            return;
        }
        Ok(other) => {
            // `cargo::error` fails the build once the script ends.
            println!("cargo::error={REQUIRE_UI} must be `1` or `0`, not `{other}`");
            return;
        }
    };
    if required && !Path::new("assets/index.html").is_file() {
        println!(
            "cargo::error={REQUIRE_UI}=1 but the Studio UI is not built \
             (crates/krusta-studio/assets/index.html is missing). \
             Run `cargo xtask studio` from the repository root, then build again."
        );
    }
}
