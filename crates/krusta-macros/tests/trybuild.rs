//! Compile tests for `#[tool]`: what must compile and the errors for what must not.
//!
//! Regenerate the `.stderr` files with `TRYBUILD=overwrite cargo test -p krusta-macros`
//! and review the diff.

#[test]
fn ui() {
    let t = trybuild::TestCases::new();
    t.pass("tests/ui/pass/*.rs");
    t.compile_fail("tests/ui/fail/*.rs");
}
