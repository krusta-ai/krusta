//! The facade re-exports every public `krusta-core` module, so a user never needs
//! `krusta-core` as a direct dependency.

use krusta::cancel::CancellationToken;
use krusta::factory::BudgetLimit;
use krusta::journal::StepKind;
use krusta::limits::RateLimiter;
use krusta::policy::{ToolDecision, ToolPolicy};

/// Compiles only if the traits and types are reachable through `krusta`.
fn _named(_: &dyn ToolPolicy, _: &dyn RateLimiter, _: StepKind) {}

#[test]
fn core_modules_are_reachable_through_the_facade() {
    let token = CancellationToken::new();
    token.cancel();
    assert!(token.is_cancelled());

    let _: BudgetLimit = BudgetLimit::Tokens;
    let _: ToolDecision = ToolDecision::Allow;
}
