//! The facade re-exports every public `krusta-core` module, so a user never needs
//! `krusta-core` as a direct dependency.

use std::time::Duration;

use krusta::cancel::CancellationToken;
use krusta::claim::{ClaimOutcome, ClaimTtl, Fence, RunClaim};
use krusta::factory::BudgetLimit;
use krusta::id::{RunId, TenantId, WorkerId};
use krusta::journal::StepKind;
use krusta::limits::RateLimiter;
use krusta::policy::{ToolDecision, ToolPolicy};
use krusta::time::Timestamp;

/// Compiles only if the traits and types are reachable through `krusta`.
fn _named(_: &dyn ToolPolicy, _: &dyn RateLimiter, _: StepKind) {}

#[test]
fn core_modules_are_reachable_through_the_facade() {
    let token = CancellationToken::new();
    token.cancel();
    assert!(token.is_cancelled());

    let _: BudgetLimit = BudgetLimit::Tokens;
    let _: ToolDecision = ToolDecision::Allow;

    let ttl = ClaimTtl::try_from(Duration::from_secs(15)).expect("valid ttl");
    assert_eq!(ttl, ClaimTtl::default());
    let claim = RunClaim::new(
        TenantId::local(),
        RunId::generate(),
        WorkerId::generate(),
        1,
        Timestamp(1_700_000_015_000),
        0,
    );
    let fence: Fence = claim.fence();
    assert_eq!(fence.generation(), 1);
    assert!(matches!(
        ClaimOutcome::Claimed(claim),
        ClaimOutcome::Claimed(_)
    ));
}
