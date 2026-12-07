//! Run claims (RFC 0012): `claim_run`, `renew_claim`, `release_claim`,
//! `put_fenced_checkpoint` and `transition_fenced_run`.
//!
//! Each check passes without checking more when the store answers `unsupported`: claims
//! are optional. Checks that wait for a claim to expire mostly use a 100 ms TTL and wait
//! 350 ms (a check that orders two expiries uses longer ones), through the `wait` the caller
//! gives, so the suite does not depend on an async runtime.

use std::future::Future;
use std::time::{Duration, Instant};

use krusta_core::ErrorCode;
use krusta_core::claim::{ClaimOutcome, ClaimTtl, Fence, LapsedCursor, RunClaim};
use krusta_core::connector::{Checkpoint, Store};
use krusta_core::id::{AgentId, LeaseName, RunId, TenantId, WorkerId};
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;

use super::{acme, local, unsupported};

/// The claim TTL of checks that wait for expiry.
const SHORT: Duration = Duration::from_millis(100);
/// How long those checks wait: well past [`SHORT`].
const PAST_SHORT: Duration = Duration::from_millis(350);

/// Runs every claim check against stores from `make` (fresh or shared). `wait` must sleep
/// for the given duration, for example `tokio::time::sleep`.
pub async fn run_all<S, F, W, Fut>(make: F, wait: W)
where
    S: Store,
    F: Fn() -> S,
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    claiming_a_missing_run_is_not_found(make()).await;
    a_live_claim_is_held_for_everyone(make()).await;
    finished_runs_are_never_claimed(make()).await;
    a_run_finished_under_a_live_claim_is_finished(make()).await;
    run_writes_leave_the_claim_alone(make()).await;
    a_release_frees_the_run_and_keeps_the_generation(make()).await;
    expiry_checks(&make, &wait).await;
    fenced_transitions_follow_the_claim(make()).await;
    fences_of_another_run_are_internal(make()).await;
    a_run_never_claimed_takes_no_fenced_writes(make()).await;
    concurrent_claims_have_one_winner(make()).await;
    claims_stay_in_their_tenant(make()).await;
    recovery_checks(&make, &wait).await;
}

/// The recovery checks: lapsed claims and named leases. Each passes without checking
/// more when the store answers `unsupported`.
pub async fn recovery_checks<S, F, W, Fut>(make: &F, wait: &W)
where
    S: Store,
    F: Fn() -> S,
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    lapsed_claims_are_listed_for_recovery(make(), wait).await;
    lapsed_claims_are_oldest_first_and_limited(make(), wait).await;
    lapsed_claim_lists_are_limited(make()).await;
    a_named_lease_has_one_holder(make()).await;
    an_expired_lease_is_free(make(), wait).await;
    holding_a_lease_again_extends_it(make(), wait).await;
}

/// The checks that wait for a claim to expire.
async fn expiry_checks<S, F, W, Fut>(make: &F, wait: &W)
where
    S: Store,
    F: Fn() -> S,
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    renewing_extends_the_claim(make(), wait).await;
    an_expired_claim_is_taken_over_and_fences_the_old_worker(make(), wait).await;
    an_expired_claim_nobody_took_stays_current(make(), wait).await;
    concurrent_takeovers_have_one_winner(make(), wait).await;
}

fn ttl(duration: Duration) -> ClaimTtl {
    ClaimTtl::try_from(duration).expect("ClaimTtl::try_from")
}

fn pending_run() -> Run {
    Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"))
}

fn running(run: &Run) -> Run {
    let mut next = run.clone();
    next.transition(RunStatus::Running)
        .expect("Run::transition to running");
    next
}

fn checkpoint(run: &RunId, seq: u64) -> Checkpoint {
    Checkpoint {
        run_id: run.clone(),
        seq,
        state: serde_json::json!({ "seq": seq }),
        created_at: Timestamp::now(),
        journal_seq: None,
        state_version: 0,
    }
}

/// Stores `run` and claims it for `owner`, or `None` when the store has no claims.
async fn claimed(
    store: &impl Store,
    run: &Run,
    owner: &WorkerId,
    ttl: ClaimTtl,
) -> Option<RunClaim> {
    store.put_run(run).await.expect("put_run");
    let outcome = store.claim_run(&run.tenant_id, &run.id, owner, ttl).await;
    if unsupported(&outcome) {
        return None;
    }
    match outcome.expect("claim_run") {
        ClaimOutcome::Claimed(claim) => Some(claim),
        other => panic!("the first claim of a run was not taken: {other:?}"),
    }
}

fn expect_held(outcome: ClaimOutcome) -> RunClaim {
    match outcome {
        ClaimOutcome::Held(claim) => claim,
        other => panic!("expected the run to be held, got {other:?}"),
    }
}

fn expect_claimed(outcome: ClaimOutcome) -> RunClaim {
    match outcome {
        ClaimOutcome::Claimed(claim) => claim,
        other => panic!("expected the run to be claimed, got {other:?}"),
    }
}

fn assert_code<T: std::fmt::Debug>(result: krusta_core::Result<T>, code: ErrorCode, what: &str) {
    match result {
        Err(err) => assert_eq!(err.code(), code, "{what}: {err}"),
        Ok(value) => panic!("{what}: expected {code:?}, got Ok({value:?})"),
    }
}

/// `claim_run` on a run that does not exist fails with `not_found`.
pub async fn claiming_a_missing_run_is_not_found(store: impl Store) {
    let result = store
        .claim_run(
            &local(),
            &RunId::generate(),
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await;
    if unsupported(&result) {
        return;
    }
    assert_code(result, ErrorCode::NotFound, "claim_run (missing run)");
}

/// The first claim has generation 1 and no takeovers; while it is live, every other claim,
/// its owner's included, gets `Held` with it and changes nothing.
pub async fn a_live_claim_is_held_for_everyone(store: impl Store) {
    let run = pending_run();
    let (a, b) = (WorkerId::generate(), WorkerId::generate());
    let Some(claim) = claimed(&store, &run, &a, ClaimTtl::DEFAULT).await else {
        return;
    };
    assert_eq!(claim.tenant_id, local());
    assert_eq!(claim.run_id, run.id);
    assert_eq!(claim.owner, a);
    assert_eq!(claim.generation, 1);
    assert_eq!(claim.takeovers, 0);
    let now = Timestamp::now().as_millis();
    assert!(
        claim.expires_at.as_millis() > now
            && claim.expires_at.as_millis() <= now + ClaimTtl::DEFAULT.as_millis() + 10_000,
        "expires_at {:?} is not about 15 s from now",
        claim.expires_at
    );
    for owner in [&b, &a] {
        let held = store
            .claim_run(&local(), &run.id, owner, ClaimTtl::DEFAULT)
            .await
            .expect("claim_run (held)");
        assert_eq!(expect_held(held), claim);
    }
}

/// A run in a terminal status is never claimed, even while the claim of the worker that
/// finished it is still live.
pub async fn a_run_finished_under_a_live_claim_is_finished(store: impl Store) {
    let run = pending_run();
    let Some(claim) = claimed(&store, &run, &WorkerId::generate(), ClaimTtl::DEFAULT).await else {
        return;
    };
    let started = running(&run);
    let mut done = started.clone();
    done.transition(RunStatus::Completed)
        .expect("Run::transition to completed");
    let fence = claim.fence();
    for (from, to) in [(RunStatus::Pending, &started), (RunStatus::Running, &done)] {
        assert!(
            store
                .transition_fenced_run(&local(), &run.id, from, to, &fence)
                .await
                .expect("transition_fenced_run")
        );
    }
    let outcome = store
        .claim_run(&local(), &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .expect("claim_run (completed, claim live)");
    assert_eq!(outcome, ClaimOutcome::Finished);
}

/// `put_run` and `transition_run` do not touch the run's claim: it stays held, and its
/// fence still writes. Under a current fence, the fenced writes keep the rules of the
/// unfenced ones (the next `seq`, the tenant of the run).
pub async fn run_writes_leave_the_claim_alone(store: impl Store) {
    let run = pending_run();
    let Some(claim) = claimed(&store, &run, &WorkerId::generate(), ClaimTtl::DEFAULT).await else {
        return;
    };
    store.put_run(&run).await.expect("put_run (again)");
    let started = running(&run);
    assert!(
        store
            .transition_run(&local(), &run.id, RunStatus::Pending, &started)
            .await
            .expect("transition_run")
    );
    let held = store
        .claim_run(&local(), &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .expect("claim_run (after run writes)");
    assert_eq!(expect_held(held), claim);
    let fence = claim.fence();
    assert_code(
        store
            .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 1), &fence)
            .await,
        ErrorCode::Conflict,
        "put_fenced_checkpoint (seq 1 first)",
    );
    store
        .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 0), &fence)
        .await
        .expect("put_fenced_checkpoint (after run writes)");
    let mut elsewhere = started.clone();
    elsewhere.tenant_id = acme();
    assert_code(
        store
            .transition_fenced_run(&local(), &run.id, RunStatus::Running, &elsewhere, &fence)
            .await,
        ErrorCode::Internal,
        "transition_fenced_run (a run of another tenant)",
    );
}

/// A run in a terminal status is never claimed.
pub async fn finished_runs_are_never_claimed(store: impl Store) {
    let mut run = running(&pending_run());
    run.transition(RunStatus::Completed)
        .expect("Run::transition to completed");
    store.put_run(&run).await.expect("put_run");
    let outcome = store
        .claim_run(&local(), &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await;
    if unsupported(&outcome) {
        return;
    }
    assert_eq!(
        outcome.expect("claim_run (completed)"),
        ClaimOutcome::Finished
    );
}

/// `renew_claim` moves `expires_at` and keeps the generation; a missing run is
/// `not_found`.
pub async fn renewing_extends_the_claim<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let run = pending_run();
    let Some(claim) = claimed(&store, &run, &WorkerId::generate(), ttl(SHORT)).await else {
        return;
    };
    let renewed = store
        .renew_claim(&local(), &claim.fence(), ClaimTtl::DEFAULT)
        .await
        .expect("renew_claim");
    assert_eq!(renewed.generation, claim.generation);
    assert_eq!(renewed.owner, claim.owner);
    assert_eq!(renewed.takeovers, claim.takeovers);
    assert!(
        renewed.expires_at > claim.expires_at,
        "renew_claim kept expires_at"
    );
    // Past the first TTL, the renewed claim is still live.
    wait(PAST_SHORT).await;
    let held = store
        .claim_run(&local(), &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .expect("claim_run (renewed)");
    assert_eq!(expect_held(held), renewed);

    let missing = Fence::new(RunId::generate(), 1);
    assert_code(
        store
            .renew_claim(&local(), &missing, ClaimTtl::DEFAULT)
            .await,
        ErrorCode::NotFound,
        "renew_claim (missing run)",
    );
}

/// A release frees the run at once: the next claim gets the next generation and no
/// takeovers, the old fence can neither write nor renew, and releasing again (or with a
/// stale fence, or for a missing run) does nothing.
pub async fn a_release_frees_the_run_and_keeps_the_generation(store: impl Store) {
    let run = pending_run();
    let (a, b) = (WorkerId::generate(), WorkerId::generate());
    let Some(first) = claimed(&store, &run, &a, ClaimTtl::DEFAULT).await else {
        return;
    };
    store
        .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 0), &first.fence())
        .await
        .expect("put_fenced_checkpoint (current)");
    store
        .release_claim(&local(), &first.fence())
        .await
        .expect("release_claim");
    store
        .release_claim(&local(), &first.fence())
        .await
        .expect("release_claim (again)");
    store
        .release_claim(&local(), &Fence::new(RunId::generate(), 1))
        .await
        .expect("release_claim (missing run)");
    assert_code(
        store
            .renew_claim(&local(), &first.fence(), ClaimTtl::DEFAULT)
            .await,
        ErrorCode::Conflict,
        "renew_claim (released)",
    );
    assert_code(
        store
            .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 1), &first.fence())
            .await,
        ErrorCode::Conflict,
        "put_fenced_checkpoint (released)",
    );

    let second = expect_claimed(
        store
            .claim_run(&local(), &run.id, &b, ClaimTtl::DEFAULT)
            .await
            .expect("claim_run (after release)"),
    );
    assert_eq!(second.generation, 2);
    assert_eq!(second.takeovers, 0);
    assert_eq!(second.owner, b);
    // A stale release leaves the new claim alone.
    store
        .release_claim(&local(), &first.fence())
        .await
        .expect("release_claim (stale)");
    let held = store
        .claim_run(&local(), &run.id, &a, ClaimTtl::DEFAULT)
        .await
        .expect("claim_run (held by b)");
    assert_eq!(expect_held(held), second);
}

/// Two workers on one store: once worker A's claim expires, worker B takes the run with
/// the next generation and one takeover, and A's fence can no longer renew, write a
/// checkpoint or change the run. Takeovers keep counting until a release.
pub async fn an_expired_claim_is_taken_over_and_fences_the_old_worker<W, Fut>(
    store: impl Store,
    wait: &W,
) where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let run = pending_run();
    let (a, b) = (WorkerId::generate(), WorkerId::generate());
    let Some(first) = claimed(&store, &run, &a, ttl(SHORT)).await else {
        return;
    };
    wait(PAST_SHORT).await;
    let second = expect_claimed(
        store
            .claim_run(&local(), &run.id, &b, ttl(SHORT))
            .await
            .expect("claim_run (expired)"),
    );
    assert_eq!((second.generation, second.takeovers), (2, 1));
    assert_eq!(second.owner, b);

    a_stale_fence_changes_nothing(&store, &run, &first.fence()).await;
    store
        .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 0), &second.fence())
        .await
        .expect("put_fenced_checkpoint (new owner)");

    wait(PAST_SHORT).await;
    let third = expect_claimed(
        store
            .claim_run(&local(), &run.id, &a, ClaimTtl::DEFAULT)
            .await
            .expect("claim_run (expired again)"),
    );
    assert_eq!((third.generation, third.takeovers), (3, 2));
    takeovers_follow_renewals_releases_and_owners(&store, &run, &third, wait).await;
}

/// From `held`, a claim on `run` with takeovers: a renewal keeps them, a takeover by the
/// same owner adds one, and a release resets them.
async fn takeovers_follow_renewals_releases_and_owners<W, Fut>(
    store: &impl Store,
    run: &Run,
    held: &RunClaim,
    wait: &W,
) where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let renewed = store
        .renew_claim(&local(), &held.fence(), ttl(SHORT))
        .await
        .expect("renew_claim (with takeovers)");
    assert_eq!(renewed.takeovers, held.takeovers);
    wait(PAST_SHORT).await;
    let same_owner = expect_claimed(
        store
            .claim_run(&local(), &run.id, &held.owner, ClaimTtl::DEFAULT)
            .await
            .expect("claim_run (its own expired claim)"),
    );
    assert_eq!(
        (same_owner.generation, same_owner.takeovers),
        (held.generation + 1, held.takeovers + 1)
    );
    store
        .release_claim(&local(), &same_owner.fence())
        .await
        .expect("release_claim");
    let fresh = expect_claimed(
        store
            .claim_run(&local(), &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
            .await
            .expect("claim_run (after release)"),
    );
    assert_eq!(
        (fresh.generation, fresh.takeovers),
        (same_owner.generation + 1, 0)
    );
}

/// `old`, a fence of `run` (stored, pending, without checkpoints) that was taken over,
/// can neither renew, write a checkpoint nor change the run.
async fn a_stale_fence_changes_nothing(store: &impl Store, run: &Run, old: &Fence) {
    assert_code(
        store.renew_claim(&local(), old, ClaimTtl::DEFAULT).await,
        ErrorCode::Conflict,
        "renew_claim (taken over)",
    );
    assert_code(
        store
            .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 0), old)
            .await,
        ErrorCode::Conflict,
        "put_fenced_checkpoint (taken over)",
    );
    assert_eq!(
        store
            .latest_checkpoint(&local(), &run.id)
            .await
            .expect("latest_checkpoint"),
        None,
        "a stale fence wrote a checkpoint"
    );
    assert_code(
        store
            .transition_fenced_run(&local(), &run.id, RunStatus::Pending, &running(run), old)
            .await,
        ErrorCode::Conflict,
        "transition_fenced_run (taken over)",
    );
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(run.clone()),
        "a stale fence changed the run"
    );
}

/// Expiry alone does not make a fence stale: while nobody claimed the run again, its
/// worker still writes and renews.
pub async fn an_expired_claim_nobody_took_stays_current<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let run = pending_run();
    let Some(claim) = claimed(&store, &run, &WorkerId::generate(), ttl(SHORT)).await else {
        return;
    };
    wait(PAST_SHORT).await;
    store
        .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 0), &claim.fence())
        .await
        .expect("put_fenced_checkpoint (expired, not taken)");
    let renewed = store
        .renew_claim(&local(), &claim.fence(), ClaimTtl::DEFAULT)
        .await
        .expect("renew_claim (expired, not taken)");
    assert_eq!(renewed.generation, claim.generation);
}

/// `transition_fenced_run` follows `transition_run` under a current fence.
pub async fn fenced_transitions_follow_the_claim(store: impl Store) {
    let run = pending_run();
    let Some(claim) = claimed(&store, &run, &WorkerId::generate(), ClaimTtl::DEFAULT).await else {
        return;
    };
    let next = running(&run);
    let fence = claim.fence();
    let wrong_from = store
        .transition_fenced_run(&local(), &run.id, RunStatus::Running, &next, &fence)
        .await
        .expect("transition_fenced_run (wrong from)");
    assert!(!wrong_from, "transition_fenced_run ignored `from`");
    assert!(
        store
            .transition_fenced_run(&local(), &run.id, RunStatus::Pending, &next, &fence)
            .await
            .expect("transition_fenced_run")
    );
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(next.clone())
    );
    let other = pending_run();
    assert_code(
        store
            .transition_fenced_run(&local(), &run.id, RunStatus::Running, &other, &fence)
            .await,
        ErrorCode::InvalidInput,
        "transition_fenced_run (another run given)",
    );
    // The arguments are checked before the fence: a wrong `to` is the caller's input
    // whatever the fence.
    for (fence, what) in [
        (
            Fence::new(run.id.clone(), claim.generation + 1),
            "a stale fence",
        ),
        (Fence::new(other.id.clone(), 1), "a fence of another run"),
    ] {
        assert_code(
            store
                .transition_fenced_run(&local(), &run.id, RunStatus::Running, &other, &fence)
                .await,
            ErrorCode::InvalidInput,
            &format!("transition_fenced_run (another run given, {what})"),
        );
    }
}

/// A fenced write whose fence is for another run is `internal` and writes nothing.
pub async fn fences_of_another_run_are_internal(store: impl Store) {
    let run = pending_run();
    let other = pending_run();
    let Some(claim) = claimed(&store, &run, &WorkerId::generate(), ClaimTtl::DEFAULT).await else {
        return;
    };
    store.put_run(&other).await.expect("put_run (other)");
    assert_code(
        store
            .put_fenced_checkpoint(&local(), &checkpoint(&other.id, 0), &claim.fence())
            .await,
        ErrorCode::Internal,
        "put_fenced_checkpoint (fence of another run)",
    );
    assert_code(
        store
            .transition_fenced_run(
                &local(),
                &other.id,
                RunStatus::Pending,
                &running(&other),
                &claim.fence(),
            )
            .await,
        ErrorCode::Internal,
        "transition_fenced_run (fence of another run)",
    );
    assert_eq!(
        store
            .latest_checkpoint(&local(), &other.id)
            .await
            .expect("latest_checkpoint"),
        None
    );
    assert_eq!(
        store.get_run(&local(), &other.id).await.expect("get_run"),
        Some(other)
    );
}

/// A fence is current only while its claim exists: on a run nobody claimed, fenced
/// writes are refused with `conflict` and change nothing.
pub async fn a_run_never_claimed_takes_no_fenced_writes(store: impl Store) {
    let run = pending_run();
    store.put_run(&run).await.expect("put_run");
    let probe = store
        .claim_run(
            &local(),
            &RunId::generate(),
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await;
    if unsupported(&probe) {
        return;
    }
    let fence = Fence::new(run.id.clone(), 1);
    assert_code(
        store
            .put_fenced_checkpoint(&local(), &checkpoint(&run.id, 0), &fence)
            .await,
        ErrorCode::Conflict,
        "put_fenced_checkpoint (never claimed)",
    );
    assert_code(
        store
            .transition_fenced_run(
                &local(),
                &run.id,
                RunStatus::Pending,
                &running(&run),
                &fence,
            )
            .await,
        ErrorCode::Conflict,
        "transition_fenced_run (never claimed)",
    );
    assert_code(
        store.renew_claim(&local(), &fence, ClaimTtl::DEFAULT).await,
        ErrorCode::Conflict,
        "renew_claim (never claimed)",
    );
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(run.clone())
    );
    assert_eq!(
        store
            .latest_checkpoint(&local(), &run.id)
            .await
            .expect("latest_checkpoint"),
        None
    );
}

/// Workers racing for one free run: exactly one claims it.
pub async fn concurrent_claims_have_one_winner(store: impl Store) {
    let run = pending_run();
    store.put_run(&run).await.expect("put_run");
    let probe = store
        .claim_run(
            &local(),
            &RunId::generate(),
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await;
    if unsupported(&probe) {
        return;
    }
    let attempts = (0..8).map(|_| {
        let worker = WorkerId::generate();
        let store = &store;
        let id = run.id.clone();
        async move {
            store
                .claim_run(&local(), &id, &worker, ClaimTtl::DEFAULT)
                .await
                .expect("claim_run (race)")
        }
    });
    let outcomes = futures_util::future::join_all(attempts).await;
    let winners = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, ClaimOutcome::Claimed(_)))
        .count();
    assert_eq!(winners, 1, "{outcomes:?}");
}

/// Workers that race to take over the same expired claim: exactly one wins, with the
/// next generation.
pub async fn concurrent_takeovers_have_one_winner<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let run = pending_run();
    let Some(first) = claimed(&store, &run, &WorkerId::generate(), ttl(SHORT)).await else {
        return;
    };
    wait(PAST_SHORT).await;
    let attempts = (0..8).map(|_| {
        let worker = WorkerId::generate();
        let store = &store;
        let id = run.id.clone();
        async move {
            store
                .claim_run(&local(), &id, &worker, ClaimTtl::DEFAULT)
                .await
                .expect("claim_run (takeover race)")
        }
    });
    let outcomes = futures_util::future::join_all(attempts).await;
    let winners: Vec<&RunClaim> = outcomes
        .iter()
        .filter_map(|outcome| match outcome {
            ClaimOutcome::Claimed(claim) => Some(claim),
            _ => None,
        })
        .collect();
    assert_eq!(winners.len(), 1, "{outcomes:?}");
    assert_eq!(winners[0].generation, first.generation + 1);
    assert_eq!(winners[0].takeovers, 1);
}

/// The same run id in two tenants has two independent claims. Skipped (passes) when the
/// store answers `unsupported` for `acme`.
pub async fn claims_stay_in_their_tenant(store: impl Store) {
    let ours = pending_run();
    let mut theirs = ours.clone();
    theirs.tenant_id = acme();
    let put = store.put_run(&theirs).await;
    if unsupported(&put) {
        return;
    }
    put.expect("put_run (acme)");
    let Some(claim) = claimed(&store, &ours, &WorkerId::generate(), ClaimTtl::DEFAULT).await else {
        return;
    };
    let acme_claim = expect_claimed(
        store
            .claim_run(
                &acme(),
                &theirs.id,
                &WorkerId::generate(),
                ClaimTtl::DEFAULT,
            )
            .await
            .expect("claim_run (acme)"),
    );
    assert_eq!(
        acme_claim.generation, 1,
        "the acme run saw the default claim"
    );
    assert_eq!(acme_claim.tenant_id, acme());
    // A fence is checked in its tenant: once the default run is at generation 2, its
    // fence does not write in acme, where the run is at generation 1.
    store
        .release_claim(&local(), &claim.fence())
        .await
        .expect("release_claim (default)");
    let claim = expect_claimed(
        store
            .claim_run(&local(), &ours.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
            .await
            .expect("claim_run (default, again)"),
    );
    assert_eq!(claim.generation, 2);
    assert_code(
        store
            .put_fenced_checkpoint(&acme(), &checkpoint(&theirs.id, 0), &claim.fence())
            .await,
        ErrorCode::Conflict,
        "put_fenced_checkpoint (a default fence in acme)",
    );
    store
        .release_claim(
            &TenantId::try_from("other").expect("TenantId"),
            &claim.fence(),
        )
        .await
        .expect("release_claim (other tenant)");
    let held = store
        .claim_run(&local(), &ours.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .expect("claim_run (default)");
    assert_eq!(
        expect_held(held),
        claim,
        "a release in another tenant freed the run"
    );
}

/// Four claimed runs: one with a short claim, one with a long one, one with a short claim
/// whose run then completed, and one with a short claim that was released.
async fn four_claims_of_each_kind(store: &impl Store) -> [Run; 4] {
    let worker = WorkerId::generate();
    let (lapsed, live, finished, released) =
        (pending_run(), pending_run(), pending_run(), pending_run());
    for (run, claim_ttl) in [
        (&lapsed, ttl(SHORT)),
        (&live, ClaimTtl::DEFAULT),
        (&finished, ttl(SHORT)),
        (&released, ttl(SHORT)),
    ] {
        claimed(store, run, &worker, claim_ttl)
            .await
            .expect("claim_run");
    }
    let mut done = running(&finished);
    done.transition(RunStatus::Completed)
        .expect("Run::transition to completed");
    store.put_run(&done).await.expect("put_run (completed)");
    let fence = Fence::new(released.id.clone(), 1);
    store
        .release_claim(&local(), &fence)
        .await
        .expect("release_claim");
    [lapsed, live, finished, released]
}

/// The lapsed claims among `runs`, in the order the store listed them.
async fn lapsed_among(store: &impl Store, grace: Duration, runs: &[&RunId]) -> Vec<RunId> {
    store
        .list_lapsed_claims(grace, None, 10_000)
        .await
        .expect("list_lapsed_claims")
        .into_iter()
        .filter(|claim| runs.contains(&&claim.run_id))
        .map(|claim| claim.run_id)
        .collect()
}

/// `lapsed` expired about 250 ms ago: it is listed with a shorter grace, not a longer one.
async fn graces_are_counted_from_the_expiry(store: &impl Store, lapsed: &RunId, ours: &[&RunId]) {
    // It expired about 250 ms ago: a grace of 100 ms (not 100 s) still lists it.
    assert_eq!(
        lapsed_among(store, Duration::from_millis(100), ours).await,
        vec![lapsed.clone()],
        "a grace read in the wrong unit"
    );
    assert_eq!(
        lapsed_among(store, Duration::from_secs(30), ours).await,
        Vec::<RunId>::new(),
        "a claim inside the grace period was listed"
    );
}

/// Only claims that expired without a release, `grace` ago or more, of runs still active
/// are lapsed, in any tenant; claiming such a run again takes it off the list. Skipped
/// (passes) for a store without recovery.
pub async fn lapsed_claims_are_listed_for_recovery<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    if unsupported(&store.list_lapsed_claims(Duration::ZERO, None, 1).await) {
        return;
    }
    let [lapsed, live, finished, released] = four_claims_of_each_kind(&store).await;
    wait(PAST_SHORT).await;

    let ours = [&lapsed.id, &live.id, &finished.id, &released.id];
    assert_eq!(
        lapsed_among(&store, Duration::ZERO, &ours).await,
        vec![lapsed.id.clone()]
    );
    graces_are_counted_from_the_expiry(&store, &lapsed.id, &ours).await;
    let restarted = store
        .claim_run(
            &local(),
            &lapsed.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .expect("claim_run (restart)");
    assert!(
        matches!(restarted, ClaimOutcome::Claimed(_)),
        "{restarted:?}"
    );
    assert_eq!(
        lapsed_among(&store, Duration::ZERO, &ours).await,
        Vec::<RunId>::new()
    );
}

/// Lapsed claims come oldest `expires_at` first, across tenants, and `limit` caps them.
pub async fn lapsed_claims_are_oldest_first_and_limited<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    /// The TTL of the run claimed first.
    const FIRST_TTL: Duration = Duration::from_secs(1);
    if unsupported(&store.list_lapsed_claims(Duration::ZERO, None, 1).await) {
        return;
    }
    // The run created and claimed first expires last, and its tenant (`acme`) sorts before
    // the other's: only the expiry's order lists `second` first, not the run id's, the
    // insertion's or the tenant's. `first`'s TTL is long enough that `second` still expires
    // first when claiming it takes a slow database most of a second.
    let worker = WorkerId::generate();
    let mut first = pending_run();
    first.tenant_id = acme();
    if unsupported(&store.put_run(&first).await) {
        first.tenant_id = local();
    }
    claimed(&store, &first, &worker, ttl(FIRST_TTL))
        .await
        .expect("claim_run (first)");
    let second = pending_run();
    claimed(&store, &second, &worker, ttl(SHORT))
        .await
        .expect("claim_run (second)");
    wait(FIRST_TTL + Duration::from_millis(150)).await;
    let ours = [&first.id, &second.id];
    assert_eq!(
        lapsed_among(&store, Duration::ZERO, &ours).await,
        vec![second.id.clone(), first.id.clone()]
    );
    let all = limits_and_order_hold(&store).await;
    pages_resume_after_their_cursor(&store, &second.id, &first.id).await;
    let first_claim = all
        .iter()
        .find(|claim| claim.run_id == first.id)
        .expect("the first claim is listed");
    assert_eq!(first_claim.tenant_id, first.tenant_id);
}

/// With two lapsed claims or more, `limit` caps the list, after sorting it, and every list
/// is oldest first. Returns the whole list.
async fn limits_and_order_hold(store: &impl Store) -> Vec<RunClaim> {
    let all = store
        .list_lapsed_claims(Duration::ZERO, None, 10_000)
        .await
        .expect("list_lapsed_claims");
    assert!(
        all.windows(2)
            .all(|pair| pair[0].expires_at <= pair[1].expires_at),
        "lapsed claims are not oldest first"
    );
    let none = store
        .list_lapsed_claims(Duration::ZERO, None, 0)
        .await
        .expect("list_lapsed_claims (limit 0)");
    assert_eq!(none, Vec::new());
    let oldest = store
        .list_lapsed_claims(Duration::ZERO, None, 1)
        .await
        .expect("list_lapsed_claims (limit 1)");
    assert_eq!(
        oldest
            .iter()
            .map(|claim| claim.expires_at)
            .collect::<Vec<_>>(),
        vec![all[0].expires_at],
        "limit 1 did not keep the oldest lapsed claim"
    );
    all
}

/// Every lapsed claim, read one page of one claim at a time through the cursor.
async fn paged_lapsed(store: &impl Store) -> Vec<RunClaim> {
    let mut all: Vec<RunClaim> = Vec::new();
    loop {
        let after = all.last().map(LapsedCursor::after);
        let page = store
            .list_lapsed_claims(Duration::ZERO, after.as_ref(), 1)
            .await
            .expect("list_lapsed_claims (page)");
        match page.as_slice() {
            [] => return all,
            [claim] => {
                assert!(
                    !all.iter().any(|seen| seen.run_id == claim.run_id),
                    "a page repeated the claim of run `{}`",
                    claim.run_id
                );
                all.push(claim.clone());
            }
            more => panic!("a page of limit 1 had {} claims", more.len()),
        }
    }
}

/// Paging with [`LapsedCursor`] walks the lapsed claims in order, `older` before `newer`,
/// with no claim twice, and a page starts just after its cursor's claim.
async fn pages_resume_after_their_cursor(store: &impl Store, older: &RunId, newer: &RunId) {
    let paged = paged_lapsed(store).await;
    assert!(
        paged
            .windows(2)
            .all(|pair| pair[0].expires_at <= pair[1].expires_at),
        "paged lapsed claims are not oldest first"
    );
    let ours: Vec<&RunId> = paged
        .iter()
        .map(|claim| &claim.run_id)
        .filter(|run| *run == older || *run == newer)
        .collect();
    assert_eq!(ours, vec![older, newer], "paging lost or reordered a claim");
    let older_claim = paged
        .iter()
        .find(|claim| &claim.run_id == older)
        .expect("the older claim is paged");
    let rest = store
        .list_lapsed_claims(
            Duration::ZERO,
            Some(&LapsedCursor::after(older_claim)),
            10_000,
        )
        .await
        .expect("list_lapsed_claims (after the older claim)");
    assert!(
        !rest.iter().any(|claim| &claim.run_id == older),
        "a page included its cursor's claim"
    );
    assert!(
        rest.iter().any(|claim| &claim.run_id == newer),
        "a page skipped the claim after its cursor"
    );
}

/// One owner at a time holds a named lease: another gets `None` until the holder releases
/// it, and the holder keeps it by holding it again.
pub async fn a_named_lease_has_one_holder(store: impl Store) {
    let name =
        LeaseName::try_from(format!("test_{}", WorkerId::generate())).expect("LeaseName::try_from");
    let (a, b) = (WorkerId::generate(), WorkerId::generate());
    let first = store.hold_lease(&name, &a, ClaimTtl::DEFAULT).await;
    if unsupported(&first) {
        return;
    }
    let first = first.expect("hold_lease").expect("a free lease is taken");
    assert_eq!((&first.name, &first.owner), (&name, &a));
    assert_eq!(
        store
            .hold_lease(&name, &b, ClaimTtl::DEFAULT)
            .await
            .expect("hold_lease (b)"),
        None
    );
    let kept = store
        .hold_lease(&name, &a, ClaimTtl::DEFAULT)
        .await
        .expect("hold_lease (a again)")
        .expect("the holder keeps its lease");
    assert!(kept.expires_at >= first.expires_at);

    store
        .release_lease(&name, &b)
        .await
        .expect("release_lease (b)");
    assert_eq!(
        store
            .hold_lease(&name, &b, ClaimTtl::DEFAULT)
            .await
            .expect("hold_lease (b, after its release)"),
        None,
        "a release by another owner freed the lease"
    );
    store
        .release_lease(&name, &a)
        .await
        .expect("release_lease (a)");
    store
        .hold_lease(&name, &b, ClaimTtl::DEFAULT)
        .await
        .expect("hold_lease (b, released)")
        .expect("a released lease is free");
}

/// The holder that holds its lease again extends it to `ttl` from then: once the first
/// expiry has passed, another owner still cannot take it.
///
/// The first expiry is at most `LEASE` after the first hold returned, and the renewed one
/// at least `LEASE` after the renewal started, a whole `RENEW_AFTER` later. The check runs
/// just past the first expiry, measured from when the first hold returned, so slow store
/// calls only shorten a margin of about `RENEW_AFTER - 150 ms`.
pub async fn holding_a_lease_again_extends_it<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    const LEASE: Duration = Duration::from_secs(2);
    const RENEW_AFTER: Duration = Duration::from_secs(1);
    let name =
        LeaseName::try_from(format!("test_{}", WorkerId::generate())).expect("LeaseName::try_from");
    let (a, b) = (WorkerId::generate(), WorkerId::generate());
    let first = store.hold_lease(&name, &a, ttl(LEASE)).await;
    if unsupported(&first) {
        return;
    }
    first.expect("hold_lease").expect("a free lease is taken");
    let past_first_expiry = Instant::now() + LEASE + Duration::from_millis(150);
    wait(RENEW_AFTER).await;
    store
        .hold_lease(&name, &a, ttl(LEASE))
        .await
        .expect("hold_lease (a again)")
        .expect("the holder keeps its lease");
    wait(past_first_expiry.saturating_duration_since(Instant::now())).await;
    assert_eq!(
        store
            .hold_lease(&name, &b, ttl(LEASE))
            .await
            .expect("hold_lease (b)"),
        None,
        "holding the lease again did not extend it"
    );
}

/// A named lease that expired is free for another owner, who then holds it alone until
/// `ttl` from when it took it.
pub async fn an_expired_lease_is_free<W, Fut>(store: impl Store, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name =
        LeaseName::try_from(format!("test_{}", WorkerId::generate())).expect("LeaseName::try_from");
    let (a, b) = (WorkerId::generate(), WorkerId::generate());
    let first = store.hold_lease(&name, &a, ttl(SHORT)).await;
    if unsupported(&first) {
        return;
    }
    first.expect("hold_lease").expect("a free lease is taken");
    wait(PAST_SHORT).await;
    let before = Timestamp::now().as_millis();
    let taken = store
        .hold_lease(&name, &b, ClaimTtl::DEFAULT)
        .await
        .expect("hold_lease (b, expired)")
        .expect("an expired lease is free");
    assert_eq!(taken.owner, b);
    let expires = taken.expires_at.as_millis();
    let ttl_ms = ClaimTtl::DEFAULT.as_millis();
    assert!(
        expires >= before + ttl_ms - 10_000 && expires <= before + ttl_ms + 10_000,
        "the lease expires at {expires}, not about {ttl_ms} ms after {before}"
    );
    assert_eq!(
        store
            .hold_lease(&name, &a, ClaimTtl::DEFAULT)
            .await
            .expect("hold_lease (a, taken over)"),
        None,
        "the old holder took back a lease another owner holds"
    );
}

/// `list_lapsed_claims` returns at most `limit` claims, none for 0, and refuses a grace
/// over a day.
pub async fn lapsed_claim_lists_are_limited(store: impl Store) {
    if unsupported(&store.list_lapsed_claims(Duration::ZERO, None, 1).await) {
        return;
    }
    assert_eq!(
        store
            .list_lapsed_claims(Duration::ZERO, None, 0)
            .await
            .expect("list_lapsed_claims (limit 0)"),
        Vec::new()
    );
    assert!(
        store
            .list_lapsed_claims(Duration::ZERO, None, 1)
            .await
            .expect("list_lapsed_claims (limit 1)")
            .len()
            <= 1
    );
    assert_code(
        store
            .list_lapsed_claims(Duration::from_secs(86_401), None, 1)
            .await,
        ErrorCode::InvalidInput,
        "list_lapsed_claims (grace over a day)",
    );
}
