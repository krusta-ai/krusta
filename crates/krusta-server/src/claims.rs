//! Keeping a run's claim (RFC 0012) while this server executes it.
//!
//! A run started from a queue is claimed before it starts. A task of its own renews the
//! claim every third of its TTL, so a busy agent never starves the renewal. When a renewal
//! answers `conflict` (another worker took the run) or the claim would expire by this
//! process's own clock before it could be renewed, the claim is **lost**: the run stops,
//! and the store refuses every later write under the old fence.

use std::sync::Arc;
use std::time::Duration;

use krusta_core::claim::{ClaimTtl, Fence, RunClaim};
use krusta_core::connector::Store;
use krusta_core::id::TenantId;
use krusta_core::{ErrorCode, Result};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// The claim a live run holds, and the task that renews it.
pub(crate) struct HeldClaim {
    tenant_id: TenantId,
    fence: Fence,
    /// Becomes `true` (never back) when the claim is lost.
    lost: watch::Receiver<bool>,
    /// Renews the claim; aborted when the run leaves or this is dropped.
    keeper: JoinHandle<()>,
}

impl std::fmt::Debug for HeldClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldClaim")
            .field("fence", &self.fence)
            .finish_non_exhaustive()
    }
}

impl HeldClaim {
    /// Keeps `claim`, taken at `taken_at` with `ttl`, renewing it on a spawned task.
    pub(crate) fn keep(
        store: Arc<dyn Store>,
        claim: &RunClaim,
        ttl: ClaimTtl,
        taken_at: Instant,
    ) -> Self {
        let (lost_tx, lost) = watch::channel(false);
        let tenant_id = claim.tenant_id.clone();
        let fence = claim.fence();
        let keeper = tokio::spawn(renew(
            store,
            tenant_id.clone(),
            fence.clone(),
            ttl,
            taken_at,
            lost_tx,
        ));
        Self {
            tenant_id,
            fence,
            lost,
            keeper,
        }
    }

    /// The fence every write of the run carries.
    pub(crate) fn fence(&self) -> &Fence {
        &self.fence
    }

    /// Whether the claim was lost.
    pub(crate) fn is_lost(&self) -> bool {
        *self.lost.borrow()
    }

    /// Completes once the claim is lost; never when it is not.
    pub(crate) async fn lost(&self) {
        let mut lost = self.lost.clone();
        if lost.wait_for(|lost| *lost).await.is_err() {
            // The keeper stopped without losing the claim (the run left): never lost.
            std::future::pending::<()>().await;
        }
    }

    /// Stops renewing and gives the claim up. A failure is logged: the claim then expires
    /// by itself, and the run is already stored.
    pub(crate) async fn release(&self, store: &dyn Store) {
        self.keeper.abort();
        if self.is_lost() {
            return;
        }
        if let Err(err) = store.release_claim(&self.tenant_id, &self.fence).await {
            tracing::warn!(fence = %self.fence, error = %err, "could not release the run's claim");
        }
    }
}

impl HeldClaim {
    /// Stops renewing without giving the claim up, for a run whose latest state could not
    /// be stored: the claim lapses after its TTL, and recovery (RFC 0012) restarts the run
    /// instead of leaving it active with no claim.
    pub(crate) fn abandon(&self) {
        self.keeper.abort();
        if self.is_lost() {
            return;
        }
        tracing::warn!(fence = %self.fence, "left the run's claim to lapse, for recovery");
    }

    /// Releases the claim when `stored` (the run's latest state is stored), and abandons it
    /// otherwise ([`HeldClaim::abandon`]).
    pub(crate) async fn finish(&self, store: &dyn Store, stored: bool) {
        if stored {
            self.release(store).await;
        } else {
            self.abandon();
        }
    }
}

impl Drop for HeldClaim {
    fn drop(&mut self) {
        self.keeper.abort();
    }
}

/// The most a run's TTL grows after takeovers: 8 times the base.
const MAX_GROWTH: u32 = 8;

/// The TTL of a claim taken from `takeovers` workers in a row: the base doubled per
/// takeover, at most [`MAX_GROWTH`] times the base and [`ClaimTtl::MAX`].
pub(crate) fn grown_ttl(base: ClaimTtl, takeovers: u32) -> ClaimTtl {
    let factor = 1_u32
        .checked_shl(takeovers)
        .unwrap_or(MAX_GROWTH)
        .min(MAX_GROWTH);
    let grown = base.as_duration().saturating_mul(factor);
    ClaimTtl::try_from(grown).unwrap_or(ClaimTtl::MAX)
}

/// How long after sending a claim or renewal this process still counts on it: the TTL less
/// a fifth, so a run stops before the store would let another worker in.
fn lifetime(ttl: ClaimTtl) -> Duration {
    ttl.as_duration().saturating_sub(ttl.as_duration() / 5)
}

/// Renews the claim every third of `ttl` until it is lost or the task is aborted.
async fn renew(
    store: Arc<dyn Store>,
    tenant: TenantId,
    fence: Fence,
    ttl: ClaimTtl,
    taken_at: Instant,
    lost: watch::Sender<bool>,
) {
    let period = ttl.as_duration() / 3;
    // Counted from when the claim (or the last renewal) was sent, not answered.
    let mut deadline = taken_at + lifetime(ttl);
    loop {
        // The next renewal, or the local deadline if it comes first: when renewals keep
        // failing fast, the run still stops before the store's expiry.
        tokio::time::sleep_until((Instant::now() + period).min(deadline)).await;
        match renew_once(store.as_ref(), &tenant, &fence, ttl, deadline).await {
            Renewal::Renewed(until) => deadline = until,
            Renewal::Retry if Instant::now() < deadline => {}
            Renewal::Retry | Renewal::Lost => break,
        }
    }
    tracing::warn!(fence = %fence, "the run lost its claim and stops");
    lost.send_replace(true);
}

/// What one renewal attempt gave.
enum Renewal {
    /// Renewed: the new local deadline.
    Renewed(Instant),
    /// Not renewed, for now (an error or no answer in time).
    Retry,
    /// The claim is gone for good, or the deadline already passed.
    Lost,
}

/// Sends one renewal, waiting for it no longer than `deadline`.
async fn renew_once(
    store: &dyn Store,
    tenant: &TenantId,
    fence: &Fence,
    ttl: ClaimTtl,
    deadline: Instant,
) -> Renewal {
    let sent = Instant::now();
    let Some(left) = deadline.checked_duration_since(sent) else {
        return Renewal::Lost;
    };
    match tokio::time::timeout(left, store.renew_claim(tenant, fence, ttl)).await {
        Ok(Ok(_)) => Renewal::Renewed(sent + lifetime(ttl)),
        Ok(Err(err)) => failed(fence, &err),
        Err(_elapsed) => Renewal::Retry,
    }
}

/// Logs a renewal that failed with `err`, and says whether the claim is gone for good.
fn failed(fence: &Fence, err: &krusta_core::Error) -> Renewal {
    let (outcome, what) = if is_final(err) {
        (Renewal::Lost, "the run's claim was taken")
    } else {
        (Renewal::Retry, "could not renew the run's claim")
    };
    tracing::warn!(fence = %fence, error = %err, "{what}");
    outcome
}

/// Whether a renewal error means the claim is gone for good.
fn is_final(err: &krusta_core::Error) -> bool {
    matches!(err.code(), ErrorCode::Conflict | ErrorCode::NotFound)
}

/// The `conflict` a run reports when it stopped because it lost its claim.
pub(crate) fn lost_error(fence: &Fence) -> krusta_core::Error {
    krusta_core::Error::conflict(format!(
        "the run stopped: this server lost its claim {fence}"
    ))
}

/// Claims `run` for `worker`: `Ok(None)` when the store cannot keep claims (the run then
/// runs unclaimed, as before claims existed).
pub(crate) async fn claim(
    store: &dyn Store,
    tenant: &TenantId,
    run: &krusta_core::id::RunId,
    worker: &krusta_core::id::WorkerId,
    ttl: ClaimTtl,
) -> Result<Option<krusta_core::claim::ClaimOutcome>> {
    match store.claim_run(tenant, run, worker, ttl).await {
        Ok(outcome) => Ok(Some(outcome)),
        Err(err) if err.code() == ErrorCode::Unsupported => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ttl_doubles_per_takeover_up_to_eight_times() {
        let secs = |takeovers| {
            grown_ttl(ClaimTtl::DEFAULT, takeovers)
                .as_duration()
                .as_secs()
        };
        assert_eq!([0, 1, 2, 3, 4, 40].map(secs), [15, 30, 60, 120, 120, 120]);
        assert_eq!(grown_ttl(ClaimTtl::MAX, 3), ClaimTtl::MAX);
    }
}
