//! Run claims: the lease a worker holds on a durable run while it executes it (RFC 0012).
//!
//! A run that loses its process (a crash, a deploy, a blocked worker) must be picked up by
//! another worker exactly once, and the old worker must not overwrite the new owner's
//! state. A worker takes the run's claim with
//! [`RunStore::claim_run`](crate::connector::RunStore::claim_run), renews it while it
//! runs, and gives it up with
//! [`RunStore::release_claim`](crate::connector::RunStore::release_claim). Every write it
//! makes under the claim carries the claim's [`Fence`]; once another worker claimed the
//! run, the store refuses the old fence with `conflict`.
//!
//! These are the types only. The memory store, the conformance suite and the backends
//! implement them in their own changes.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::id::{RunId, TenantId, WorkerId};
use crate::time::Timestamp;

/// Fencing token of a run's claim: the run and the claim's generation.
///
/// A fence is **current** while the run's claim has its generation and was not released.
/// Expiry alone does not make it stale: only a new claim, which bumps the generation, or a
/// release does. So a store compares integers, never two clocks.
///
/// ```
/// use krusta_core::claim::Fence;
/// use krusta_core::id::RunId;
///
/// let run = RunId::generate();
/// let fence = Fence::new(run.clone(), 3);
/// assert_eq!(fence.run_id(), &run);
/// assert_eq!(fence.generation(), 3);
/// assert_ne!(fence, Fence::new(run, 4));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Fence {
    run_id: RunId,
    generation: u64,
}

impl Fence {
    /// The fence of the claim on `run_id` with `generation`. Stores build it from what they
    /// read back; workers get it from [`RunClaim::fence`].
    pub fn new(run_id: RunId, generation: u64) -> Self {
        Self { run_id, generation }
    }

    /// The run the claim is on.
    pub fn run_id(&self) -> &RunId {
        &self.run_id
    }

    /// The claim's generation: 1 for the first claim of the run, one more for every new
    /// claim.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl fmt::Display for Fence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.run_id, self.generation)
    }
}

/// A worker's claim on a run, as the store returns it.
///
/// A store-only record, not a wire type of the HTTP API.
///
/// ```
/// use krusta_core::claim::RunClaim;
/// use krusta_core::id::{RunId, TenantId, WorkerId};
/// use krusta_core::time::Timestamp;
///
/// let claim = RunClaim::new(
///     TenantId::local(),
///     RunId::generate(),
///     WorkerId::generate(),
///     1,
///     Timestamp(1_700_000_015_000),
///     0,
/// );
/// assert_eq!(claim.fence().generation(), 1);
/// assert_eq!(claim.fence().run_id(), &claim.run_id);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RunClaim {
    /// Tenant the run belongs to.
    pub tenant_id: TenantId,
    /// The claimed run.
    pub run_id: RunId,
    /// The worker that holds the claim.
    pub owner: WorkerId,
    /// 1 for the first claim of the run; every new claim adds one, a renewal does not.
    pub generation: u64,
    /// When the claim lapses unless renewed, by the store's clock.
    pub expires_at: Timestamp,
    /// How many times in a row the run was taken from a worker that let its claim lapse;
    /// 0 after a release. The engine lengthens the claim of a run that keeps losing its
    /// workers (RFC 0012).
    pub takeovers: u32,
}

impl RunClaim {
    /// A claim with every field given. Stores build it from what they wrote.
    pub fn new(
        tenant_id: TenantId,
        run_id: RunId,
        owner: WorkerId,
        generation: u64,
        expires_at: Timestamp,
        takeovers: u32,
    ) -> Self {
        Self {
            tenant_id,
            run_id,
            owner,
            generation,
            expires_at,
            takeovers,
        }
    }

    /// The fencing token every write under this claim carries.
    pub fn fence(&self) -> Fence {
        Fence::new(self.run_id.clone(), self.generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn assert_send_sync<T: Send + Sync>() {}
    const _: () = assert_send_sync::<Fence>();
    const _: () = assert_send_sync::<RunClaim>();

    #[test]
    fn a_fence_names_its_run_and_generation() {
        let run = RunId::try_from("run_1").unwrap();
        assert_eq!(Fence::new(run, 7).to_string(), "run_1#7");
    }

    #[test]
    fn claims_round_trip_through_json() {
        let claim = RunClaim::new(
            TenantId::try_from("acme").unwrap(),
            RunId::try_from("run_1").unwrap(),
            WorkerId::try_from("wrk_a").unwrap(),
            2,
            Timestamp(1_000),
            1,
        );
        let json = serde_json::to_value(&claim).unwrap();
        assert_eq!(json["owner"], "wrk_a");
        assert_eq!(json["generation"], 2);
        assert_eq!(serde_json::from_value::<RunClaim>(json).unwrap(), claim);
    }
}
