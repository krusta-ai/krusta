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
//! The in-memory store implements claims, and `krusta_testkit::store::claims` checks a
//! store against this contract.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{Error, ErrorCode, Result};
use crate::id::{LeaseName, RunId, TenantId, WorkerId};
use crate::time::Timestamp;

/// How long a claim lasts unless renewed: whole milliseconds, from [`ClaimTtl::MIN`] to
/// [`ClaimTtl::MAX`]. Validated once here, so stores never check it again.
///
/// ```
/// use std::time::Duration;
/// use krusta_core::claim::ClaimTtl;
///
/// let ttl = ClaimTtl::try_from(Duration::from_secs(15))?;
/// assert_eq!(ttl.as_millis(), 15_000);
/// assert_eq!(ClaimTtl::default(), ttl);
/// assert!(ClaimTtl::try_from(Duration::ZERO).is_err());
/// assert!(ClaimTtl::try_from(Duration::from_micros(1_500)).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClaimTtl(Duration);

impl ClaimTtl {
    /// The shortest claim: one millisecond.
    pub const MIN: Self = Self(Duration::from_millis(1));
    /// The longest claim: one day.
    pub const MAX: Self = Self(Duration::from_secs(24 * 60 * 60));
    /// The default claim of the engine: 15 seconds.
    pub const DEFAULT: Self = Self(Duration::from_secs(15));

    /// The TTL as a [`Duration`].
    pub const fn as_duration(self) -> Duration {
        self.0
    }

    /// The TTL in whole milliseconds, as stores keep it.
    pub fn as_millis(self) -> i64 {
        // At most `MAX`, which fits: checked in `try_from`.
        i64::try_from(self.0.as_millis()).unwrap_or(i64::MAX)
    }

    /// When a claim taken or renewed at `now` expires.
    ///
    /// ```
    /// use krusta_core::claim::ClaimTtl;
    /// use krusta_core::time::Timestamp;
    ///
    /// assert_eq!(ClaimTtl::DEFAULT.expires_at(Timestamp(1_000)), Timestamp(16_000));
    /// ```
    pub fn expires_at(self, now: Timestamp) -> Timestamp {
        Timestamp(now.as_millis().saturating_add(self.as_millis()))
    }
}

impl Default for ClaimTtl {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<Duration> for ClaimTtl {
    type Error = Error;

    /// `invalid_input` outside [`ClaimTtl::MIN`]..=[`ClaimTtl::MAX`] or with a fraction of a
    /// millisecond.
    fn try_from(ttl: Duration) -> Result<Self> {
        if ttl < Self::MIN.0 || ttl > Self::MAX.0 {
            return Err(Error::invalid_input(format!(
                "a claim TTL must be from 1 ms to 24 h, not {ttl:?}"
            )));
        }
        if !ttl.subsec_nanos().is_multiple_of(1_000_000) {
            return Err(Error::invalid_input(format!(
                "a claim TTL must be whole milliseconds, not {ttl:?}"
            )));
        }
        Ok(Self(ttl))
    }
}

impl From<ClaimTtl> for Duration {
    fn from(ttl: ClaimTtl) -> Self {
        ttl.0
    }
}

/// Fencing token of a run's claim: the run and the claim's generation.
///
/// A fence is **current** while the run's claim has its generation and was not released.
/// Expiry alone does not make it stale: only a new claim, which bumps the generation, or a
/// release does. So a store compares integers, never two clocks. Generations start at 1: a
/// fence of generation 0 is never current.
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

/// The `internal` error of a fenced write whose `fence` is for another run than `run`, the
/// run it writes (a bug in the caller): `Ok` when they match. Backends call it before
/// changing anything.
///
/// ```
/// use krusta_core::claim::{Fence, ensure_fence_for};
/// use krusta_core::id::RunId;
/// use krusta_core::ErrorCode;
///
/// let run = RunId::generate();
/// assert!(ensure_fence_for(&Fence::new(run.clone(), 1), &run).is_ok());
/// let err = ensure_fence_for(&Fence::new(RunId::generate(), 1), &run).unwrap_err();
/// assert_eq!(err.code(), ErrorCode::Internal);
/// ```
pub fn ensure_fence_for(fence: &Fence, run: &RunId) -> Result<()> {
    if fence.run_id() == run {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Internal,
        format!("a write to run `{run}` carries the fence {fence}"),
    ))
}

/// A worker's claim on a run, as the store returns it.
///
/// A store-only record, not a wire type of the HTTP API. A store that keeps it as JSON
/// reads records of earlier releases, so a field added later needs `#[serde(default)]`.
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
    /// How many claims in a row took the run from a worker whose claim expired without a
    /// release. A renewal keeps it; a release resets it to 0. The engine lengthens the
    /// claim of a run that keeps losing its workers (RFC 0012).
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

/// Where a page of [`RunStore::list_lapsed_claims`](crate::connector::RunStore::list_lapsed_claims)
/// resumes: just after the claim it was made from, in the store's order (oldest expiry
/// first, then tenant and run in the store's order of ids). A recovery round pages past
/// the claims it cannot restart, so they never hide newer ones.
///
/// ```
/// use krusta_core::claim::{LapsedCursor, RunClaim};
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
/// let cursor = LapsedCursor::after(&claim);
/// assert_eq!(cursor.expires_at, claim.expires_at);
/// assert_eq!(cursor.run_id, claim.run_id);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct LapsedCursor {
    /// The expiry of the last claim of the previous page.
    pub expires_at: Timestamp,
    /// Its tenant.
    pub tenant_id: TenantId,
    /// Its run.
    pub run_id: RunId,
}

impl LapsedCursor {
    /// The cursor that resumes just after `claim`.
    pub fn after(claim: &RunClaim) -> Self {
        Self {
            expires_at: claim.expires_at,
            tenant_id: claim.tenant_id.clone(),
            run_id: claim.run_id.clone(),
        }
    }
}

/// What [`RunStore::claim_run`](crate::connector::RunStore::claim_run) did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClaimOutcome {
    /// The caller now holds the run.
    Claimed(RunClaim),
    /// Another claim is live, the caller's own included: this one, unchanged. Try again
    /// after its `expires_at`, with a margin for the
    /// difference between the store's clock and yours.
    Held(RunClaim),
    /// The run is in a terminal status and is never claimed again.
    Finished,
}

/// The `grace` of [`RunStore::list_lapsed_claims`](crate::connector::RunStore::list_lapsed_claims)
/// in milliseconds: `invalid_input` beyond [`ClaimTtl::MAX`]. Backends call it before
/// reading anything.
///
/// ```
/// use std::time::Duration;
/// use krusta_core::claim::lapse_grace;
///
/// assert_eq!(lapse_grace(Duration::from_secs(30))?, 30_000);
/// assert!(lapse_grace(Duration::from_secs(90_000)).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn lapse_grace(grace: Duration) -> Result<i64> {
    if grace > ClaimTtl::MAX.0 {
        return Err(Error::invalid_input(format!(
            "a lapse grace must be at most 24 h, not {grace:?}"
        )));
    }
    Ok(i64::try_from(grace.as_millis()).unwrap_or(i64::MAX))
}

/// A named lease held by one worker at a time, such as the leadership of the recovery loop
/// (RFC 0012). Not tied to a tenant or a run: it coordinates the workers that share a
/// store.
///
/// A store-only record, not a wire type of the HTTP API.
///
/// ```
/// use krusta_core::claim::NamedLease;
/// use krusta_core::id::{LeaseName, WorkerId};
/// use krusta_core::time::Timestamp;
///
/// let lease = NamedLease::new(
///     LeaseName::try_from("run_recovery")?,
///     WorkerId::generate(),
///     Timestamp(1_700_000_015_000),
/// );
/// assert_eq!(lease.name.as_str(), "run_recovery");
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct NamedLease {
    /// The lease.
    pub name: LeaseName,
    /// The worker that holds it.
    pub owner: WorkerId,
    /// When it lapses unless held again, by the store's clock.
    pub expires_at: Timestamp,
}

impl NamedLease {
    /// A lease with every field given. Stores build it from what they wrote.
    pub fn new(name: LeaseName, owner: WorkerId, expires_at: Timestamp) -> Self {
        Self {
            name,
            owner,
            expires_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn assert_send_sync<T: Send + Sync>() {}
    const _: () = assert_send_sync::<Fence>();
    const _: () = assert_send_sync::<RunClaim>();
    const _: () = assert_send_sync::<ClaimOutcome>();
    const _: () = assert_send_sync::<NamedLease>();
    const _: () = assert_send_sync::<ClaimTtl>();

    #[test]
    fn claim_ttls_are_whole_milliseconds_within_bounds() {
        assert_eq!(
            ClaimTtl::try_from(Duration::from_millis(1)).unwrap(),
            ClaimTtl::MIN
        );
        assert_eq!(
            ClaimTtl::try_from(Duration::from_secs(86_400)).unwrap(),
            ClaimTtl::MAX
        );
        assert_eq!(ClaimTtl::MAX.as_millis(), 86_400_000);
        for bad in [
            Duration::ZERO,
            Duration::from_micros(999),
            Duration::from_micros(2_500),
            Duration::from_secs(86_401),
            Duration::MAX,
        ] {
            let err = ClaimTtl::try_from(bad).unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{bad:?}");
        }
    }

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
