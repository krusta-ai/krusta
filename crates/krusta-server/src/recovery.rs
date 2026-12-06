//! Restarting runs whose worker died (RFC 0012, recovery).
//!
//! Every server on a store that keeps run claims runs a recovery loop: at boot and then
//! every [`RecoveryConfig::interval`], it tries to take the store's `run_recovery` lease.
//! Only the holder lists the claims that lapsed at least [`RecoveryConfig::grace`] ago
//! while their run was active, and restarts each run it has the agent for. Two servers
//! that both believe they hold the lease for a moment are harmless: every restart goes
//! through `claim_run`, and only one claim wins.
//!
//! Only runs started from a queue ([`RunManager::start_stored`](crate::RunManager::start_stored))
//! hold claims, so only they are restarted, from their queued-run record. Until the run
//! journal of RFC 0012 lands, a restarted run starts over from its request: an effect its
//! first worker already had (a tool call) can happen again, so tools with side effects
//! should be idempotent.

use std::sync::Arc;
use std::time::Duration;

use krusta_core::claim::{ClaimTtl, RunClaim};
use krusta_core::id::LeaseName;
use krusta_core::run::RunTarget;
use krusta_core::{Error, ErrorCode, Result};
use tracing::Instrument;

use crate::state::ServerState;

/// The lease the recovery loop is elected with.
const LEASE: &str = "run_recovery";

/// How a server restarts runs whose worker let their claim lapse (RFC 0012).
///
/// ```
/// use std::time::Duration;
/// use krusta_server::RecoveryConfig;
///
/// let config = RecoveryConfig::default().interval(Duration::from_secs(30));
/// assert_eq!(config.grace, Duration::from_secs(30));
/// assert!(config.enabled);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RecoveryConfig {
    /// Whether the server runs the recovery loop. Default `true`; a store without run
    /// claims turns it off by itself.
    pub enabled: bool,
    /// How often the loop runs, starting at boot. Default 60 seconds.
    pub interval: Duration,
    /// How long after a claim expires its run is restarted, at most one day. Default 30
    /// seconds.
    pub grace: Duration,
    /// Most runs restarted per round. Default 100.
    pub batch: u32,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval: Duration::from_secs(60),
            grace: Duration::from_secs(30),
            batch: 100,
        }
    }
}

impl RecoveryConfig {
    /// A config with the loop turned off.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// Sets [`RecoveryConfig::interval`]. Zero makes
    /// [`ServerBuilder::build`](crate::ServerBuilder::build) fail with `invalid_input`.
    #[must_use]
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Sets [`RecoveryConfig::grace`]. More than a day makes
    /// [`ServerBuilder::build`](crate::ServerBuilder::build) fail with `invalid_input`.
    #[must_use]
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Sets [`RecoveryConfig::batch`]. Zero makes
    /// [`ServerBuilder::build`](crate::ServerBuilder::build) fail with `invalid_input`.
    #[must_use]
    pub fn batch(mut self, batch: u32) -> Self {
        self.batch = batch;
        self
    }

    /// Checks the settings.
    pub(crate) fn validate(&self) -> Result<()> {
        if self.interval.is_zero() {
            return Err(Error::invalid_input(
                "recovery config: interval must be longer than zero",
            ));
        }
        if self.batch == 0 {
            return Err(Error::invalid_input(
                "recovery config: batch must be at least 1",
            ));
        }
        krusta_core::claim::lapse_grace(self.grace)?;
        Ok(())
    }

    /// The TTL of the leader lease: two intervals, so a leader that misses one round keeps
    /// it, within the bounds of a claim.
    fn lease_ttl(&self) -> ClaimTtl {
        let ttl = self
            .interval
            .saturating_mul(2)
            .clamp(ClaimTtl::MIN.as_duration(), ClaimTtl::MAX.as_duration());
        // Whole milliseconds: a sub-millisecond rest would be refused.
        let millis = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        ClaimTtl::try_from(Duration::from_millis(millis)).unwrap_or(ClaimTtl::MAX)
    }
}

/// Runs the recovery loop until the task is aborted, or for good when the store cannot
/// recover runs.
pub(crate) async fn run(state: ServerState, config: RecoveryConfig) {
    if !config.enabled {
        return;
    }
    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        if !keep_going(round(&state, &config).await) {
            return;
        }
    }
}

/// Whether the loop goes on after a round that ended with `result`: not when the store
/// cannot recover runs. A failed round is logged and retried next round.
fn keep_going(result: Result<usize>) -> bool {
    match result {
        Ok(_) => true,
        Err(err) if err.code() == ErrorCode::Unsupported => {
            tracing::debug!("the store cannot recover runs; recovery is off");
            false
        }
        Err(err) => {
            log_failed_round(&err);
            true
        }
    }
}

/// Logs a recovery round that failed.
fn log_failed_round(err: &Error) {
    tracing::warn!(error = %err, "run recovery failed; retrying next round");
}

/// One round: takes or keeps the leader lease and, holding it, restarts the lapsed runs
/// this server has the agent for. Returns how many it restarted.
pub(crate) async fn round(state: &ServerState, config: &RecoveryConfig) -> Result<usize> {
    let store = state.store();
    let runs = state.runs();
    let name = LeaseName::try_from(LEASE)?;
    if store
        .hold_lease(&name, runs.worker(), config.lease_ttl())
        .await?
        .is_none()
    {
        return Ok(0);
    }
    let mut restarted = 0;
    for lapsed in store.list_lapsed_claims(config.grace, config.batch).await? {
        match restart(state, &lapsed).await {
            Ok(true) => restarted += 1,
            Ok(false) => {}
            Err(err) => tracing::warn!(
                run_id = %lapsed.run_id,
                error = %err,
                "could not restart a lapsed run"
            ),
        }
    }
    Ok(restarted)
}

/// Restarts the run of `lapsed` when this server has its agent. The run is driven on a
/// task of its own, which logs how it ends.
async fn restart(state: &ServerState, lapsed: &RunClaim) -> Result<bool> {
    let Some(run) = state
        .store()
        .get_run(&lapsed.tenant_id, &lapsed.run_id)
        .await?
    else {
        return Ok(false);
    };
    let RunTarget::Agent { agent_id } = &run.target else {
        return Ok(false);
    };
    let Some(agent) = state.agent(agent_id) else {
        return Ok(false);
    };
    let Some(guard) = Arc::clone(state.runs())
        .restart_lapsed(agent, lapsed)
        .await?
    else {
        return Ok(false);
    };
    let run_id = lapsed.run_id.clone();
    let span = tracing::info_span!("recovered_run", run_id = %run_id);
    drop(tokio::spawn(
        async move {
            match guard.wait().await {
                Ok(result) => {
                    tracing::info!(status = %result.run.status().as_str(), "recovered run ended");
                }
                Err(err) => tracing::warn!(error = %err, "recovered run failed"),
            }
        }
        .instrument(span),
    ));
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_settings_are_refused() {
        for config in [
            RecoveryConfig::default().interval(Duration::ZERO),
            RecoveryConfig::default().batch(0),
            RecoveryConfig::default().grace(Duration::from_secs(86_401)),
        ] {
            let err = config.validate().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{config:?}");
        }
        assert!(RecoveryConfig::default().validate().is_ok());
    }

    #[test]
    fn the_leader_lease_lasts_two_intervals() {
        let config = RecoveryConfig::default();
        assert_eq!(config.lease_ttl().as_duration(), Duration::from_secs(120));
        let tiny = RecoveryConfig::default().interval(Duration::from_nanos(1));
        assert_eq!(tiny.lease_ttl(), ClaimTtl::MIN);
        let huge = RecoveryConfig::default().interval(Duration::from_secs(86_400));
        assert_eq!(huge.lease_ttl(), ClaimTtl::MAX);
    }
}
