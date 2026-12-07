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
//!
//! An experiment run ([`Run::experiment`](krusta_core::run::Run::experiment) set) is never
//! restarted: a restart would run without the item's tool mocks (RFC 0017). Recovery
//! stores it as failed with `timeout` instead, and gives up its claim.
//!
//! With an experiment store ([`ServerBuilder::experiments`](crate::ServerBuilder::experiments)),
//! each round also ends the experiments whose lease lapsed ([`experiment_round`]): their
//! server stopped, and an experiment is never resumed elsewhere (RFC 0017).

use std::sync::Arc;
use std::time::Duration;

use krusta_core::claim::{ClaimTtl, LapsedCursor, RunClaim};
use krusta_core::connector::ExperimentStore;
use krusta_core::experiment::{
    ExperimentClaimOutcome, ExperimentError, ExperimentStatus, MAX_EXPERIMENT_BATCH,
};
use krusta_core::id::{ExperimentId, LeaseName, RunId, TenantId, WorkerId};
use krusta_core::run::RunTarget;
use krusta_core::{Error, ErrorCode, Result};
use tracing::Instrument;

use crate::state::ServerState;

/// The lease the recovery loop is elected with.
const LEASE: &str = "run_recovery";

/// How a server restarts runs whose worker let their claim lapse (RFC 0012), and ends
/// experiments whose server stopped (RFC 0017).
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
    /// Whether the server runs the recovery loop. Default `true`. Run recovery turns
    /// itself off on a store without run claims, experiment recovery on an experiment
    /// store without leases; the loop stops when neither is left.
    pub enabled: bool,
    /// How often the loop runs, starting at boot. Default 60 seconds. The leader lease
    /// lasts two intervals, at most a day: past half a day, a leader that misses one round
    /// loses it, and past a day, it lapses between rounds and any server may lead.
    pub interval: Duration,
    /// How long after a claim expires its run is restarted, and after an experiment's
    /// lease expires the experiment is ended, at most one day. Default 30 seconds.
    pub grace: Duration,
    /// How many lapsed claims a round reads at a time, oldest first. A round pages
    /// through all of them, past those whose runs this server cannot restart. Default 100.
    /// Experiment recovery reads pages of at most
    /// [`MAX_EXPERIMENT_BATCH`](krusta_core::experiment::MAX_EXPERIMENT_BATCH) (1000), the
    /// most a store lists at once, and still pages through every lapsed experiment.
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

/// Runs the recovery loop until `stop` turns `true` (the server is shutting down), or for
/// good when the stores can recover neither runs nor experiments. The server gives the leader lease up once it
/// has stopped ([`release_lease`]).
pub(crate) async fn run(
    state: ServerState,
    config: RecoveryConfig,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    if !config.enabled {
        return;
    }
    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let rounds = async {
        let mut on = Recovering::new(state.experiments().is_some());
        while on.any() {
            ticker.tick().await;
            if on.runs {
                on.after(Recovered::Runs, round(&state, &config).await);
            }
            if on.experiments {
                on.after(
                    Recovered::Experiments,
                    experiment_round(&state, &config).await,
                );
            }
        }
    };
    // A sender gone without a stop never stops the loop.
    let stopped = async move {
        if stop.wait_for(|stop| *stop).await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        () = rounds => {}
        () = stopped => {}
    }
}

/// What a recovery round recovers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recovered {
    /// Runs whose claim lapsed.
    Runs,
    /// Experiments whose lease lapsed.
    Experiments,
}

impl Recovered {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Runs => "runs",
            Self::Experiments => "experiments",
        }
    }
}

/// Which kinds of recovery the loop still runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Recovering {
    runs: bool,
    experiments: bool,
}

impl Recovering {
    /// Run recovery, and experiment recovery when the server keeps experiments.
    const fn new(experiments: bool) -> Self {
        Self {
            runs: true,
            experiments,
        }
    }

    /// Whether anything is left to recover.
    const fn any(self) -> bool {
        self.runs || self.experiments
    }

    /// Turns `what` off when its round says the store cannot recover it ([`keep_going`]);
    /// the other kind goes on.
    fn after(&mut self, what: Recovered, result: Result<usize>) {
        let on = keep_going(what, result);
        match what {
            Recovered::Runs => self.runs = on,
            Recovered::Experiments => self.experiments = on,
        }
    }
}

/// Whether the loop goes on recovering `what` after a round that ended with `result`:
/// not when the store cannot recover them. A failed round is logged and retried next
/// round.
fn keep_going(what: Recovered, result: Result<usize>) -> bool {
    match result {
        Ok(_) => true,
        Err(err) if err.code() == ErrorCode::Unsupported => {
            log_recovery_off(what);
            false
        }
        Err(err) => {
            log_failed_round(what, &err);
            true
        }
    }
}

/// Logs that the store cannot recover `what`.
fn log_recovery_off(what: Recovered) {
    tracing::debug!(
        what = what.as_str(),
        "the store cannot recover these; their recovery is off"
    );
}

/// Logs a recovery round of `what` that failed.
fn log_failed_round(what: Recovered, err: &Error) {
    tracing::warn!(what = what.as_str(), error = %err, "recovery failed; retrying next round");
}

/// One round: takes or keeps the leader lease and, holding it, restarts the lapsed runs
/// this server has the agent for. Returns how many it restarted.
///
/// The round pages through every lapsed claim, so runs that this server cannot restart
/// never hide the ones it can. A leader that skipped a run, for want of its agent or
/// because it is at capacity (which ends the round), gives the lease up after the round,
/// so that another server can lead the next one and restart it. Restarts run one after
/// another: a round that outlasts the lease may overlap the next leader's, which is
/// harmless since `claim_run` decides.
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
    let mut tally = Tally::default();
    let listed = restart_all(state, config, &mut tally).await;
    if tally.skipped {
        release_lease(state).await;
    }
    listed.map(|()| tally.restarted)
}

/// What a round did so far.
#[derive(Default)]
struct Tally {
    /// Runs restarted here.
    restarted: usize,
    /// Whether a run was left for another server.
    skipped: bool,
}

/// Restarts the lapsed runs this server can, page by page of [`RecoveryConfig::batch`]
/// claims, oldest first. Claims it cannot restart are paged past, so they never hide the
/// newer ones. Stops at the end of the list, or when this server is at capacity.
async fn restart_all(
    state: &ServerState,
    config: &RecoveryConfig,
    tally: &mut Tally,
) -> Result<()> {
    let mut after: Option<LapsedCursor> = None;
    loop {
        let page = state
            .store()
            .list_lapsed_claims(config.grace, after.as_ref(), config.batch)
            .await?;
        let full_page = u32::try_from(page.len()).is_ok_and(|len| len >= config.batch);
        after = page.last().map(LapsedCursor::after);
        if !restart_page(state, page, tally).await || !full_page {
            return Ok(());
        }
    }
}

/// Restarts the runs of one page of lapsed claims. `false` when this server is at
/// capacity, which ends the round.
async fn restart_page(state: &ServerState, page: Vec<RunClaim>, tally: &mut Tally) -> bool {
    for lapsed in page {
        match restart_detached(state, lapsed).await {
            Restart::Started => tally.restarted += 1,
            Restart::NotNeeded | Restart::Failed => {}
            Restart::NoAgent => tally.skipped = true,
            Restart::Full => {
                tally.skipped = true;
                return false;
            }
        }
    }
    true
}

/// How long [`Server::serve`](crate::Server::serve) waits to give the leader lease up
/// when it stops.
pub(crate) const RELEASE_TIMEOUT: Duration = Duration::from_secs(2);

/// Gives up the leader lease, if this server holds it. Best effort, within
/// [`RELEASE_TIMEOUT`]: a lease that is not released lapses after two intervals.
pub(crate) async fn release_lease(state: &ServerState) {
    let Ok(name) = LeaseName::try_from(LEASE) else {
        return;
    };
    let release = state.store().release_lease(&name, state.runs().worker());
    let err = match tokio::time::timeout(RELEASE_TIMEOUT, release).await {
        Ok(Ok(())) => return,
        Ok(Err(err)) => err,
        Err(elapsed) => {
            Error::new(ErrorCode::Timeout, "releasing the lease timed out").with_source(elapsed)
        }
    };
    tracing::debug!(error = %err, "could not release the run recovery lease");
}

/// Restarts the run of `lapsed` on a task of its own, so a round that is dropped (the
/// server stopping, a caller's timeout) never cuts a restart short. A failure is logged.
async fn restart_detached(state: &ServerState, lapsed: RunClaim) -> Restart {
    let run_id = lapsed.run_id.clone();
    let restarting = tokio::spawn(restart(state.clone(), lapsed).in_current_span());
    let result = restarting
        .await
        .map_err(|err| Error::internal("restarting a lapsed run panicked").with_source(err))
        .and_then(|result| result);
    match result {
        Ok(restart) => restart,
        // `rate_limited` from a throttling store ends the round early too, which is harmless.
        Err(err) if err.code() == ErrorCode::RateLimited => {
            tracing::debug!("this server is at capacity; recovery resumes next round");
            Restart::Full
        }
        Err(err) => {
            log_failed_restart(&run_id, &err);
            Restart::Failed
        }
    }
}

/// Logs a lapsed run that could not be restarted.
fn log_failed_restart(run_id: &RunId, err: &Error) {
    tracing::warn!(run_id = %run_id, error = %err, "could not restart a lapsed run");
}

/// What became of one lapsed run in a round.
enum Restart {
    /// The run was restarted here.
    Started,
    /// Nothing to do: another worker took it, or it is no longer active.
    NotNeeded,
    /// This server does not have the run's agent, or the run is not an agent's.
    NoAgent,
    /// This server is at capacity: the round stops, and the run waits for the next one.
    Full,
    /// The restart failed; it is logged and tried again next round.
    Failed,
}

/// Restarts the run of `lapsed` when this server has its agent. The run is driven on a
/// task of its own, which logs how it ends.
async fn restart(state: ServerState, lapsed: RunClaim) -> Result<Restart> {
    let Some(run) = state
        .store()
        .get_run(&lapsed.tenant_id, &lapsed.run_id)
        .await?
    else {
        return Ok(Restart::NotNeeded);
    };
    let RunTarget::Agent { agent_id } = &run.target else {
        return Ok(Restart::NoAgent);
    };
    let Some(agent) = state.agent(agent_id) else {
        return Ok(Restart::NoAgent);
    };
    let run_id = lapsed.run_id.clone();
    let Some(guard) = Arc::clone(state.runs())
        .restart_lapsed(agent, lapsed)
        .await?
    else {
        return Ok(Restart::NotNeeded);
    };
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
    Ok(Restart::Started)
}

/// The error of an experiment that recovery fails.
const SERVER_STOPPED: &str = "server stopped";

/// One round of experiment recovery (RFC 0017): ends every experiment whose lease
/// lapsed at least [`RecoveryConfig::grace`] ago (or that never got one), page by page of
/// [`RecoveryConfig::batch`]. Returns how many it ended. `unsupported` when the server
/// keeps no experiments or its store keeps no leases.
///
/// Every server runs it, not only the run recovery leader: each experiment is first
/// claimed for this server, so one that a live server took meanwhile is left alone, and
/// the status change is conditional, so two servers never both end one.
pub(crate) async fn experiment_round(
    state: &ServerState,
    config: &RecoveryConfig,
) -> Result<usize> {
    let store = state
        .experiments()
        .ok_or_else(|| Error::unsupported("this server keeps no experiments"))?;
    // A page size, not a limit on the round: it still pages through every one.
    let batch = config.batch.min(MAX_EXPERIMENT_BATCH);
    let mut ended = 0;
    loop {
        let lapsed = store.list_lapsed_experiments(config.grace, batch).await?;
        let full_page = u32::try_from(lapsed.len()).is_ok_and(|len| len >= batch);
        let mut ended_here = 0;
        for (tenant, id) in lapsed {
            match end_lapsed(store.as_ref(), state.runs().worker(), &tenant, &id).await {
                Ok(true) => ended_here += 1,
                Ok(false) => {}
                Err(err) => log_failed_end(&tenant, &id, &err),
            }
        }
        ended += ended_here;
        // An ended experiment leaves the list (its fresh claim is live), so the next read
        // starts on new ones; a full page where nothing could be ended would come back
        // the same, so the round stops. A full page of experiments that always fail to
        // end would hold back the rest (unlikely, and logged each round); a full page of
        // ones found finished or deleted stops the round a page early, and the next round
        // goes on.
        if !full_page || ended_here == 0 {
            return Ok(ended);
        }
    }
}

/// Logs a lapsed experiment that could not be ended; the next round tries again.
fn log_failed_end(tenant: &TenantId, id: &ExperimentId, err: &Error) {
    tracing::warn!(tenant_id = %tenant, experiment_id = %id, error = %err, "could not end a lapsed experiment");
}

/// Ends the lapsed experiment `id`: `cancelled` when a cancel was requested, else
/// `failed` with `timeout` "server stopped". It is claimed for `worker` first, so one
/// that a live server holds is left alone. `Ok(false)` when there was nothing to end,
/// including an experiment deleted meanwhile.
async fn end_lapsed(
    store: &dyn ExperimentStore,
    worker: &WorkerId,
    tenant: &TenantId,
    id: &ExperimentId,
) -> Result<bool> {
    match store
        .claim_experiment(tenant, id, worker, ClaimTtl::DEFAULT)
        .await
    {
        Ok(ExperimentClaimOutcome::Claimed(_)) => {}
        Err(err) if err.code() == ErrorCode::NotFound => return Ok(false),
        Err(err) => return Err(err),
        // `Held` by a live server, `Finished`, or an outcome a newer core added.
        Ok(_) => return Ok(false),
    }
    let Some(experiment) = store.get_experiment(tenant, id).await? else {
        return Ok(false);
    };
    if experiment.status.is_terminal() {
        return Ok(false);
    }
    // A cancel requested after this read only sets the flag, so the experiment still
    // ends `failed`: still ended, under another terminal status (an open question).
    let (to, error) = if experiment.cancel_requested {
        (ExperimentStatus::Cancelled, None)
    } else {
        let error = ExperimentError::new(ErrorCode::Timeout, SERVER_STOPPED);
        (ExperimentStatus::Failed, Some(error))
    };
    store
        .transition_experiment(tenant, id, experiment.status, to, error.as_ref())
        .await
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
    fn recovery_stops_only_when_the_store_cannot_recover() {
        for what in [Recovered::Runs, Recovered::Experiments] {
            assert!(keep_going(what, Ok(0)));
            assert!(keep_going(what, Err(Error::backend("the store is down"))));
            assert!(!keep_going(what, Err(Error::unsupported("no claims"))));
        }
    }

    #[test]
    fn each_kind_of_recovery_turns_off_alone() {
        let unsupported = || Err(Error::unsupported("no leases"));
        let mut on = Recovering::new(true);
        on.after(Recovered::Experiments, unsupported());
        assert_eq!((on.runs, on.experiments), (true, false));
        assert!(on.any());
        on.after(Recovered::Runs, Err(Error::backend("down")));
        assert!(on.runs, "a failed round is retried");
        on.after(Recovered::Runs, unsupported());
        assert!(!on.any());

        let mut on = Recovering::new(true);
        on.after(Recovered::Runs, unsupported());
        assert_eq!((on.runs, on.experiments), (false, true));
        // Without experiments, only run recovery runs.
        assert!(!Recovering::new(false).experiments);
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
