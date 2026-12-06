//! Runs suspended for tool approval, kept in memory until they are resumed.

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use krusta_core::id::RunId;
use krusta_core::tool::{ToolApprovalRequest, ToolApprovalResponse};
use krusta_core::{Error, ErrorCode, Result};

use crate::run_loop::RunState;

/// Default for [`AgentBuilder::max_suspended_runs`](crate::AgentBuilder::max_suspended_runs):
/// 1,000.
pub const DEFAULT_MAX_SUSPENDED_RUNS: NonZeroUsize = match NonZeroUsize::new(1_000) {
    Some(max) => max,
    None => NonZeroUsize::MIN,
};

/// Default for [`AgentBuilder::suspended_run_ttl`](crate::AgentBuilder::suspended_run_ttl):
/// 24 hours.
pub const DEFAULT_SUSPENDED_RUN_TTL: Duration = Duration::from_secs(24 * 60 * 60);

struct Entry {
    state: RunState,
    since: Instant,
}

/// The suspended runs of one agent (shared by its clones).
///
/// Not part of the agent's configuration: a [`RunState`] holds the configuration, so
/// keeping the runs there would be a reference cycle.
pub(crate) struct SuspendedRuns {
    runs: Mutex<HashMap<RunId, Entry>>,
    max: NonZeroUsize,
    ttl: Duration,
}

impl fmt::Debug for SuspendedRuns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SuspendedRuns")
            .field("len", &self.lock().len())
            .field("max", &self.max)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

impl SuspendedRuns {
    pub(crate) fn new(max: NonZeroUsize, ttl: Duration) -> Self {
        Self {
            runs: Mutex::new(HashMap::new()),
            max,
            ttl,
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<RunId, Entry>> {
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps a suspended run. Runs older than the TTL are dropped first; when `max` runs
    /// are still kept, drops the run and fails with `rate_limited`, so the caller can fail
    /// the run.
    pub(crate) fn insert(&self, state: RunState) -> Result<()> {
        let now = Instant::now();
        // Expired states are dropped after the lock is released: dropping one may spawn
        // a trace export, which must not happen while holding a `std::sync::Mutex`.
        let mut expired = Vec::new();
        let mut runs = self.lock();
        let expired_ids: Vec<RunId> = runs
            .iter()
            .filter(|(_, entry)| now.duration_since(entry.since) >= self.ttl)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired_ids {
            if let Some(entry) = runs.remove(&id) {
                expired.push(entry);
            }
        }
        if runs.contains_key(&state.run().id) {
            let run_id = state.run().id.clone();
            drop(runs);
            drop(expired);
            drop(state);
            return Err(Error::conflict(format!(
                "run `{run_id}` is already suspended on this agent; run ids must be unique"
            )));
        }
        if runs.len() >= self.max.get() {
            drop(runs);
            drop(expired);
            drop(state);
            return Err(Error::new(
                ErrorCode::RateLimited,
                format!(
                    "the agent already keeps {} suspended runs; resume or let them expire first",
                    self.max
                ),
            ));
        }
        runs.insert(state.run().id.clone(), Entry { state, since: now });
        drop(runs);
        drop(expired);
        Ok(())
    }

    /// Drops a suspended run; `true` when there was one.
    pub(crate) fn discard(&self, run_id: &RunId) -> bool {
        let removed = self.lock().remove(run_id);
        removed.is_some()
    }

    /// The calls a suspended run waits for, `None` for an unknown or expired run.
    pub(crate) fn approval_request(&self, run_id: &RunId) -> Option<ToolApprovalRequest> {
        let runs = self.lock();
        runs.get(run_id)
            .filter(|entry| entry.since.elapsed() < self.ttl)
            .and_then(|entry| entry.state.approval_request())
    }

    /// Takes a suspended run out to resume it with `response`, after checking the response.
    /// Fails with `not_found` for an unknown or expired run and with `invalid_input` for a
    /// response that does not match its pending calls and `unsupported` for edited
    /// arguments; then the run stays suspended.
    pub(crate) fn take(&self, run_id: &RunId, response: &ToolApprovalResponse) -> Result<RunState> {
        let mut runs = self.lock();
        let Some(entry) = runs.get(run_id) else {
            return Err(Error::not_found("suspended run", run_id));
        };
        if entry.since.elapsed() >= self.ttl {
            let expired = runs.remove(run_id);
            drop(runs);
            drop(expired);
            return Err(Error::new(
                ErrorCode::NotFound,
                format!("suspended run `{run_id}` waited longer than its time to live and expired"),
            ));
        }
        entry.state.check_approval(response)?;
        runs.remove(run_id)
            .map(|entry| entry.state)
            .ok_or_else(|| Error::internal(format!("run `{run_id}` vanished while locked")))
    }
}
