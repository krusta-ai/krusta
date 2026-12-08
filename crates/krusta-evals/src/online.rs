//! The online scoring worker (RFC 0017): scores the runs agents hand over, off their path,
//! and writes the scores to a [`ScoreStore`].
//!
//! ```
//! use std::sync::Arc;
//!
//! use krusta_core::connector::ScoreStore;
//! use krusta_core::memory::MemoryScoreStore;
//! use krusta_core::online::OnlineScoring;
//! use krusta_evals::online::OnlineWorker;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> krusta_core::Result<()> {
//! let scores: Arc<dyn ScoreStore> = Arc::new(MemoryScoreStore::new());
//! let worker = OnlineWorker::builder(scores).concurrency(8).build()?;
//! // Give it to an agent: `Agent::builder("support").online_scoring(Arc::new(worker))`.
//! let worker: Arc<dyn OnlineScoring> = Arc::new(worker);
//! # let _ = worker;
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{ScoreRecord, ScoreSource, ScoreTarget};
use krusta_core::message::{Message, Role};
use krusta_core::online::{Handoff, OnlineRun, OnlineScorer, OnlineScoring};
use krusta_core::run::Run;
use krusta_core::score::{ScoreInput, ScoreResult, ScoreTurn};
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use tokio::sync::{Semaphore, mpsc};

use crate::unwind::unwinding;

/// Runs waiting to be scored, by default; one more makes `submit` answer `Full`.
pub const DEFAULT_ONLINE_CAPACITY: usize = 1024;

/// Scorers running at once, by default (RFC 0017, online scoring rule 4).
pub const DEFAULT_ONLINE_CONCURRENCY: usize = 4;

/// How long one scorer may take on one run, by default (rule 4).
pub const DEFAULT_ONLINE_TIMEOUT: Duration = Duration::from_secs(60);

/// Scores the runs agents hand over ([`OnlineScoring`]) and writes one [`ScoreRecord`]
/// per graded run and scorer, with source `online`, to its [`ScoreStore`] in the run's
/// tenant. Cheap to clone; every clone feeds the same queue.
///
/// A run waits in a bounded queue ([`capacity`](OnlineWorkerBuilder::capacity)); when it
/// is full, [`submit`](OnlineScoring::submit) answers [`Handoff::Full`] and the run is
/// counted in [`OnlineStats::dropped`]. At most
/// [`concurrency`](OnlineWorkerBuilder::concurrency) scorers run at once, each under
/// [`timeout`](OnlineWorkerBuilder::timeout). A scorer that fails, times out or finds the
/// run not scorable writes nothing and is counted; nothing reaches the run. The score's
/// target is the run's root span when the run was traced, the run otherwise; its id
/// depends only on the scorer and the target, so scoring a run again replaces its score.
///
/// The worker's task ends once every clone is dropped and the queue is drained.
#[derive(Clone)]
pub struct OnlineWorker {
    queue: mpsc::Sender<OnlineRun>,
    stats: Arc<Counters>,
}

impl fmt::Debug for OnlineWorker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnlineWorker")
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl OnlineWorker {
    /// A worker that writes to `scores`.
    pub fn builder(scores: Arc<dyn ScoreStore>) -> OnlineWorkerBuilder {
        OnlineWorkerBuilder {
            scores,
            capacity: DEFAULT_ONLINE_CAPACITY,
            concurrency: DEFAULT_ONLINE_CONCURRENCY,
            timeout: DEFAULT_ONLINE_TIMEOUT,
        }
    }

    /// What the worker did so far.
    #[must_use]
    pub fn stats(&self) -> OnlineStats {
        self.stats.snapshot()
    }
}

impl OnlineScoring for OnlineWorker {
    fn submit(&self, run: OnlineRun) -> Handoff {
        match self.queue.try_send(run) {
            Ok(()) => {
                Counters::add(&self.stats.accepted, 1);
                Handoff::Accepted
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                Counters::add(&self.stats.dropped, 1);
                Handoff::Full
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Counters::add(&self.stats.dropped, 1);
                Handoff::Closed
            }
        }
    }
}

/// Builds an [`OnlineWorker`]. Created by [`OnlineWorker::builder`].
#[must_use]
pub struct OnlineWorkerBuilder {
    scores: Arc<dyn ScoreStore>,
    capacity: usize,
    concurrency: usize,
    timeout: Duration,
}

impl fmt::Debug for OnlineWorkerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnlineWorkerBuilder")
            .field("capacity", &self.capacity)
            .field("concurrency", &self.concurrency)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl OnlineWorkerBuilder {
    /// Runs that may wait to be scored. Default [`DEFAULT_ONLINE_CAPACITY`]. Each waiting
    /// run holds its messages and spans in memory, so the bound is in runs, not bytes.
    /// Zero makes [`build`](Self::build) fail with `invalid_input`.
    pub fn capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Scorers that run at once, across runs. Default [`DEFAULT_ONLINE_CONCURRENCY`].
    /// Zero makes [`build`](Self::build) fail with `invalid_input`.
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// How long one scorer may take on one run, and then the store to write its score;
    /// past it the score is dropped and counted in [`OnlineStats::timed_out`] (or
    /// [`OnlineStats::store_errors`] for the write). Default [`DEFAULT_ONLINE_TIMEOUT`]. Zero makes
    /// [`build`](Self::build) fail with `invalid_input`.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Starts the worker's task on the current Tokio runtime. Fails with `invalid_input`
    /// for a zero setting, and outside a Tokio runtime.
    pub fn build(self) -> Result<OnlineWorker> {
        if self.capacity == 0 || self.concurrency == 0 || self.timeout.is_zero() {
            return Err(Error::invalid_input(
                "the online worker's capacity, concurrency and timeout must be greater than zero",
            ));
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|err| {
            Error::invalid_input("an online worker is built inside a Tokio runtime")
                .with_source(err)
        })?;
        let (queue, runs) = mpsc::channel(self.capacity);
        let stats = Arc::new(Counters::default());
        let task = Task {
            scores: self.scores,
            permits: Arc::new(Semaphore::new(self.concurrency)),
            timeout: self.timeout,
            stats: Arc::clone(&stats),
        };
        drop(runtime.spawn(task.run(runs)));
        Ok(OnlineWorker { queue, stats })
    }
}

/// What an [`OnlineWorker`] did, counted since it was built.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct OnlineStats {
    /// Runs taken into the queue.
    pub accepted: u64,
    /// Runs dropped: the queue was full or the worker had stopped.
    pub dropped: u64,
    /// Scores written.
    pub scored: u64,
    /// Scorer results that were `not_scorable` (or of a newer kind), so not written.
    pub not_scorable: u64,
    /// Scorers that failed: an error, a panic, a score under another name than the
    /// scorer's, or one a [`ScoreRecord`] refuses.
    pub failed: u64,
    /// Scorers that ran past the timeout.
    pub timed_out: u64,
    /// Scores the store failed to write, or did not write within the timeout.
    pub store_errors: u64,
}

#[derive(Default)]
struct Counters {
    accepted: AtomicU64,
    dropped: AtomicU64,
    scored: AtomicU64,
    not_scorable: AtomicU64,
    failed: AtomicU64,
    timed_out: AtomicU64,
    store_errors: AtomicU64,
}

impl Counters {
    fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    fn snapshot(&self) -> OnlineStats {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        OnlineStats {
            accepted: get(&self.accepted),
            dropped: get(&self.dropped),
            scored: get(&self.scored),
            not_scorable: get(&self.not_scorable),
            failed: get(&self.failed),
            timed_out: get(&self.timed_out),
            store_errors: get(&self.store_errors),
        }
    }
}

/// The worker's task: takes runs from the queue and starts each scorer once a permit is
/// free, so the queue fills (and `submit` answers `Full`) while every permit is taken.
struct Task {
    scores: Arc<dyn ScoreStore>,
    permits: Arc<Semaphore>,
    timeout: Duration,
    stats: Arc<Counters>,
}

impl Task {
    async fn run(self, mut runs: mpsc::Receiver<OnlineRun>) {
        let task = Arc::new(self);
        while let Some(run) = runs.recv().await {
            let (run, messages, spans, scorers) = run.into_parts();
            // `turns` always returns one turn at least, so the fallback is never used.
            let mut input = ScoreInput::from_turns(turns(messages))
                .unwrap_or_else(|_| ScoreInput::new(Vec::new(), Vec::new()));
            input.spans = spans;
            let job = Arc::new(Job {
                target: target(&run),
                run,
                input,
            });
            for scorer in scorers {
                // The semaphore is never closed, so this only fails on a bug.
                let Ok(permit) = Arc::clone(&task.permits).acquire_owned().await else {
                    return;
                };
                let task = Arc::clone(&task);
                let job = Arc::clone(&job);
                drop(tokio::spawn(async move {
                    task.score(&job, &scorer).await;
                    drop(permit);
                }));
            }
        }
    }

    /// Runs one scorer on one run and writes its score. A panic counts as a failure, and
    /// a result under another name than the scorer's is refused, so a scorer never
    /// replaces another's score.
    async fn score(&self, job: &Job, scorer: &OnlineScorer) {
        let work = unwinding("the scorer", scorer.scorer().score(&job.input));
        let score = match tokio::time::timeout(self.timeout, work).await {
            Ok(Ok(ScoreResult::Scored(score))) if score.scorer == *scorer.name() => score,
            Ok(Ok(ScoreResult::Scored(_)) | Err(_)) => {
                return Counters::add(&self.stats.failed, 1);
            }
            Ok(Ok(_)) => return Counters::add(&self.stats.not_scorable, 1),
            Err(_) => return Counters::add(&self.stats.timed_out, 1),
        };
        // A score the record refuses (a reason or label too long) is the scorer's fault:
        // checked here, before the store would refuse it as a failed write.
        let record = ScoreRecord::new(
            job.run.tenant_id.clone(),
            job.target.clone(),
            ScoreSource::Online,
            score,
            None,
            Timestamp::now(),
        )
        .and_then(|record| record.validate().map(|()| record));
        let Ok(record) = record else {
            return Counters::add(&self.stats.failed, 1);
        };
        let write = self
            .scores
            .put_scores(&job.run.tenant_id, std::slice::from_ref(&record));
        match tokio::time::timeout(self.timeout, write).await {
            Ok(Ok(())) => Counters::add(&self.stats.scored, 1),
            Ok(Err(_)) | Err(_) => Counters::add(&self.stats.store_errors, 1),
        }
    }
}

/// One run, ready for its scorers.
struct Job {
    run: Run,
    target: ScoreTarget,
    input: ScoreInput,
}

/// The run's root span when it was traced, the run otherwise.
fn target(run: &Run) -> ScoreTarget {
    match (&run.trace_id, &run.root_span_id) {
        (Some(trace_id), Some(span_id)) => ScoreTarget::Trace {
            trace_id: trace_id.clone(),
            span_id: Some(span_id.clone()),
            run_id: Some(run.id.clone()),
        },
        _ => ScoreTarget::Run {
            run_id: run.id.clone(),
        },
    }
}

/// Splits a conversation into turns: each user message (or run of them) starts a turn,
/// and what follows until the next one is that turn's output. Messages before the first
/// user message belong to the first turn's input.
fn turns(messages: Vec<Message>) -> Vec<ScoreTurn> {
    let mut turns: Vec<ScoreTurn> = Vec::new();
    let mut current = ScoreTurn::new(Vec::new(), Vec::new());
    for message in messages {
        if message.role == Role::User {
            if !current.output.is_empty() {
                turns.push(std::mem::replace(
                    &mut current,
                    ScoreTurn::new(Vec::new(), Vec::new()),
                ));
            }
            current.input.push(message);
        } else if current.input.iter().any(|m| m.role == Role::User) {
            current.output.push(message);
        } else {
            current.input.push(message);
        }
    }
    turns.push(current);
    turns
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<OnlineWorker>();
    assert_send_sync::<OnlineStats>();
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversations_split_into_turns() {
        let messages = vec![
            Message::system("be nice"),
            Message::user("hi"),
            Message::assistant("hello"),
            Message::user("and"),
            Message::user("more"),
            Message::assistant("sure"),
        ];
        let turns = turns(messages);
        let shape: Vec<(usize, usize)> = turns
            .iter()
            .map(|t| (t.input.len(), t.output.len()))
            .collect();
        assert_eq!(shape, [(2, 1), (2, 1)]);
    }
}
