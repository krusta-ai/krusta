//! Experiments (RFC 0017): run a target on every item of a dataset version, score each
//! output and keep the results.
//!
//! This module holds the contracts of the experiment runner: what an experiment runs
//! ([`EvalTarget`]), what it gets and returns ([`TargetContext`], [`TargetOutput`]), the
//! hooks around it ([`ExperimentHooks`]), who watches it ([`ExperimentObserver`]) and what
//! it reports ([`ExperimentReport`]). [`ExperimentRunner`] runs it. [`AgentTarget`] runs an
//! agent, [`ScorerTarget`] calibrates a scorer and [`FnTarget`] makes a closure a target,
//! for `cargo test`.
//!
//! These are different from the [`eval`](crate::eval) module's `EvalTarget`, `FnTarget`
//! and `AgentTarget`, which run the hand-written cases of an eval turn by turn: an experiment
//! target runs one dataset item and returns its output as JSON, and the experiment's
//! results are stored. The names are the same on purpose (RFC 0017), one per module: name
//! the module when you use both, as in `experiment::EvalTarget`.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

#[cfg(doc)]
use krusta_core::Error;
use krusta_core::cancel::CancellationToken;
use krusta_core::dataset::{DatasetItem, MockSet};
use krusta_core::experiment::{Experiment, ExperimentEvent, ExperimentTarget, ItemResult};
use krusta_core::id::{ExperimentId, RunId};
use krusta_core::run::Usage;
use krusta_core::runner::RequestContext;
use krusta_core::score::ScoreInput;
use krusta_core::trace::TraceId;
use krusta_core::{Result, async_trait};
use serde_json::Value;

mod runner;
mod targets;

pub use runner::{ExperimentRunner, ExperimentRunnerBuilder, MAX_RUN_ITEMS};
pub use targets::{AgentTarget, ScorerTarget};

/// What an experiment runs on each item.
///
/// Implemented by wrappers rather than a blanket impl for closures, which would conflict
/// with the impls for `Arc<_>`: [`AgentTarget`] for an agent, [`ScorerTarget`] for a
/// scorer under calibration and [`FnTarget`] for a closure.
#[async_trait]
pub trait EvalTarget: Send + Sync {
    /// What the experiment record says it ran.
    fn describe(&self) -> ExperimentTarget;

    /// Whether the target runs tools (agents, workflows), so items with tool mocks make
    /// sense for it. Provided: `false`.
    fn calls_tools(&self) -> bool {
        false
    }

    /// Whether it honours [`TargetContext::tool_mocks`]. Provided: `false`, so the runner
    /// never sends mocks to a target that would ignore them and run the real tools.
    fn supports_tool_mocks(&self) -> bool {
        false
    }

    /// Runs the target on `item`. An error fails the attempt. The runner retries an
    /// attempt whose error is retryable ([`Error::is_retryable`], which honours
    /// [`Error::never_retry`]) up to the experiment's `max_retries`, each time with a
    /// fresh [`MockSet`]; it never retries a
    /// mock failure, an attempt that ran past `item_timeout_ms`, a cancellation, or an
    /// attempt that made a live tool call (its side effects would repeat). A target that
    /// [calls tools](Self::calls_tools) without [serving mocks](Self::supports_tool_mocks)
    /// is never retried at all: nothing reports whether an attempt ran a tool.
    ///
    /// The runner drops this future when the attempt runs out of time or the experiment
    /// is cancelled, then cancels `ctx.cancel`: work the target started outside this
    /// future (a spawned task, a run on a server) should stop when it fires, and cleanup
    /// that must happen (a remote session, a child process) belongs in a spawned task or
    /// a guard (AGENTS.md rule 33). A panic in the target fails the attempt with
    /// `internal`, never retried.
    async fn run(&self, item: &DatasetItem, ctx: TargetContext) -> Result<TargetOutput>;
}

#[async_trait]
impl<T: EvalTarget + ?Sized> EvalTarget for Arc<T> {
    fn describe(&self) -> ExperimentTarget {
        (**self).describe()
    }

    fn calls_tools(&self) -> bool {
        (**self).calls_tools()
    }

    fn supports_tool_mocks(&self) -> bool {
        (**self).supports_tool_mocks()
    }

    async fn run(&self, item: &DatasetItem, ctx: TargetContext) -> Result<TargetOutput> {
        (**self).run(item, ctx).await
    }
}

/// What a target gets besides the item.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TargetContext {
    /// The experiment the item runs in.
    pub experiment_id: ExperimentId,
    /// Who runs the experiment, passed on to the runs the target starts.
    pub request: RequestContext,
    /// The item's tool mocks for this attempt, none used yet.
    pub tool_mocks: Arc<MockSet>,
    /// Cancelled once the attempt is over, whatever ended it (an answer, an error, the
    /// item timeout, the experiment's cancellation), so work the target started outside
    /// its future stops.
    pub cancel: CancellationToken,
}

impl TargetContext {
    /// The context of one attempt.
    pub fn new(
        experiment_id: ExperimentId,
        request: RequestContext,
        tool_mocks: Arc<MockSet>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            experiment_id,
            request,
            tool_mocks,
            cancel,
        }
    }
}

/// What a target returns: the output, and the conversation scorers read.
///
/// The runner sets `score_input`'s `expected` to the item's `ground_truth` when the
/// target left it empty, as the `ground_truth` field promises.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TargetOutput {
    /// The item's output, stored in its result (unless the experiment keeps none).
    pub output: Value,
    /// What the experiment's scorers grade.
    pub score_input: ScoreInput,
    /// The run the target started, if any.
    pub run_id: Option<RunId>,
    /// The trace of that run, if any.
    pub trace_id: Option<TraceId>,
    /// Tokens the target used.
    pub usage: Usage,
}

impl TargetOutput {
    /// An output with no run, trace or usage.
    pub fn new(output: Value, score_input: ScoreInput) -> Self {
        Self {
            output,
            score_input,
            run_id: None,
            trace_id: None,
            usage: Usage::default(),
        }
    }

    /// Records the run (and its trace) that produced the output.
    #[must_use]
    pub fn with_run(mut self, run_id: RunId, trace_id: Option<TraceId>) -> Self {
        self.run_id = Some(run_id);
        self.trace_id = trace_id;
        self
    }

    /// Records the tokens the target used.
    #[must_use]
    pub fn with_usage(mut self, usage: Usage) -> Self {
        self.usage = usage;
        self
    }
}

/// Runs before and after the experiment and each item. Every call runs under the
/// experiment's `hook_timeout_ms`; running past it, or panicking, is a failure of that
/// hook, and its future is dropped.
///
/// - A failing `before_all` ends the experiment `failed` before any item runs.
/// - `before_each` and `after_each` run once per item, around all its attempts.
///   A failing `before_each` fails the item with kind `hook` without running the target;
///   `after_each` still runs. `after_each` gets the item's result once its attempts and
///   scorers are done, cancelled items included, before it is stored; when it fails, the
///   stored result is that result turned `failed` with kind `hook`. A hook failure is
///   never retried. An item that had not started when the experiment was cancelled ends
///   `cancelled` with no hook run.
/// - `after_all` runs on every exit path, after a failed `before_all` and when the future
///   of the run is dropped too. Its error turns a `completed` experiment `failed`; it
///   never replaces an earlier error.
///
/// Every method is provided and does nothing.
#[async_trait]
pub trait ExperimentHooks: Send + Sync {
    /// Before the first item.
    async fn before_all(&self, experiment: &Experiment) -> Result<()> {
        let _ = experiment;
        Ok(())
    }

    /// Before the first attempt of an item.
    async fn before_each(&self, item: &DatasetItem) -> Result<()> {
        let _ = item;
        Ok(())
    }

    /// After an item's attempts and scorers, before its result is stored.
    async fn after_each(&self, item: &DatasetItem, result: &ItemResult) -> Result<()> {
        let _ = (item, result);
        Ok(())
    }

    /// After the last item, with the experiment in the status it ends with unless this
    /// hook fails.
    async fn after_all(&self, experiment: &Experiment) -> Result<()> {
        let _ = experiment;
        Ok(())
    }
}

/// Receives the experiment's lifecycle events.
///
/// Must not block: events reach observers through a bounded channel, so a slow observer
/// delays nothing; when the channel is full the oldest events are dropped, and the
/// observer is told how many with [`ExperimentEvent::Dropped`].
///
/// ```
/// use std::sync::atomic::{AtomicU64, Ordering};
///
/// use krusta_core::experiment::ExperimentEvent;
/// use krusta_evals::experiment::ExperimentObserver;
///
/// /// Counts finished items: cheap and never blocks.
/// #[derive(Default)]
/// struct Progress(AtomicU64);
///
/// impl ExperimentObserver for Progress {
///     fn on_event(&self, event: &ExperimentEvent) {
///         if let ExperimentEvent::ItemCompleted { .. } = event {
///             self.0.fetch_add(1, Ordering::Relaxed);
///         }
///     }
/// }
///
/// let progress = Progress::default();
/// progress.on_event(&ExperimentEvent::Dropped { count: 2 });
/// assert_eq!(progress.0.load(Ordering::Relaxed), 0);
/// ```
pub trait ExperimentObserver: Send + Sync {
    /// One event, in the order the runner sent them.
    fn on_event(&self, event: &ExperimentEvent);
}

/// What an experiment run returns.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ExperimentReport {
    /// The experiment in its final status, with its summary.
    pub experiment: Experiment,
    /// Every item result, by item id, for an experiment run on items in memory; empty for
    /// one run from a store, whose results are stored instead.
    pub items: Vec<ItemResult>,
}

impl ExperimentReport {
    /// A report of `experiment` with `items`.
    pub fn new(experiment: Experiment, items: Vec<ItemResult>) -> Self {
        Self { experiment, items }
    }
}

/// A closure as a target, for `cargo test`: `FnTarget::new(target, |item, ctx| async
/// move { ... })`.
///
/// ```
/// use krusta_core::experiment::ExperimentTarget;
/// use krusta_core::message::Message;
/// use krusta_core::score::ScoreInput;
/// use krusta_evals::experiment::{EvalTarget, FnTarget, TargetOutput};
///
/// let target = FnTarget::new(
///     ExperimentTarget::Custom { name: "echo".to_owned() },
///     |item, _ctx| async move {
///         let text = item.input.as_str().unwrap_or_default().to_owned();
///         let score_input = ScoreInput::new(vec![Message::user(text.clone())], vec![Message::assistant(text.clone())]);
///         Ok(TargetOutput::new(text.into(), score_input))
///     },
/// );
/// assert_eq!(target.describe(), ExperimentTarget::Custom { name: "echo".to_owned() });
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub struct FnTarget<F> {
    describe: ExperimentTarget,
    f: F,
}

impl<F> fmt::Debug for FnTarget<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FnTarget")
            .field("describe", &self.describe)
            .finish_non_exhaustive()
    }
}

impl<F, Fut> FnTarget<F>
where
    F: Fn(DatasetItem, TargetContext) -> Fut + Send + Sync,
    Fut: Future<Output = Result<TargetOutput>> + Send,
{
    /// `f` as a target that the experiment record names `describe`. `f` gets its own copy
    /// of the item, so its future may own it.
    pub fn new(describe: ExperimentTarget, f: F) -> Self {
        Self { describe, f }
    }
}

#[async_trait]
impl<F, Fut> EvalTarget for FnTarget<F>
where
    F: Fn(DatasetItem, TargetContext) -> Fut + Send + Sync,
    Fut: Future<Output = Result<TargetOutput>> + Send,
{
    fn describe(&self) -> ExperimentTarget {
        self.describe.clone()
    }

    async fn run(&self, item: &DatasetItem, ctx: TargetContext) -> Result<TargetOutput> {
        (self.f)(item.clone(), ctx).await
    }
}

#[cfg(test)]
mod tests {
    use krusta_core::dataset::{DatasetVersion, NewItem, UnmockedToolPolicy};
    use krusta_core::id::{AgentId, DatasetId, DatasetItemId};
    use krusta_core::message::Message;
    use krusta_core::time::Timestamp;
    use serde_json::json;

    use super::*;

    const _: () = {
        const fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<TargetContext>();
        assert_send_sync::<TargetOutput>();
        assert_send_sync::<ExperimentReport>();
        assert_send_sync::<Arc<dyn EvalTarget>>();
        assert_send_sync::<Arc<dyn ExperimentHooks>>();
        assert_send_sync::<Arc<dyn ExperimentObserver>>();
    };

    fn item(input: Value) -> DatasetItem {
        DatasetItem::from_new(
            NewItem::new(input),
            DatasetItemId::try_from("dsi_1").unwrap(),
            DatasetId::try_from("ds_1").unwrap(),
            DatasetVersion::FIRST,
            Timestamp(0),
        )
        .unwrap()
    }

    fn context() -> TargetContext {
        TargetContext::new(
            ExperimentId::try_from("exp_1").unwrap(),
            RequestContext::default(),
            Arc::new(MockSet::new(Vec::new(), UnmockedToolPolicy::Deny)),
            CancellationToken::new(),
        )
    }

    #[tokio::test]
    async fn closures_run_as_targets_through_arc() {
        let target: Arc<dyn EvalTarget> = Arc::new(FnTarget::new(
            ExperimentTarget::agent(AgentId::try_from("upper").unwrap()),
            |item, ctx| async move {
                assert_eq!(ctx.experiment_id.as_str(), "exp_1");
                let text = item.input.as_str().unwrap_or_default().to_uppercase();
                let score_input = ScoreInput::new(
                    vec![Message::user("hi")],
                    vec![Message::assistant(text.clone())],
                );
                Ok(TargetOutput::new(json!(text), score_input).with_usage(Usage::default()))
            },
        ));
        assert!(!target.calls_tools());
        assert!(!target.supports_tool_mocks());
        let output = target.run(&item(json!("hi")), context()).await.unwrap();
        assert_eq!(output.output, json!("HI"));
        assert_eq!(output.run_id, None);
    }

    #[tokio::test]
    async fn hooks_do_nothing_by_default() {
        struct Quiet;
        impl ExperimentHooks for Quiet {}
        let quiet: Arc<dyn ExperimentHooks> = Arc::new(Quiet);
        quiet.before_each(&item(json!("hi"))).await.unwrap();
    }
}
