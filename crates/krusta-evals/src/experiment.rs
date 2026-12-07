//! Experiments (RFC 0017): run a target on every item of a dataset version, score each
//! output and keep the results.
//!
//! This module holds the contracts of the experiment runner: what an experiment runs
//! ([`EvalTarget`]), what it gets and returns ([`TargetContext`], [`TargetOutput`]), the
//! hooks around it ([`ExperimentHooks`]), who watches it ([`ExperimentObserver`]) and what
//! it reports ([`ExperimentReport`]). [`FnTarget`] makes a closure a target, for
//! `cargo test`.
//!
//! These are different from the [`eval`](crate::eval) module's `EvalTarget`, which runs
//! the hand-written cases of an eval turn by turn: an experiment target runs one dataset
//! item and returns its output as JSON, and the experiment's results are stored.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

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

/// What an experiment runs on each item.
///
/// Implemented by wrappers rather than a blanket impl for closures, which would conflict
/// with the impls for `Arc<_>`: [`FnTarget`] for a closure; an agent and a scorer target
/// follow with the runner.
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

    /// Runs the target on `item`. An error fails the attempt; the runner retries it up to
    /// the experiment's `max_retries`, each time with a fresh [`MockSet`].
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
    /// Cancelled when the experiment is cancelled or the attempt runs out of time.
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
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TargetOutput {
    /// The item's output, stored in its result (unless the experiment keeps none).
    pub output: Value,
    /// What the experiment's scorers grade. The runner sets its `expected` to the item's
    /// `ground_truth` when the target left it empty.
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
/// experiment's `hook_timeout_ms`; running past it is a failure of that hook.
///
/// - A failing `before_all` ends the experiment `failed` before any item runs.
/// - A failing `before_each` or `after_each` fails that item with kind `hook` (never
///   retried). `after_each` runs once the result is final and before it is stored, so its
///   failure is stored with it.
/// - `after_all` runs on every exit path, also when the future of the run is dropped. Its
///   error turns a `completed` experiment `failed`; it never replaces an earlier error.
///
/// Every method is provided and does nothing.
#[async_trait]
pub trait ExperimentHooks: Send + Sync {
    /// Before the first item.
    async fn before_all(&self, experiment: &Experiment) -> Result<()> {
        let _ = experiment;
        Ok(())
    }

    /// Before each attempt of an item.
    async fn before_each(&self, item: &DatasetItem) -> Result<()> {
        let _ = item;
        Ok(())
    }

    /// After an item's result is final, before it is stored.
    async fn after_each(&self, item: &DatasetItem, result: &ItemResult) -> Result<()> {
        let _ = (item, result);
        Ok(())
    }

    /// After the last item, with the experiment in its final status.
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
/// use krusta_core::id::AgentId;
/// use krusta_core::message::Message;
/// use krusta_core::score::ScoreInput;
/// use krusta_evals::experiment::{EvalTarget, FnTarget, TargetOutput};
///
/// let target = FnTarget::new(
///     ExperimentTarget::agent(AgentId::try_from("echo")?),
///     |item, _ctx| async move {
///         let text = item.input.as_str().unwrap_or_default().to_owned();
///         let score_input = ScoreInput::new(vec![Message::user(text.clone())], vec![Message::assistant(text.clone())]);
///         Ok(TargetOutput::new(text.into(), score_input))
///     },
/// );
/// assert_eq!(target.describe(), ExperimentTarget::agent(AgentId::try_from("echo")?));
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
