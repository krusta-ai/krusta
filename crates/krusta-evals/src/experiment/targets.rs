//! The experiment targets beyond a closure: an agent ([`AgentTarget`]) and a scorer under
//! calibration ([`ScorerTarget`]) (RFC 0017, "The runner").

use std::collections::HashMap;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;

use futures_util::future::{Either, select};
use futures_util::stream::BoxStream;
use futures_util::{FutureExt, StreamExt};
use krusta_core::connector::RunStore;
use krusta_core::dataset::DatasetItem;
use krusta_core::event::RunEvent;
use krusta_core::experiment::{ExperimentRef, ExperimentTarget};
use krusta_core::id::DatasetItemId;
use krusta_core::message::{Message, Role};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::score::{ScoreInput, Scorer};
use krusta_core::tool::ToolApprovalRequest;
use krusta_core::{Error, ErrorCode, Result, async_trait};
use serde::Deserialize;
use serde_json::Value;

use super::{EvalTarget, TargetContext, TargetOutput};

/// An agent as an experiment target: each attempt is a run of the agent, stored like any
/// run so its trace and record can be opened from the item's result.
///
/// - **Input.** The item's `input` is a text (sent as one user message) or a list of
///   messages; anything else is `invalid_input` for the item.
/// - **Run record.** The run is stored `pending` in the experiment's tenant, owned by the
///   caller and with [`Run::experiment`] set, before the agent starts, then `running`,
///   again when its trace starts, and in its final status with its usage. Its events are
///   not stored.
/// - **Output.** The output is the run's final assistant messages (those after its last
///   tool results), as a JSON list of messages; scorers get one turn: the input messages
///   and every message the run produced.
/// - **Mocks.** The item's tool mocks go to the agent when it serves them
///   ([`AgentRunner::supports_tool_mocks`]); the runner never runs an item that needs
///   mocks on an agent that does not.
/// - **Ends.** A failed run fails the attempt with the run's error, and a cancelled one
///   with `cancelled`. A run that suspends (an approval) is stored `failed` and never
///   resumed, and the item fails with `wait_in_experiment`: an experiment run never waits.
///   When the attempt runs out of time or the experiment is cancelled, the run is
///   cancelled and stored `cancelled`, from a task of its own (AGENTS.md rule 33); a
///   panicking agent fails it with `internal`.
/// - **Retries.** An agent that serves no mocks runs every tool call for real, so the
///   runner never retries its attempts; nor is an attempt retried whose completed run
///   could not be stored.
pub struct AgentTarget {
    runner: Arc<dyn AgentRunner>,
    runs: Arc<dyn RunStore>,
}

impl fmt::Debug for AgentTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentTarget")
            .field("agent", self.runner.id())
            .finish_non_exhaustive()
    }
}

impl AgentTarget {
    /// Runs `runner` on each item, storing its runs in `runs`.
    pub fn new(runner: Arc<dyn AgentRunner>, runs: Arc<dyn RunStore>) -> Self {
        Self { runner, runs }
    }
}

#[async_trait]
impl EvalTarget for AgentTarget {
    fn describe(&self) -> ExperimentTarget {
        ExperimentTarget::agent(self.runner.id().clone())
    }

    fn calls_tools(&self) -> bool {
        true
    }

    fn supports_tool_mocks(&self) -> bool {
        self.runner.supports_tool_mocks()
    }

    async fn run(&self, item: &DatasetItem, ctx: TargetContext) -> Result<TargetOutput> {
        let messages = item_messages(&item.input)?;
        let drive = Drive {
            runner: Arc::clone(&self.runner),
            runs: Arc::clone(&self.runs),
            item_id: item.id.clone(),
            messages,
            ctx,
        };
        // The run is driven by a task of its own, so its record is still ended when this
        // future is dropped: the runner then cancels `ctx.cancel`, which the task watches.
        tokio::spawn(drive.run())
            .await
            .map_err(|err| Error::internal("the agent's run task failed").with_source(err))?
    }
}

/// The messages an item's input stands for.
fn item_messages(input: &Value) -> Result<Vec<Message>> {
    match input {
        Value::String(text) => Ok(vec![Message::user(text.clone())]),
        Value::Array(_) => Vec::<Message>::deserialize(input).map_err(|err| {
            Error::invalid_input("the item's input is not a list of messages").with_source(err)
        }),
        _ => Err(Error::invalid_input(
            "an agent's item input is a text or a list of messages",
        )),
    }
}

/// One run of the agent for one attempt.
struct Drive {
    runner: Arc<dyn AgentRunner>,
    runs: Arc<dyn RunStore>,
    item_id: DatasetItemId,
    messages: Vec<Message>,
    ctx: TargetContext,
}

/// What the run produced so far.
#[derive(Default)]
struct Produced {
    output: Vec<Message>,
    /// Number of output messages when each journal step started, to drop what a
    /// retracted step produced.
    step_marks: HashMap<u64, usize>,
    /// Summed from `usage` events, when the runner sends them.
    usage: Option<Usage>,
    /// Whether the run called a tool.
    called_tools: bool,
}

/// How the run's stream ended.
enum End {
    Finished {
        status: RunStatus,
        usage: Usage,
        error: Option<Error>,
    },
    Suspended {
        reason: String,
        payload: Value,
    },
    Cancelled,
    Broken,
    Panicked(Error),
}

impl Drive {
    async fn run(self) -> Result<TargetOutput> {
        let (mut run, events) = self.start().await?;
        let mut produced = Produced::default();
        // A runner whose stream panics still gets its record ended.
        let end = AssertUnwindSafe(self.follow(events, &mut run, &mut produced))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| End::Panicked(Error::internal("the agent's run panicked")));
        let outcome = self.conclude(run, end, &mut produced).await;
        // Without mocks, the runner never sees the run's tool calls, which were all real.
        // The runner already never retries such a target; this is a second safeguard for
        // anything that drives the target itself.
        outcome.map_err(|err| {
            if produced.called_tools && !self.runner.supports_tool_mocks() {
                err.never_retry()
            } else {
                err
            }
        })
    }

    /// Stores the run `pending`, starts it and stores it `running`. Stops, storing the run
    /// `cancelled`, when the attempt is over first.
    async fn start(&self) -> Result<(Run, BoxStream<'static, RunEvent>)> {
        let ctx = &self.ctx;
        let experiment = ExperimentRef::new(ctx.experiment_id.clone(), self.item_id.clone());
        let mut run = Run::for_agent(self.runner.id().clone());
        run.tenant_id = ctx.request.caller.scope.tenant_id.clone();
        run.owner.clone_from(&ctx.request.caller.principal);
        run.experiment = Some(experiment.clone());
        self.runs.put_run(&run).await?;

        let mut input = RunInput::new(run.id.clone(), self.messages.clone())
            .with_context(ctx.request.clone())
            .with_experiment(experiment);
        if self.runner.supports_tool_mocks() {
            input = input.with_tool_mocks(Arc::clone(&ctx.tool_mocks));
        }
        let started = {
            let cancelled = pin!(ctx.cancel.cancelled());
            let start = pin!(AssertUnwindSafe(self.runner.start(input)).catch_unwind());
            match select(cancelled, start).await {
                Either::Left(_) => None,
                Either::Right((started, _)) => Some(started),
            }
        };
        let events = match started {
            None => {
                let err = Error::cancelled("the experiment cancelled the run");
                return Err(self.end(run, err).await);
            }
            Some(Err(_)) => {
                let err = Error::internal("the agent panicked starting the run");
                return Err(self.end(run, err).await);
            }
            Some(Ok(Err(err))) => return Err(self.end(run, err).await),
            Some(Ok(Ok(events))) => events,
        };
        run.transition(RunStatus::Running)?;
        if let Err(err) = self.runs.put_run(&run).await {
            // Dropping the stream cancels the run.
            drop(events);
            return Err(self.end(run, err).await);
        }
        Ok((run, events))
    }

    /// Stores how the run ended and gives the attempt's output or error.
    async fn conclude(
        &self,
        mut run: Run,
        end: End,
        produced: &mut Produced,
    ) -> Result<TargetOutput> {
        run.usage = produced.usage.unwrap_or_default();
        let err = match end {
            End::Finished {
                status,
                usage,
                error,
            } => {
                if produced.usage.is_none() {
                    run.usage = usage;
                }
                match (status, error) {
                    (RunStatus::Completed, _) => return self.completed(run, produced).await,
                    (RunStatus::Cancelled, _) => Error::cancelled("the agent's run was cancelled"),
                    (_, Some(err)) => err,
                    (status, None) => {
                        Error::internal(format!("the agent's run ended as {status:?}"))
                    }
                }
            }
            End::Suspended { reason, payload } => {
                // The tool the run waits on, when the runner says (an approval).
                let waiting = serde_json::from_value::<ToolApprovalRequest>(payload)
                    .ok()
                    .and_then(|request| request.calls.into_iter().next());
                let failure = match waiting {
                    Some(call) => self.ctx.tool_mocks.refuse_wait(&call.name),
                    None => self.ctx.tool_mocks.refuse_suspension(&reason),
                };
                Error::unsupported(failure.message)
            }
            End::Cancelled => Error::cancelled("the experiment cancelled the run"),
            End::Broken => Error::internal(
                "the agent's event stream ended without `run_finished` or `suspended`",
            ),
            End::Panicked(err) => err,
        };
        Err(self.end(run, err).await)
    }

    /// Stores the completed run and gives the attempt's output. A failure to store it
    /// fails the attempt for good: the run happened, and a retry would run it again. The
    /// record then stays `running` until recovery fails it.
    async fn completed(&self, mut run: Run, produced: &mut Produced) -> Result<TargetOutput> {
        run.transition(RunStatus::Completed)?;
        self.runs.put_run(&run).await.map_err(Error::never_retry)?;
        self.output(&run, std::mem::take(&mut produced.output))
    }

    /// Reads the run's events until it ends or the attempt is over (`ctx.cancel`, which
    /// drops the stream and so cancels the run). The cancellation is checked before each
    /// event, and the loop yields every 64 events, so a stream that is always ready cannot
    /// delay it.
    async fn follow(
        &self,
        mut events: BoxStream<'static, RunEvent>,
        run: &mut Run,
        produced: &mut Produced,
    ) -> End {
        let mut seen: u32 = 0;
        loop {
            // Let other tasks (the item timeout on a single-threaded runtime) run now and
            // then, even when the stream is always ready.
            seen = seen.wrapping_add(1);
            if seen.is_multiple_of(64) {
                tokio::task::yield_now().await;
            }
            let next = {
                let cancelled = pin!(self.ctx.cancel.cancelled());
                let event = pin!(events.next());
                match select(cancelled, event).await {
                    Either::Left(_) => None,
                    Either::Right((event, _)) => Some(event),
                }
            };
            let event = match next {
                Some(Some(event)) => event,
                Some(None) => return End::Broken,
                None => return End::Cancelled,
            };
            match event {
                RunEvent::Message { message } => {
                    // A tool-results message means a tool ran, whether or not the
                    // runner sent `tool_call` events.
                    produced.called_tools |= message.role == Role::Tool;
                    produced.output.push(message);
                }
                RunEvent::StepStarted { step_seq, .. } => {
                    produced.step_marks.insert(step_seq, produced.output.len());
                }
                RunEvent::StepRetracted { step_seq } => {
                    if let Some(mark) = produced.step_marks.get(&step_seq) {
                        produced.output.truncate(*mark);
                    }
                }
                RunEvent::Usage { usage } => {
                    *produced.usage.get_or_insert_with(Usage::default) += usage;
                }
                RunEvent::TraceStarted {
                    trace_id,
                    root_span_id,
                } => {
                    run.trace_id = Some(trace_id);
                    run.root_span_id = Some(root_span_id);
                    // The trace link shows while the run goes on. A failed write only
                    // delays it to the final write, which reports its own error.
                    let _ = self.runs.put_run(run).await;
                }
                RunEvent::ToolCall { .. } | RunEvent::ToolResult { .. } => {
                    produced.called_tools = true;
                }
                RunEvent::Suspended { reason, payload } => {
                    return End::Suspended { reason, payload };
                }
                RunEvent::RunFinished {
                    status,
                    usage,
                    error,
                } => {
                    return End::Finished {
                        status,
                        usage,
                        error: error.map(Error::from),
                    };
                }
                _ => {}
            }
        }
    }

    /// The attempt's output from the messages of a completed run.
    fn output(&self, run: &Run, produced: Vec<Message>) -> Result<TargetOutput> {
        let last_answer = produced
            .iter()
            .rposition(|message| message.role != Role::Assistant)
            .map_or(0, |index| index + 1);
        let answer = &produced[last_answer..];
        let output = serde_json::to_value(answer).map_err(|err| {
            Error::internal("the agent's answer did not serialize").with_source(err)
        })?;
        let score_input = ScoreInput::new(self.messages.clone(), produced);
        Ok(TargetOutput::new(output, score_input)
            .with_run(run.id.clone(), run.trace_id.clone())
            .with_usage(run.usage))
    }

    /// Stores the run ended by `err`, `cancelled` for a cancellation and `failed`
    /// otherwise, and returns `err`. A failure to store it is dropped: the run's own
    /// error is the one that matters (rule 33), and a record left behind is failed by
    /// recovery.
    async fn end(&self, mut run: Run, err: Error) -> Error {
        let ended = if err.code() == ErrorCode::Cancelled {
            run.transition(RunStatus::Cancelled)
        } else {
            run.fail(&err)
        };
        if ended.is_ok() {
            let _ = self.runs.put_run(&run).await;
        }
        err
    }
}

/// A scorer under calibration as an experiment target: each item holds a run as scorers
/// see it, and the score a person gave it as `ground_truth`.
///
/// The item's `input` must parse as a [`ScoreInput`] (`invalid_input` for the item
/// otherwise). The output is the scorer's [`ScoreResult`](krusta_core::score::ScoreResult)
/// as JSON. The experiment's scorers then get one turn: the first turn's input messages
/// of the item's input and that JSON as an assistant text message, with the item's
/// `ground_truth` as `expected`, so a distance or exact-match scorer compares the two.
/// They keep the item input's `system`, `context` and `metadata`; its other turns and
/// spans are the scorer's input, not theirs.
pub struct ScorerTarget {
    scorer: Arc<dyn Scorer>,
}

impl fmt::Debug for ScorerTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScorerTarget")
            .field("scorer", &self.scorer.info().name)
            .finish()
    }
}

impl ScorerTarget {
    /// Calibrates `scorer`.
    pub fn new(scorer: Arc<dyn Scorer>) -> Self {
        Self { scorer }
    }
}

#[async_trait]
impl EvalTarget for ScorerTarget {
    fn describe(&self) -> ExperimentTarget {
        ExperimentTarget::Scorer {
            scorer: self.scorer.info().name.clone(),
        }
    }

    async fn run(&self, item: &DatasetItem, _ctx: TargetContext) -> Result<TargetOutput> {
        let input = ScoreInput::deserialize(&item.input).map_err(|err| {
            Error::invalid_input("a scorer's item input is a score input").with_source(err)
        })?;
        let result = self.scorer.score(&input).await?;
        let output = serde_json::to_value(&result).map_err(|err| {
            Error::internal("the scorer's result did not serialize").with_source(err)
        })?;
        let answer = Message::assistant(output.to_string());
        let mut score_input = ScoreInput::new(input.input().to_vec(), vec![answer]);
        score_input.expected.clone_from(&item.ground_truth);
        score_input.system = input.system;
        score_input.context = input.context;
        score_input.metadata = input.metadata;
        Ok(TargetOutput::new(output, score_input))
    }
}

#[cfg(test)]
mod tests;
