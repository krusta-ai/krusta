//! The experiment targets beyond a closure: an agent ([`AgentTarget`]) and a scorer under
//! calibration ([`ScorerTarget`]) (RFC 0017, "The runner").

use std::collections::HashMap;
use std::fmt;
use std::pin::pin;
use std::sync::Arc;

use futures_util::StreamExt;
use futures_util::future::{Either, select};
use futures_util::stream::BoxStream;
use krusta_core::connector::RunStore;
use krusta_core::dataset::DatasetItem;
use krusta_core::event::RunEvent;
use krusta_core::experiment::{ExperimentRef, ExperimentTarget};
use krusta_core::id::{DatasetItemId, ToolName};
use krusta_core::message::{Message, Role};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::score::{ScoreInput, Scorer};
use krusta_core::{Error, Result, async_trait};
use serde_json::Value;

use super::{EvalTarget, TargetContext, TargetOutput};

/// An agent as an experiment target: each attempt is a run of the agent, stored like any
/// run so its trace and record can be opened from the item's result.
///
/// - **Input.** The item's `input` is a text (sent as one user message) or a list of
///   messages; anything else is `invalid_input` for the item.
/// - **Run record.** The run is stored `pending` in the experiment's tenant, owned by the
///   caller and with [`Run::experiment`] set, before the agent starts, then kept up to date
///   (`running`, its trace, its usage, its final status). Its events are not stored.
/// - **Output.** The output is the run's final assistant messages (those after its last
///   tool results), as a JSON list of messages; scorers get one turn: the input messages
///   and every message the run produced.
/// - **Mocks.** The item's tool mocks go to the agent when it serves them
///   ([`AgentRunner::supports_tool_mocks`]); the runner never runs an item that needs
///   mocks on an agent that does not.
/// - **Ends.** A failed run fails the attempt with the run's error, and a cancelled one
///   with `cancelled`. A run that suspends (an approval) is cancelled and stored `failed`,
///   and the item fails with `wait_in_experiment`: an experiment run never waits. When the
///   attempt runs out of time or the experiment is cancelled, the run is cancelled and
///   stored `cancelled`, from a task of its own (AGENTS.md rule 33).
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
        Value::Array(_) => serde_json::from_value(input.clone()).map_err(|err| {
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
    /// The tool of the latest call, which a suspension waits on.
    last_tool: Option<ToolName>,
}

/// How the run's stream ended.
enum End {
    Finished {
        status: RunStatus,
        usage: Usage,
        error: Option<Error>,
    },
    Suspended(String),
    Cancelled,
    Broken,
}

impl Drive {
    async fn run(self) -> Result<TargetOutput> {
        let (mut run, events) = self.start().await?;
        let mut produced = Produced::default();
        let end = self.follow(events, &mut run, &mut produced).await;
        self.conclude(run, end, produced).await
    }

    /// Stores the run `pending`, starts it and stores it `running`.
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
        let events = match self.runner.start(input).await {
            Ok(events) => events,
            Err(err) => return Err(self.end_failed(run, err).await),
        };
        run.transition(RunStatus::Running)?;
        if let Err(err) = self.runs.put_run(&run).await {
            // Dropping the stream cancels the run.
            drop(events);
            return Err(self.end_failed(run, err).await);
        }
        Ok((run, events))
    }

    /// Stores how the run ended and gives the attempt's output or error.
    async fn conclude(&self, mut run: Run, end: End, produced: Produced) -> Result<TargetOutput> {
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
                    (RunStatus::Completed, _) => {
                        run.transition(RunStatus::Completed)?;
                        self.runs.put_run(&run).await?;
                        return self.output(&run, produced);
                    }
                    (RunStatus::Cancelled, _) => Error::cancelled("the agent's run was cancelled"),
                    (_, Some(err)) => err,
                    (status, None) => {
                        Error::internal(format!("the agent's run ended as {status:?}"))
                    }
                }
            }
            End::Suspended(reason) => {
                let failure = match &produced.last_tool {
                    Some(tool) => self.ctx.tool_mocks.refuse_wait(tool),
                    None => self.ctx.tool_mocks.refuse_suspension(&reason),
                };
                return Err(self
                    .end_failed(run, Error::unsupported(failure.message))
                    .await);
            }
            End::Cancelled => Error::cancelled("the experiment cancelled the run"),
            End::Broken => Error::internal(
                "the agent's event stream ended without `run_finished` or `suspended`",
            ),
        };
        Err(self.end(run, err).await)
    }

    /// Reads the run's events until it ends or the attempt is over (`ctx.cancel`, which
    /// drops the stream and so cancels the run).
    async fn follow(
        &self,
        mut events: BoxStream<'static, RunEvent>,
        run: &mut Run,
        produced: &mut Produced,
    ) -> End {
        loop {
            let next = {
                let event = pin!(events.next());
                let cancelled = pin!(self.ctx.cancel.cancelled());
                match select(event, cancelled).await {
                    Either::Left((event, _)) => Some(event),
                    Either::Right(_) => None,
                }
            };
            let event = match next {
                Some(Some(event)) => event,
                Some(None) => return End::Broken,
                None => return End::Cancelled,
            };
            match event {
                RunEvent::Message { message } => produced.output.push(message),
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
                }
                RunEvent::ToolCall { name, .. } => produced.last_tool = Some(name),
                RunEvent::Suspended { reason, .. } => return End::Suspended(reason),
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

    /// The attempt's output from a completed run.
    fn output(&self, run: &Run, produced: Produced) -> Result<TargetOutput> {
        let last_answer = produced
            .output
            .iter()
            .rposition(|message| message.role != Role::Assistant)
            .map_or(0, |index| index + 1);
        let answer = &produced.output[last_answer..];
        let output = serde_json::to_value(answer).map_err(|err| {
            Error::internal("the agent's answer did not serialize").with_source(err)
        })?;
        let score_input = ScoreInput::new(self.messages.clone(), produced.output);
        Ok(TargetOutput::new(output, score_input)
            .with_run(run.id.clone(), run.trace_id.clone())
            .with_usage(run.usage))
    }

    /// Stores the run ended by `err`: `cancelled` for a cancellation, `failed` otherwise.
    /// Returns `err`; a store error is attached to it, never in its place.
    async fn end(&self, run: Run, err: Error) -> Error {
        if err.code() == krusta_core::ErrorCode::Cancelled {
            let mut run = run;
            if run.transition(RunStatus::Cancelled).is_ok() {
                // The run's own outcome is the error that matters (rule 33).
                let _ = self.runs.put_run(&run).await;
            }
            return err;
        }
        self.end_failed(run, err).await
    }

    /// Stores the run `failed` with `err` and returns `err`.
    async fn end_failed(&self, mut run: Run, err: Error) -> Error {
        if run.fail(&err).is_ok() {
            // The run's own outcome is the error that matters (rule 33).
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
/// as JSON. The experiment's scorers then get one turn: the item's input messages and
/// that JSON as an assistant text message, with the item's `ground_truth` as `expected`,
/// so a distance or exact-match scorer compares the two.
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
        let input: ScoreInput = serde_json::from_value(item.input.clone()).map_err(|err| {
            Error::invalid_input("a scorer's item input is a score input").with_source(err)
        })?;
        let result = self.scorer.score(&input).await?;
        let output = serde_json::to_value(&result).map_err(|err| {
            Error::internal("the scorer's result did not serialize").with_source(err)
        })?;
        let answer = Message::assistant(output.to_string());
        let mut score_input = ScoreInput::new(input.input().to_vec(), vec![answer]);
        score_input.expected.clone_from(&item.ground_truth);
        Ok(TargetOutput::new(output, score_input))
    }
}

#[cfg(test)]
mod tests;
