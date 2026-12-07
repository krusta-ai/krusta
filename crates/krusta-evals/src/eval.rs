//! Evals in `cargo test` (RFC 0016, "Evals in `cargo test`", #68).
//!
//! An [`Eval`] runs a target (an agent or a closure) on every case, scores each run, and
//! returns an [`EvalReport`] with a verdict:
//!
//! - A **gate** passes a case when its result there is perfect or `not_scorable`.
//! - A **case passes** when its target and scorers did not fail and every gate (case-level
//!   and per-turn) passed it.
//! - The **pass rate** is the share of cases that passed; it must be at least
//!   [`EvalBuilder::pass_rate`] (1 by default).
//! - A **threshold** holds when the average of the scorer's scored results is inside it;
//!   `not_scorable` results are left out. A gate or threshold with nothing scored fails.
//! - The **verdict** is `failed` when the pass rate is missed, a threshold fails or a gate
//!   scored nothing; `passed` when every case passed and every threshold average is
//!   perfect; `scored` otherwise. A report-only eval (no gate, threshold or pass rate) has
//!   no verdict, unless a case failed: then it is `failed`.
//!
//! ```
//! use krusta_core::message::Message;
//! use krusta_core::score::{ScoreThreshold, ScoreValue};
//! use krusta_evals::eval::{self, Eval, EvalCase, TargetInput};
//! use krusta_evals::{checks, text};
//!
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let echo = eval::from_fn(|input: TargetInput| async move {
//!     Ok(vec![Message::assistant(format!("You said: {}", input.messages[0].text()))])
//! });
//! let report = Eval::builder("echo")
//!     .target(echo)
//!     .case(EvalCase::new("hello", "hello").expected("You said: hello"))
//!     .gate(checks::includes("You said"))
//!     .threshold(text::content_similarity(), ScoreThreshold::at_least(ScoreValue::try_from(0.9)?))
//!     .build()?
//!     .run()
//!     .await?;
//! assert!(report.check().is_ok(), "{}", report.summary());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! # })?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Write as _;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use krusta_core::event::RunEvent;
use krusta_core::id::{ResourceId, RunId, ScorerName, ThreadId};
use krusta_core::message::Message;
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::score::{
    EvalVerdict, ScoreInput, ScoreResult, ScoreThreshold, ScoreTurn, ScoreValue, Scorer,
};
use krusta_core::{Error, ErrorBody, ErrorCode, Result, async_trait};
use serde::Serialize;
use serde_json::{Map, Value};

/// Default number of cases run at a time.
pub const DEFAULT_CONCURRENCY: NonZeroUsize = match NonZeroUsize::new(4) {
    Some(n) => n,
    None => NonZeroUsize::MIN,
};
/// Default time a case may take, all turns and scorers included.
pub const DEFAULT_CASE_TIMEOUT: Duration = Duration::from_secs(300);
/// Default first wait before retrying a rate-limited turn; it doubles per retry.
pub const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_secs(1);
/// Retries of a rate-limited turn before the case fails.
pub const RATE_LIMIT_RETRIES: u32 = 3;

/// One case: the turns to send, and what the scorers compare against.
#[derive(Debug, Clone, PartialEq)]
pub struct EvalCase {
    name: String,
    turns: Vec<Vec<Message>>,
    expected: Option<Value>,
    context: Vec<String>,
    metadata: Map<String, Value>,
}

impl EvalCase {
    /// A case with one turn: one user message.
    pub fn new(name: impl Into<String>, user_message: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            turns: vec![vec![Message::user(user_message)]],
            expected: None,
            context: Vec::new(),
            metadata: Map::new(),
        }
    }

    /// Adds a turn with one user message.
    #[must_use]
    pub fn turn(mut self, user_message: impl Into<String>) -> Self {
        self.turns.push(vec![Message::user(user_message)]);
        self
    }

    /// Adds a turn with these messages.
    #[must_use]
    pub fn turn_messages(mut self, messages: Vec<Message>) -> Self {
        self.turns.push(messages);
        self
    }

    /// Sets the expected answer.
    #[must_use]
    pub fn expected(mut self, expected: impl Into<Value>) -> Self {
        self.expected = Some(expected.into());
        self
    }

    /// Adds a context passage.
    #[must_use]
    pub fn context(mut self, context: impl Into<String>) -> Self {
        self.context.push(context.into());
        self
    }

    /// Adds a metadata entry, passed to the scorers in `ScoreInput::metadata`.
    #[must_use]
    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// The name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The turns' messages, never empty.
    pub fn turns(&self) -> &[Vec<Message>] {
        &self.turns
    }
}

/// What a target receives for one turn. Owned, so a closure can move it into its future.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TargetInput {
    /// The case.
    pub case: Arc<EvalCase>,
    /// Earlier turns of the same case, inputs and outputs.
    pub history: Vec<ScoreTurn>,
    /// This turn's messages.
    pub messages: Vec<Message>,
    /// A thread for this run of the case: fresh for every run, the same for all its turns.
    pub thread_id: ThreadId,
    /// A resource for this run of the case, like `thread_id`.
    pub resource_id: ResourceId,
}

/// What an eval runs.
#[async_trait]
pub trait EvalTarget: Send + Sync {
    /// Runs one turn and returns the messages it produced.
    async fn run_turn(&self, input: TargetInput) -> Result<Vec<Message>>;

    /// System prompt to record in `ScoreInput::system`.
    fn system(&self) -> Option<String> {
        None
    }
}

#[async_trait]
impl<T: EvalTarget + ?Sized> EvalTarget for Arc<T> {
    async fn run_turn(&self, input: TargetInput) -> Result<Vec<Message>> {
        (**self).run_turn(input).await
    }

    fn system(&self) -> Option<String> {
        (**self).system()
    }
}

/// An `AgentRunner` (an `Agent` included) as a target.
///
/// By default each turn sends the earlier turns' messages followed by this turn's, with
/// no thread, so agents without memory see the conversation. [`with_thread`] instead
/// runs each turn on the case run's own thread and resource ([`TargetInput::thread_id`])
/// and sends only the new messages, for agents whose memory keeps the history.
///
/// The turn's output is the messages of its `message` events, without those of a
/// retracted step. A run that suspends (an approval) ends the turn with what it produced;
/// its pending tool calls have no result, which many providers reject on the next turn. A
/// failed run fails the case with the run's error, a cancelled one with `cancelled`, and
/// a stream that ends without `run_finished` or `suspended` with `internal`.
///
/// [`with_thread`]: AgentTarget::with_thread
pub fn agent(runner: Arc<dyn AgentRunner>) -> AgentTarget {
    AgentTarget {
        runner,
        with_thread: false,
        system: None,
    }
}

/// See [`agent`].
pub struct AgentTarget {
    runner: Arc<dyn AgentRunner>,
    /// Whether turns run on the case run's thread, for agents with memory.
    with_thread: bool,
    system: Option<String>,
}

impl fmt::Debug for AgentTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentTarget")
            .field("agent", self.runner.id())
            .field("with_thread", &self.with_thread)
            .field("system", &self.system)
            .finish()
    }
}

impl AgentTarget {
    /// Runs each case on a fresh thread and resource and sends only each turn's messages.
    #[must_use]
    pub fn with_thread(mut self) -> Self {
        self.with_thread = true;
        self
    }

    /// The system prompt to record for scorers (`prompt_alignment` reads it).
    #[must_use]
    pub fn with_system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }
}

#[async_trait]
impl EvalTarget for AgentTarget {
    async fn run_turn(&self, input: TargetInput) -> Result<Vec<Message>> {
        let thread = self
            .with_thread
            .then(|| (input.thread_id.clone(), input.resource_id.clone()));
        let messages = if thread.is_some() {
            input.messages
        } else {
            input
                .history
                .into_iter()
                .flat_map(|turn| turn.input.into_iter().chain(turn.output))
                .chain(input.messages)
                .collect()
        };
        let mut run = RunInput::new(RunId::generate(), messages);
        if let Some((thread_id, resource_id)) = thread {
            run = run
                .with_thread(Some(thread_id))
                .with_resource(Some(resource_id));
        }
        let mut events = self.runner.start(run).await?;
        let mut output: Vec<Message> = Vec::new();
        // Number of output messages when each journal step started, to drop what a
        // retracted step produced.
        let mut step_marks: HashMap<u64, usize> = HashMap::new();
        while let Some(event) = events.next().await {
            match event {
                RunEvent::Message { message } => output.push(message),
                RunEvent::StepStarted { step_seq, .. } => {
                    step_marks.insert(step_seq, output.len());
                }
                RunEvent::StepRetracted { step_seq } => {
                    if let Some(mark) = step_marks.get(&step_seq) {
                        output.truncate(*mark);
                    }
                }
                RunEvent::Suspended { .. } => return Ok(output),
                RunEvent::RunFinished { status, error, .. } => {
                    return match status {
                        RunStatus::Completed => Ok(output),
                        RunStatus::Cancelled => {
                            Err(Error::cancelled("the agent's run was cancelled"))
                        }
                        _ => Err(error.map_or_else(
                            || Error::internal(format!("the agent's run ended as {status:?}")),
                            Error::from,
                        )),
                    };
                }
                _ => {}
            }
        }
        Err(Error::internal(
            "the agent's event stream ended without `run_finished` or `suspended`",
        ))
    }

    fn system(&self) -> Option<String> {
        self.system.clone()
    }
}

/// A closure as a target: `from_fn(|input| async move { ... })`.
pub fn from_fn<F, Fut>(f: F) -> FnTarget<F>
where
    F: Fn(TargetInput) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<Message>>> + Send + 'static,
{
    FnTarget { f, system: None }
}

/// See [`from_fn`].
pub struct FnTarget<F> {
    f: F,
    system: Option<String>,
}

impl<F> fmt::Debug for FnTarget<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FnTarget")
            .field("system", &self.system)
            .finish_non_exhaustive()
    }
}

impl<F> FnTarget<F> {
    /// The system prompt to record for scorers.
    #[must_use]
    pub fn with_system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }
}

#[async_trait]
impl<F, Fut> EvalTarget for FnTarget<F>
where
    F: Fn(TargetInput) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<Message>>> + Send + 'static,
{
    async fn run_turn(&self, input: TargetInput) -> Result<Vec<Message>> {
        (self.f)(input).await
    }

    fn system(&self) -> Option<String> {
        self.system.clone()
    }
}

/// How a scorer takes part in the verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScorerRole {
    /// Only reported.
    Report,
    /// Its average must hold a threshold.
    Threshold,
    /// Its results must be perfect on every case.
    Gate,
}

/// One scorer of an eval.
struct Entry {
    scorer: Arc<dyn Scorer>,
    role: ScorerRole,
    threshold: Option<ScoreThreshold>,
    turn: Option<NonZeroUsize>,
}

impl Entry {
    fn name(&self) -> &ScorerName {
        &self.scorer.info().name
    }
}

/// A named target of an eval.
struct Target {
    name: Option<String>,
    target: Arc<dyn EvalTarget>,
}

/// An eval: targets, cases, scorers, gates and thresholds. Built with [`Eval::builder`].
pub struct Eval {
    name: String,
    targets: Vec<Target>,
    variants: bool,
    cases: Vec<Arc<EvalCase>>,
    entries: Vec<Entry>,
    concurrency: NonZeroUsize,
    case_timeout: Duration,
    retry_backoff: Duration,
    pass_rate: Option<ScoreValue>,
}

impl fmt::Debug for Eval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Eval")
            .field("name", &self.name)
            .field("cases", &self.cases.len())
            .field(
                "scorers",
                &self.entries.iter().map(Entry::name).collect::<Vec<_>>(),
            )
            .field("concurrency", &self.concurrency)
            .field("case_timeout", &self.case_timeout)
            .field("pass_rate", &self.pass_rate)
            .finish_non_exhaustive()
    }
}

/// Builds an [`Eval`].
pub struct EvalBuilder {
    name: String,
    target: Option<Arc<dyn EvalTarget>>,
    variants: Vec<Target>,
    cases: Vec<EvalCase>,
    entries: Vec<Entry>,
    concurrency: NonZeroUsize,
    case_timeout: Duration,
    retry_backoff: Duration,
    pass_rate: Option<ScoreValue>,
}

impl fmt::Debug for EvalBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalBuilder")
            .field("name", &self.name)
            .field("cases", &self.cases.len())
            .finish_non_exhaustive()
    }
}

impl Eval {
    /// Starts an eval.
    pub fn builder(name: impl Into<String>) -> EvalBuilder {
        EvalBuilder {
            name: name.into(),
            target: None,
            variants: Vec::new(),
            cases: Vec::new(),
            entries: Vec::new(),
            concurrency: DEFAULT_CONCURRENCY,
            case_timeout: DEFAULT_CASE_TIMEOUT,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            pass_rate: None,
        }
    }
}

impl EvalBuilder {
    /// The target. Call [`variant`](Self::variant) instead to compare targets.
    #[must_use]
    pub fn target(mut self, target: impl EvalTarget + 'static) -> Self {
        self.target = Some(Arc::new(target));
        self
    }

    /// A named target in a matrix (models, prompt versions): one report per variant.
    #[must_use]
    pub fn variant(mut self, name: impl Into<String>, target: impl EvalTarget + 'static) -> Self {
        self.variants.push(Target {
            name: Some(name.into()),
            target: Arc::new(target),
        });
        self
    }

    /// Adds a case.
    #[must_use]
    pub fn case(mut self, case: EvalCase) -> Self {
        self.cases.push(case);
        self
    }

    /// Adds cases.
    #[must_use]
    pub fn cases(mut self, cases: impl IntoIterator<Item = EvalCase>) -> Self {
        self.cases.extend(cases);
        self
    }

    fn entry(
        mut self,
        scorer: impl Scorer + 'static,
        role: ScorerRole,
        threshold: Option<ScoreThreshold>,
        turn: Option<NonZeroUsize>,
    ) -> Self {
        self.entries.push(Entry {
            scorer: Arc::new(scorer),
            role,
            threshold,
            turn,
        });
        self
    }

    /// Reports the scorer's average and nothing else.
    #[must_use]
    pub fn scorer(self, scorer: impl Scorer + 'static) -> Self {
        self.entry(scorer, ScorerRole::Report, None, None)
    }

    /// The scorer's average must hold `threshold`.
    #[must_use]
    pub fn threshold(self, scorer: impl Scorer + 'static, threshold: ScoreThreshold) -> Self {
        self.entry(scorer, ScorerRole::Threshold, Some(threshold), None)
    }

    /// Every scored result of the scorer must be perfect: usually a check.
    #[must_use]
    pub fn gate(self, scorer: impl Scorer + 'static) -> Self {
        self.entry(scorer, ScorerRole::Gate, None, None)
    }

    /// Per-turn scorer: runs on the first `turn` turns (counted from 1) of each case, as
    /// if the conversation ended there.
    #[must_use]
    pub fn turn_scorer(self, turn: NonZeroUsize, scorer: impl Scorer + 'static) -> Self {
        self.entry(scorer, ScorerRole::Report, None, Some(turn))
    }

    /// Per-turn gate: like [`gate`](Self::gate), on the first `turn` turns.
    #[must_use]
    pub fn turn_gate(self, turn: NonZeroUsize, scorer: impl Scorer + 'static) -> Self {
        self.entry(scorer, ScorerRole::Gate, None, Some(turn))
    }

    /// Cases run at most this many at a time (default [`DEFAULT_CONCURRENCY`]).
    #[must_use]
    pub fn concurrency(mut self, limit: NonZeroUsize) -> Self {
        self.concurrency = limit;
        self
    }

    /// Time a case may take, all turns and scorers included (default
    /// [`DEFAULT_CASE_TIMEOUT`]).
    #[must_use]
    pub fn case_timeout(mut self, timeout: Duration) -> Self {
        self.case_timeout = timeout;
        self
    }

    /// First wait before retrying a rate-limited turn; it doubles per retry (default
    /// [`DEFAULT_RETRY_BACKOFF`], at most [`RATE_LIMIT_RETRIES`] retries).
    #[must_use]
    pub fn retry_backoff(mut self, backoff: Duration) -> Self {
        self.retry_backoff = backoff;
        self
    }

    /// Lowers the required share of passing cases (default 1).
    #[must_use]
    pub fn pass_rate(mut self, min: ScoreValue) -> Self {
        self.pass_rate = Some(min);
        self
    }

    /// The eval. Fails with `invalid_input` when: there is no target and no variant, or
    /// both; there are no cases; two cases have the same name; there is no scorer at all;
    /// two scorers have the same name at the same turn; a per-turn scorer names a turn that
    /// some case does not have; or the case timeout is zero.
    pub fn build(self) -> Result<Eval> {
        let (targets, variants) = match (self.target, self.variants.is_empty()) {
            (Some(target), true) => (vec![Target { name: None, target }], false),
            (None, false) => (self.variants, true),
            (Some(_), false) => {
                return Err(Error::invalid_input(
                    "an eval has either one target or variants, not both",
                ));
            }
            (None, true) => return Err(Error::invalid_input("an eval needs a target")),
        };
        if self.cases.is_empty() {
            return Err(Error::invalid_input("an eval needs at least one case"));
        }
        let mut names = HashSet::new();
        if let Some(case) = self
            .cases
            .iter()
            .find(|case| !names.insert(case.name.as_str()))
        {
            return Err(Error::invalid_input(format!(
                "two cases are named {:?}",
                case.name
            )));
        }
        if self.entries.is_empty() {
            return Err(Error::invalid_input(
                "an eval needs at least one scorer, gate or threshold",
            ));
        }
        let mut scorers = HashSet::new();
        if let Some(entry) = self
            .entries
            .iter()
            .find(|entry| !scorers.insert((entry.name().clone(), entry.turn)))
        {
            return Err(Error::invalid_input(format!(
                "two scorers are named `{}`; rename one with `.named(..)`",
                entry.name()
            )));
        }
        let shortest = self
            .cases
            .iter()
            .map(|case| case.turns.len())
            .min()
            .unwrap_or(0);
        if let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.turn.is_some_and(|turn| turn.get() > shortest))
        {
            return Err(Error::invalid_input(format!(
                "scorer `{}` grades turn {}, but a case has only {shortest} turn(s)",
                entry.name(),
                entry.turn.map_or(0, NonZeroUsize::get)
            )));
        }
        if self.case_timeout.is_zero() {
            return Err(Error::invalid_input("a case timeout must not be zero"));
        }
        Ok(Eval {
            name: self.name,
            targets,
            variants,
            cases: self.cases.into_iter().map(Arc::new).collect(),
            entries: self.entries,
            concurrency: self.concurrency,
            case_timeout: self.case_timeout,
            retry_backoff: self.retry_backoff,
            pass_rate: self.pass_rate,
        })
    }
}

/// The result of one per-turn scorer on one case.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct TurnResult {
    /// The turn, from 1.
    pub turn: NonZeroUsize,
    /// The result.
    pub result: ScoreResult,
}

/// One case of a report.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct CaseReport {
    /// The case's name.
    pub case: String,
    /// Results of the case-level scorers, in the order they were added.
    pub results: Vec<ScoreResult>,
    /// Results of the per-turn scorers.
    pub turn_results: Vec<TurnResult>,
    /// The first error of the target or a scorer: the case did not pass.
    pub error: Option<ErrorBody>,
    /// Whether the case passed.
    pub passed: bool,
}

/// One scorer of a report.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct ScorerSummary {
    /// The scorer.
    pub scorer: ScorerName,
    /// Turn, for per-turn scorers (from 1).
    pub turn: Option<NonZeroUsize>,
    /// How it takes part in the verdict.
    pub role: ScorerRole,
    /// Average of the raw scored results; `None` when none was scored.
    pub average: Option<f64>,
    /// Results that were scored.
    pub scored: usize,
    /// Results that were `not_scorable`.
    pub not_scorable: usize,
    /// The threshold, for threshold scorers.
    pub threshold: Option<ScoreThreshold>,
    /// Whether the gate passed every case it scored, or the threshold held; `None` for a
    /// report-only scorer.
    pub passed: Option<bool>,
}

/// The result of an eval on one target.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct EvalReport {
    /// The eval's name.
    pub eval: String,
    /// The variant's name, when the eval has variants.
    pub variant: Option<String>,
    /// One entry per case, in the order they were added.
    pub cases: Vec<CaseReport>,
    /// One entry per scorer, in the order they were added.
    pub scorers: Vec<ScorerSummary>,
    /// Share of cases that passed.
    pub pass_rate: f64,
    /// The verdict; `None` for a report-only eval whose cases all ran.
    pub verdict: Option<EvalVerdict>,
    /// How long the run took.
    pub duration_ms: u64,
}

/// A failed eval. `Display` and `Debug` both print the summary table, so a test that
/// returns `Result<(), Box<dyn std::error::Error>>` and ends with `report.check()?`
/// fails with a readable table.
pub struct EvalFailure {
    summary: String,
}

impl fmt::Display for EvalFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary)
    }
}

impl fmt::Debug for EvalFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary)
    }
}

impl std::error::Error for EvalFailure {}

impl EvalReport {
    /// `Ok` when the verdict is `passed`, `scored` or absent; otherwise an
    /// [`EvalFailure`] that prints the summary table.
    pub fn check(&self) -> std::result::Result<(), EvalFailure> {
        match self.verdict {
            None | Some(EvalVerdict::Passed | EvalVerdict::Scored) => Ok(()),
            Some(_) => Err(EvalFailure {
                summary: self.summary(),
            }),
        }
    }

    /// The summary table: one line per case with each case-level result, then one line
    /// per scorer with its average.
    pub fn summary(&self) -> String {
        let mut out = format!("eval `{}`", self.eval);
        if let Some(variant) = &self.variant {
            let _ = write!(out, " (variant `{variant}`)");
        }
        let passed = self.cases.iter().filter(|case| case.passed).count();
        let verdict = self
            .verdict
            .map_or_else(|| "none".to_owned(), |v| format!("{v:?}").to_lowercase());
        let _ = writeln!(
            out,
            ": verdict {verdict}, {passed}/{} case(s) passed ({:.0}%)",
            self.cases.len(),
            self.pass_rate * 100.0
        );
        for case in &self.cases {
            let mark = if case.passed { "ok  " } else { "FAIL" };
            let _ = write!(out, "  {mark} {}", case.case);
            for result in case
                .results
                .iter()
                .chain(case.turn_results.iter().map(|t| &t.result))
            {
                match result {
                    ScoreResult::Scored(score) => {
                        let _ = write!(out, "  {}={:.2}", score.scorer, score.value.get());
                    }
                    ScoreResult::NotScorable(n) => {
                        let _ = write!(out, "  {}=n/a", n.scorer);
                    }
                    _ => {}
                }
            }
            if let Some(error) = &case.error {
                let _ = write!(out, "  error: {}: {}", error.code, error.message);
            }
            out.push('\n');
            for result in case
                .results
                .iter()
                .chain(case.turn_results.iter().map(|t| &t.result))
            {
                if let ScoreResult::Scored(score) = result
                    && score.oriented() < 1.0
                    && let Some(reason) = &score.reason
                {
                    let _ = writeln!(out, "       {}: {reason}", score.scorer);
                }
            }
        }
        out.push_str("  scorers:\n");
        for s in &self.scorers {
            let role = format!("{:?}", s.role).to_lowercase();
            let turn = s.turn.map(|t| format!(" (turn {t})")).unwrap_or_default();
            let average = s
                .average
                .map_or_else(|| "n/a".to_owned(), |a| format!("{a:.2}"));
            let mark = match s.passed {
                Some(true) => " ok",
                Some(false) => " FAIL",
                None => "",
            };
            let _ = writeln!(
                out,
                "    {role} {}{turn}: average {average} over {} scored, {} not scorable{mark}",
                s.scorer, s.scored, s.not_scorable
            );
        }
        out
    }
}

/// Whether a gate result passes a case.
fn gate_passes(result: &ScoreResult) -> bool {
    match result {
        ScoreResult::Scored(score) => score.oriented() >= 1.0,
        _ => true,
    }
}

impl Eval {
    /// Runs every case against the target. A failed case does not make this fail: the
    /// report says so. Fails with `invalid_input` when the eval has variants (use
    /// [`run_variants`](Self::run_variants)).
    ///
    /// Dropping the future cancels the cases in flight.
    pub async fn run(&self) -> Result<EvalReport> {
        match self.targets.as_slice() {
            [target] if !self.variants => Ok(self.run_target(target).await),
            _ => Err(Error::invalid_input(
                "this eval has variants: run it with `run_variants`",
            )),
        }
    }

    /// One report per variant, in the order they were added. Fails with `invalid_input`
    /// without variants.
    pub async fn run_variants(&self) -> Result<Vec<EvalReport>> {
        if !self.variants {
            return Err(Error::invalid_input(
                "this eval has no variants: run it with `run`",
            ));
        }
        let mut reports = Vec::with_capacity(self.targets.len());
        for target in &self.targets {
            reports.push(self.run_target(target).await);
        }
        Ok(reports)
    }

    async fn run_target(&self, target: &Target) -> EvalReport {
        let started = Instant::now();
        // The futures are built before the stream: a closure inside the stream would make
        // the future of `run` not `Send` (a higher-ranked lifetime limitation of rustc).
        let runs: Vec<_> = self
            .cases
            .iter()
            .map(|case| self.run_case(target.target.as_ref(), case))
            .collect();
        let cases: Vec<CaseReport> = futures_util::stream::iter(runs)
            .buffered(self.concurrency.get())
            .collect()
            .await;
        let scorers = self.summarize(&cases);
        let passed = cases.iter().filter(|case| case.passed).count();
        #[expect(clippy::cast_precision_loss, reason = "case counts are small")]
        let pass_rate = passed as f64 / cases.len() as f64;
        let verdict = self.verdict(&cases, &scorers, pass_rate);
        EvalReport {
            eval: self.name.clone(),
            variant: target.name.clone(),
            cases,
            scorers,
            pass_rate,
            verdict,
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        }
    }

    fn verdict(
        &self,
        cases: &[CaseReport],
        scorers: &[ScorerSummary],
        pass_rate: f64,
    ) -> Option<EvalVerdict> {
        let judged =
            self.pass_rate.is_some() || self.entries.iter().any(|e| e.role != ScorerRole::Report);
        if !judged {
            return cases
                .iter()
                .any(|case| case.error.is_some())
                .then_some(EvalVerdict::Failed);
        }
        let required = self.pass_rate.map_or(1.0, ScoreValue::get);
        let failed = pass_rate < required
            || scorers
                .iter()
                .any(|s| s.passed == Some(false) && s.role == ScorerRole::Threshold)
            || scorers
                .iter()
                .any(|s| s.role == ScorerRole::Gate && s.scored == 0);
        if failed {
            return Some(EvalVerdict::Failed);
        }
        let perfect_thresholds = self
            .entries
            .iter()
            .zip(scorers)
            .filter(|(entry, _)| entry.role == ScorerRole::Threshold)
            .all(|(entry, summary)| {
                summary
                    .average
                    .is_some_and(|average| match entry.scorer.info().direction {
                        krusta_core::score::ScoreDirection::LowerIsBetter => average <= 0.0,
                        _ => average >= 1.0,
                    })
            });
        if pass_rate >= 1.0 && perfect_thresholds {
            Some(EvalVerdict::Passed)
        } else {
            Some(EvalVerdict::Scored)
        }
    }

    fn summarize(&self, cases: &[CaseReport]) -> Vec<ScorerSummary> {
        self.entries
            .iter()
            .map(|entry| {
                let results: Vec<&ScoreResult> = cases
                    .iter()
                    .filter_map(|case| result_of(case, entry))
                    .collect();
                let scored: Vec<f64> = results
                    .iter()
                    .filter_map(|r| r.score().map(|s| s.value.get()))
                    .collect();
                let not_scorable = results
                    .iter()
                    .filter(|r| matches!(r, ScoreResult::NotScorable(_)))
                    .count();
                #[expect(clippy::cast_precision_loss, reason = "case counts are small")]
                let average =
                    (!scored.is_empty()).then(|| scored.iter().sum::<f64>() / scored.len() as f64);
                let passed = match entry.role {
                    ScorerRole::Report => None,
                    ScorerRole::Gate => {
                        Some(!scored.is_empty() && results.iter().all(|r| gate_passes(r)))
                    }
                    ScorerRole::Threshold => Some(
                        average.is_some_and(|a| entry.threshold.is_some_and(|t| t.contains(a))),
                    ),
                };
                ScorerSummary {
                    scorer: entry.name().clone(),
                    turn: entry.turn,
                    role: entry.role,
                    average,
                    scored: scored.len(),
                    not_scorable,
                    threshold: entry.threshold,
                    passed,
                }
            })
            .collect()
    }

    /// Runs one case under its timeout.
    async fn run_case(&self, target: &dyn EvalTarget, case: &Arc<EvalCase>) -> CaseReport {
        match tokio::time::timeout(self.case_timeout, self.run_case_inner(target, case)).await {
            Ok(report) => report,
            Err(elapsed) => CaseReport {
                case: case.name.clone(),
                results: Vec::new(),
                turn_results: Vec::new(),
                error: Some(
                    Error::timeout(format!(
                        "the case did not finish within {:?}",
                        self.case_timeout
                    ))
                    .with_source(elapsed)
                    .to_body(),
                ),
                passed: false,
            },
        }
    }

    async fn run_case_inner(&self, target: &dyn EvalTarget, case: &Arc<EvalCase>) -> CaseReport {
        let mut report = CaseReport {
            case: case.name.clone(),
            results: Vec::new(),
            turn_results: Vec::new(),
            error: None,
            passed: false,
        };
        let input = match self.run_turns(target, case).await {
            Ok(input) => input,
            Err(err) => {
                report.error = Some(err.to_body());
                return report;
            }
        };
        let mut gates_pass = true;
        for entry in &self.entries {
            let scored = match entry.turn {
                None => entry.scorer.score(&input).await,
                Some(turn) => match input.first_turns(turn) {
                    Some(prefix) => entry.scorer.score(&prefix).await,
                    None => Err(Error::internal("a per-turn scorer outlived its turn check")),
                },
            };
            match scored {
                Ok(result) => {
                    if entry.role == ScorerRole::Gate && !gate_passes(&result) {
                        gates_pass = false;
                    }
                    match entry.turn {
                        None => report.results.push(result),
                        Some(turn) => report.turn_results.push(TurnResult { turn, result }),
                    }
                }
                Err(err) => {
                    report.error.get_or_insert_with(|| {
                        let message = format!("scorer `{}`: {}", entry.name(), err.message());
                        Error::new(err.code(), message).with_source(err).to_body()
                    });
                }
            }
        }
        report.passed = gates_pass && report.error.is_none();
        report
    }

    /// Sends every turn of `case` to the target and builds the input the scorers see.
    async fn run_turns(&self, target: &dyn EvalTarget, case: &Arc<EvalCase>) -> Result<ScoreInput> {
        let mut turns: Vec<ScoreTurn> = Vec::with_capacity(case.turns.len());
        // Fresh for every run of the case, so concurrent or repeated runs never share memory.
        let (thread_id, resource_id) = (ThreadId::generate(), ResourceId::generate());
        for messages in &case.turns {
            let input = TargetInput {
                case: Arc::clone(case),
                history: turns.clone(),
                messages: messages.clone(),
                thread_id: thread_id.clone(),
                resource_id: resource_id.clone(),
            };
            let output = self.run_turn_with_retries(target, input).await?;
            turns.push(ScoreTurn::new(messages.clone(), output));
        }
        let mut input = ScoreInput::from_turns(turns)?;
        input.system = target.system();
        input.expected.clone_from(&case.expected);
        input.context.clone_from(&case.context);
        input.metadata.clone_from(&case.metadata);
        Ok(input)
    }

    async fn run_turn_with_retries(
        &self,
        target: &dyn EvalTarget,
        input: TargetInput,
    ) -> Result<Vec<Message>> {
        let mut backoff = self.retry_backoff;
        let mut retries = 0;
        loop {
            match target.run_turn(input.clone()).await {
                Err(err)
                    if err.code() == ErrorCode::RateLimited && retries < RATE_LIMIT_RETRIES =>
                {
                    retries += 1;
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2);
                }
                other => return other,
            }
        }
    }
}

/// The result of `entry` on `case`, found by scorer name (unique per turn, checked by
/// `build`; a scorer's results carry its name). `None` when the scorer failed there.
fn result_of<'a>(case: &'a CaseReport, entry: &Entry) -> Option<&'a ScoreResult> {
    let name = Some(entry.name());
    match entry.turn {
        None => case.results.iter().find(|r| r.scorer() == name),
        Some(turn) => case
            .turn_results
            .iter()
            .find(|t| t.turn == turn && t.result.scorer() == name)
            .map(|t| &t.result),
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Eval>();
    assert_send_sync::<EvalBuilder>();
    assert_send_sync::<AgentTarget>();
    assert_send_sync::<FnTarget<fn(TargetInput) -> std::future::Ready<Result<Vec<Message>>>>>();
    assert_send_sync::<EvalReport>();
    assert_send_sync::<EvalFailure>();
};

/// The futures of `run` and `run_variants` are `Send`, so evals run on any runtime.
#[expect(dead_code, reason = "compile-time check only")]
fn assert_send_futures(eval: &Eval) {
    fn send<T: Send>(_: &T) {}
    send(&eval.run());
    send(&eval.run_variants());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checks;
    use futures_util::stream::BoxStream;
    use krusta_core::id::AgentId;
    use krusta_core::run::Usage;
    use krusta_core::score::{ScoreDirection, ScorerInfo, ScorerKind};
    use krusta_core::tool::ToolSpec;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn echo() -> FnTarget<impl Fn(TargetInput) -> futures_util::future::Ready<Result<Vec<Message>>>>
    {
        from_fn(|input: TargetInput| {
            let text = input.messages.iter().map(Message::text).collect::<String>();
            futures_util::future::ready(Ok(vec![Message::assistant(format!("echo {text}"))]))
        })
    }

    fn turn(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    /// A scorer that is never scorable.
    struct Never(ScorerInfo);

    #[async_trait]
    impl Scorer for Never {
        fn info(&self) -> &ScorerInfo {
            &self.0
        }
        async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
            Ok(self.0.not_scorable("never"))
        }
    }

    /// A scorer whose judge is down.
    struct Down(ScorerInfo);

    #[async_trait]
    impl Scorer for Down {
        fn info(&self) -> &ScorerInfo {
            &self.0
        }
        async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
            Err(Error::model("judge down"))
        }
    }

    fn never() -> Never {
        Never(ScorerInfo::new(
            ScorerName::from_static("never"),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "never scorable",
        ))
    }

    #[tokio::test]
    async fn a_passing_eval_passes() {
        let report = Eval::builder("echo")
            .target(echo())
            .case(EvalCase::new("a", "hi").expected("echo hi"))
            .case(EvalCase::new("b", "yo").expected("echo yo"))
            .gate(checks::includes("echo"))
            .threshold(
                checks::equals_expected(),
                ScoreThreshold::at_least(ScoreValue::ONE),
            )
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(report.verdict, Some(EvalVerdict::Passed));
        assert!((report.pass_rate - 1.0).abs() < f64::EPSILON);
        assert!(report.check().is_ok());
        assert_eq!(report.cases[0].results.len(), 2);
        assert_eq!(report.scorers[1].average, Some(1.0));
    }

    #[tokio::test]
    async fn a_failed_gate_fails_its_case_and_the_eval() {
        let eval = |rate: Option<ScoreValue>| {
            let builder = Eval::builder("echo")
                .target(echo())
                .case(EvalCase::new("good", "hi"))
                .case(EvalCase::new("bad", "bye"))
                .gate(checks::includes("hi"));
            match rate {
                Some(rate) => builder.pass_rate(rate),
                None => builder,
            }
            .build()
            .unwrap()
        };
        let report = eval(None).run().await.unwrap();
        assert_eq!(report.verdict, Some(EvalVerdict::Failed));
        assert!(!report.cases[1].passed);
        let failure = report.check().unwrap_err();
        assert!(failure.to_string().contains("FAIL bad"), "{failure}");
        assert_eq!(format!("{failure:?}"), failure.to_string());

        let half = ScoreValue::try_from(0.5).unwrap();
        let report = eval(Some(half)).run().await.unwrap();
        assert_eq!(report.verdict, Some(EvalVerdict::Scored));
        assert!(report.check().is_ok());
    }

    #[tokio::test]
    async fn thresholds_use_averages_and_fail_with_nothing_scored() {
        let report = Eval::builder("echo")
            .target(echo())
            .case(EvalCase::new("a", "hi").expected("echo hi"))
            .case(EvalCase::new("b", "yo").expected("nope"))
            .threshold(
                checks::equals_expected(),
                ScoreThreshold::at_least(ScoreValue::try_from(0.5).unwrap()),
            )
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(report.scorers[0].average, Some(0.5));
        assert_eq!(report.scorers[0].passed, Some(true));
        assert_eq!(report.verdict, Some(EvalVerdict::Scored));

        let report = Eval::builder("echo")
            .target(echo())
            .case(EvalCase::new("a", "hi"))
            .gate(never())
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert!(report.cases[0].passed);
        assert_eq!(report.scorers[0].not_scorable, 1);
        assert_eq!(report.scorers[0].passed, Some(false));
        assert_eq!(report.verdict, Some(EvalVerdict::Failed));
    }

    #[tokio::test]
    async fn report_only_evals_fail_only_on_errors() {
        let report = Eval::builder("echo")
            .target(echo())
            .case(EvalCase::new("a", "hi"))
            .scorer(checks::includes("nothing like this"))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(report.verdict, None);
        assert!(report.check().is_ok());

        let broken = from_fn(|_| async { Err(Error::model("down")) });
        let report = Eval::builder("broken")
            .target(broken)
            .case(EvalCase::new("a", "hi"))
            .scorer(checks::includes("x"))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(report.verdict, Some(EvalVerdict::Failed));
        assert_eq!(
            report.cases[0].error.as_ref().unwrap().code,
            ErrorCode::Model
        );
    }

    #[tokio::test]
    async fn a_failing_scorer_fails_its_case() {
        let down = Down(ScorerInfo::new(
            ScorerName::from_static("down"),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Judge,
            "always fails",
        ));
        let report = Eval::builder("down")
            .target(echo())
            .case(EvalCase::new("a", "hi"))
            .gate(down)
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        let error = report.cases[0].error.as_ref().unwrap();
        assert_eq!(error.code, ErrorCode::Model);
        assert!(error.message.contains("scorer `down`"), "{}", error.message);
        assert!(!report.cases[0].passed);
        assert_eq!(report.verdict, Some(EvalVerdict::Failed));
        assert_eq!(report.scorers[0].scored, 0);
    }

    #[tokio::test]
    async fn rate_limited_turns_are_retried() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let flaky = from_fn(move |_| {
            let n = seen.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 2 {
                    Err(Error::rate_limited("slow down"))
                } else {
                    Ok(vec![Message::assistant("ok")])
                }
            }
        });
        let report = Eval::builder("flaky")
            .target(flaky)
            .case(EvalCase::new("a", "hi"))
            .gate(checks::includes("ok"))
            .retry_backoff(Duration::from_millis(1))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(report.verdict, Some(EvalVerdict::Passed));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_cases_time_out() {
        let slow = from_fn(|_| async {
            std::future::pending::<()>().await;
            Ok(Vec::new())
        });
        let report = Eval::builder("slow")
            .target(slow)
            .case(EvalCase::new("a", "hi"))
            .gate(checks::includes("x"))
            .case_timeout(Duration::from_secs(5))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(
            report.cases[0].error.as_ref().unwrap().code,
            ErrorCode::Timeout
        );
        assert_eq!(report.verdict, Some(EvalVerdict::Failed));
    }

    #[tokio::test]
    async fn turns_see_their_history_and_turn_gates_grade_prefixes() {
        let target = from_fn(|input: TargetInput| async move {
            let n = input.history.len() + 1;
            Ok(vec![Message::assistant(format!("turn {n}"))])
        });
        let report = Eval::builder("chat")
            .target(target)
            .case(EvalCase::new("a", "one").turn("two"))
            .turn_gate(turn(1), checks::includes("turn 1"))
            .gate(checks::includes("turn 2"))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(
            report.verdict,
            Some(EvalVerdict::Passed),
            "{}",
            report.summary()
        );
        assert_eq!(report.cases[0].turn_results[0].turn, turn(1));
    }

    #[tokio::test]
    async fn variants_get_one_report_each() {
        let eval = Eval::builder("matrix")
            .variant("echo", echo())
            .variant(
                "quiet",
                from_fn(|_| async { Ok(vec![Message::assistant("...")]) }),
            )
            .case(EvalCase::new("a", "hi"))
            .gate(checks::includes("echo"))
            .build()
            .unwrap();
        assert_eq!(
            eval.run().await.unwrap_err().code(),
            ErrorCode::InvalidInput
        );
        let reports = eval.run_variants().await.unwrap();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].variant.as_deref(), Some("echo"));
        assert_eq!(reports[0].verdict, Some(EvalVerdict::Passed));
        assert_eq!(reports[1].verdict, Some(EvalVerdict::Failed));
    }

    #[test]
    fn build_rejects_bad_evals() {
        let base = || Eval::builder("e").case(EvalCase::new("a", "hi"));
        let err = |b: EvalBuilder| b.build().unwrap_err().code();
        assert_eq!(
            err(base().gate(checks::includes("x"))),
            ErrorCode::InvalidInput
        );
        assert_eq!(err(base().target(echo())), ErrorCode::InvalidInput);
        assert_eq!(
            err(base()
                .target(echo())
                .variant("v", echo())
                .gate(checks::includes("x"))),
            ErrorCode::InvalidInput
        );
        assert_eq!(
            err(base()
                .target(echo())
                .case(EvalCase::new("a", "again"))
                .gate(checks::includes("x"))),
            ErrorCode::InvalidInput
        );
        assert_eq!(
            err(base()
                .target(echo())
                .gate(checks::includes("x"))
                .scorer(checks::includes("y"))),
            ErrorCode::InvalidInput
        );
        assert_eq!(
            err(base()
                .target(echo())
                .turn_gate(turn(2), checks::includes("x"))),
            ErrorCode::InvalidInput
        );
        assert_eq!(
            err(base()
                .target(echo())
                .gate(checks::includes("x"))
                .case_timeout(Duration::ZERO)),
            ErrorCode::InvalidInput
        );
        assert!(
            base()
                .target(echo())
                .gate(checks::includes("x"))
                .turn_gate(turn(1), checks::includes("x"))
                .build()
                .is_ok()
        );
    }

    /// An agent that plays one script of events per run and records its inputs.
    struct FakeAgent {
        id: AgentId,
        runs: Mutex<VecDeque<Vec<RunEvent>>>,
        inputs: Mutex<Vec<RunInput>>,
    }

    impl FakeAgent {
        fn new(runs: Vec<Vec<RunEvent>>) -> Arc<Self> {
            Arc::new(Self {
                id: AgentId::try_from("bot".to_owned()).unwrap(),
                runs: Mutex::new(runs.into()),
                inputs: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl AgentRunner for FakeAgent {
        fn id(&self) -> &AgentId {
            &self.id
        }

        fn tools(&self) -> Vec<ToolSpec> {
            Vec::new()
        }

        async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
            self.inputs.lock().unwrap().push(input);
            let events = self.runs.lock().unwrap().pop_front().unwrap_or_default();
            Ok(futures_util::stream::iter(events).boxed())
        }
    }

    fn said(text: &str) -> RunEvent {
        RunEvent::Message {
            message: Message::assistant(text),
        }
    }

    fn finished(status: RunStatus, error: Option<ErrorBody>) -> RunEvent {
        RunEvent::RunFinished {
            status,
            usage: Usage::default(),
            error,
        }
    }

    #[tokio::test]
    async fn agent_targets_drop_retracted_steps_and_resend_history() {
        let fake = FakeAgent::new(vec![
            vec![
                RunEvent::StepStarted {
                    step_seq: 1,
                    kind: krusta_core::event::StepEventKind::ModelCall,
                },
                said("lost"),
                RunEvent::StepRetracted { step_seq: 1 },
                said("kept"),
                finished(RunStatus::Completed, None),
            ],
            vec![said("second"), finished(RunStatus::Completed, None)],
        ]);
        let target = agent(Arc::clone(&fake) as Arc<dyn AgentRunner>).with_system("be kind");
        let report = Eval::builder("agent")
            .target(target)
            .case(EvalCase::new("a", "one").turn("two"))
            .turn_gate(turn(1), checks::equals("kept"))
            .gate(checks::equals("second"))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(
            report.verdict,
            Some(EvalVerdict::Passed),
            "{}",
            report.summary()
        );
        let inputs = fake.inputs.lock().unwrap();
        assert_eq!(inputs[0].thread_id, None);
        let texts: Vec<String> = inputs[1].messages.iter().map(Message::text).collect();
        assert_eq!(texts, ["one", "kept", "two"]);
    }

    #[tokio::test]
    async fn agent_targets_with_threads_send_only_new_messages() {
        let done = || vec![said("ok"), finished(RunStatus::Completed, None)];
        let fake = FakeAgent::new(vec![done(), done(), done()]);
        let target = agent(Arc::clone(&fake) as Arc<dyn AgentRunner>).with_thread();
        Eval::builder("agent")
            .target(target)
            .case(EvalCase::new("a", "one").turn("two"))
            .case(EvalCase::new("b", "three"))
            .gate(checks::includes("ok"))
            .concurrency(NonZeroUsize::MIN)
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        let inputs = fake.inputs.lock().unwrap();
        assert_eq!(inputs[1].messages.len(), 1);
        assert!(inputs[0].thread_id.is_some());
        assert_eq!(inputs[0].thread_id, inputs[1].thread_id);
        assert_eq!(inputs[0].resource_id, inputs[1].resource_id);
        assert_ne!(inputs[0].thread_id, inputs[2].thread_id);
    }

    #[tokio::test]
    async fn agent_targets_report_failed_runs() {
        let target =
            |events: Vec<RunEvent>| agent(FakeAgent::new(vec![events]) as Arc<dyn AgentRunner>);
        let run = |t: AgentTarget| async move {
            t.run_turn(TargetInput {
                case: Arc::new(EvalCase::new("a", "hi")),
                history: Vec::new(),
                messages: vec![Message::user("hi")],
                thread_id: ThreadId::generate(),
                resource_id: ResourceId::generate(),
            })
            .await
        };
        let failed = target(vec![finished(
            RunStatus::Failed,
            Some(Error::unauthorized("bad key").to_body()),
        )]);
        assert_eq!(
            run(failed).await.unwrap_err().code(),
            ErrorCode::Unauthorized
        );
        let cancelled = target(vec![finished(RunStatus::Cancelled, None)]);
        assert_eq!(
            run(cancelled).await.unwrap_err().code(),
            ErrorCode::Cancelled
        );
        let cut = target(vec![said("partial")]);
        assert_eq!(run(cut).await.unwrap_err().code(), ErrorCode::Internal);
        let suspended = target(vec![
            said("waiting"),
            RunEvent::Suspended {
                reason: "approval".into(),
                payload: Value::Null,
            },
        ]);
        assert_eq!(run(suspended).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_runs_never_share_a_thread() {
        let seen: Arc<Mutex<Vec<(String, usize, ThreadId)>>> = Arc::default();
        let record = Arc::clone(&seen);
        let target = Arc::new(from_fn(move |input: TargetInput| {
            record.lock().unwrap().push((
                input.case.name().to_owned(),
                input.history.len(),
                input.thread_id.clone(),
            ));
            async { Ok(vec![Message::assistant("ok")]) }
        }));
        let eval = |target: Arc<dyn EvalTarget>| {
            Eval::builder("shared")
                .target(target)
                .case(EvalCase::new("refund", "one").turn("two"))
                .gate(checks::includes("ok"))
                .build()
                .unwrap()
        };
        let (a, b) = (eval(target.clone()), eval(target));
        let (ra, rb) = tokio::join!(a.run(), b.run());
        assert!(ra.unwrap().check().is_ok() && rb.unwrap().check().is_ok());
        let seen = seen.lock().unwrap();
        let firsts: Vec<&ThreadId> = seen.iter().filter(|s| s.1 == 0).map(|s| &s.2).collect();
        assert_eq!(firsts.len(), 2);
        assert_ne!(firsts[0], firsts[1]);
        for (_, _, thread) in seen.iter().filter(|s| s.1 == 1) {
            assert!(firsts.contains(&thread), "a second turn changed threads");
        }
    }

    /// A lower-is-better scorer whose value comes from the case's `v` metadata.
    struct Lower(ScorerInfo);

    #[async_trait]
    impl Scorer for Lower {
        fn info(&self) -> &ScorerInfo {
            &self.0
        }
        async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
            let v = input.metadata["v"].as_f64().unwrap();
            Ok(self.0.score(ScoreValue::try_from(v)?).into())
        }
    }

    fn lower() -> Lower {
        Lower(ScorerInfo::new(
            ScorerName::from_static("errors"),
            ScoreDirection::LowerIsBetter,
            ScorerKind::Code,
            "Share of errors.",
        ))
    }

    #[tokio::test]
    async fn lower_is_better_thresholds_and_gates() {
        let verdict = |v: f64, gate: bool| async move {
            let builder = Eval::builder("lower")
                .target(echo())
                .case(EvalCase::new("a", "hi").metadata("v", v));
            let builder = if gate {
                builder.gate(lower())
            } else {
                builder.threshold(
                    lower(),
                    ScoreThreshold::at_most(ScoreValue::try_from(0.1).unwrap()),
                )
            };
            builder.build().unwrap().run().await.unwrap().verdict
        };
        assert_eq!(verdict(0.0, false).await, Some(EvalVerdict::Passed));
        assert_eq!(verdict(0.05, false).await, Some(EvalVerdict::Scored));
        assert_eq!(verdict(0.2, false).await, Some(EvalVerdict::Failed));
        assert_eq!(verdict(0.0, true).await, Some(EvalVerdict::Passed));
        assert_eq!(verdict(0.5, true).await, Some(EvalVerdict::Failed));
    }

    /// Sets its flag when dropped.
    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// An agent whose run says one thing, then never ends.
    struct Hanging {
        id: AgentId,
        dropped: Arc<AtomicBool>,
    }

    #[async_trait]
    impl AgentRunner for Hanging {
        fn id(&self) -> &AgentId {
            &self.id
        }

        fn tools(&self) -> Vec<ToolSpec> {
            Vec::new()
        }

        async fn start(&self, _: RunInput) -> Result<BoxStream<'static, RunEvent>> {
            let guard = DropFlag(Arc::clone(&self.dropped));
            Ok(futures_util::stream::iter([said("thinking")])
                .chain(futures_util::stream::pending())
                .map(move |event| {
                    let _ = &guard;
                    event
                })
                .boxed())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_timed_out_case_drops_the_agent_run() {
        let dropped = Arc::new(AtomicBool::new(false));
        let hanging = Arc::new(Hanging {
            id: AgentId::try_from("slow".to_owned()).unwrap(),
            dropped: Arc::clone(&dropped),
        });
        let report = Eval::builder("hang")
            .target(agent(hanging))
            .case(EvalCase::new("a", "hi"))
            .gate(checks::includes("x"))
            .case_timeout(Duration::from_secs(1))
            .build()
            .unwrap()
            .run()
            .await
            .unwrap();
        assert_eq!(
            report.cases[0].error.as_ref().unwrap().code,
            ErrorCode::Timeout
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "the agent's stream outlived its case"
        );
    }
}
