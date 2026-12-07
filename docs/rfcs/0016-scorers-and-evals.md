# RFC 0016: Scorers and evals

- Status: Proposed
- Phase: 3
- Issues: #63, #64, #444, #442, #68

## Summary

A **scorer** grades one agent run and returns a typed score with a reason. Evals run
scorers over a set of cases inside `cargo test`, so a pull request that makes the agent
worse fails CI like any other test.

- **One trait for every scorer.** Code checks (`includes`, `called_tool`), text metrics
  (content similarity, keyword coverage) and LLM judges (faithfulness, toxicity, rubric)
  all implement `Scorer`. A scorer works the same way as a CI gate, in an experiment
  (RFC 0017, planned) and in online scoring of production traces (RFC 0017).
- **Scores are normalized.** Every score is a number from 0 to 1 with a direction (higher
  or lower is better), an optional label for categorical answers, an optional reason and
  free-form details. Averages, gates and thresholds work the same for every scorer.
- **A run that cannot be scored says so.** `not_scorable` (no ground truth, no tool calls
  to judge, ...) is a result, not an error, and it is left out of averages, gates and
  thresholds.
- **Judges are pipelines.** A scorer built from steps (`preprocess`, `analyze`,
  `generate_score`, `generate_reason`) where each step is a Rust function or a judge
  prompt with a typed, schema-checked output (`generate_score` is always a function). The judge has one configuration (model,
  instructions, retries, timeout); rubric scorers add an anchored scale.
- **Evals are tests.** `Eval` runs a target (an `AgentRunner` or a closure) on every case,
  multi-turn included, with a concurrency limit, and returns an `EvalReport` with a
  verdict. `report.check()?` in a `#[tokio::test]` fails the test with a readable table.

The wire types live in `krusta-core` (`krusta_core::score`), so the server, the store of
RFC 0017 and the exporters of RFC 0015 (planned) share them. RFCs 0013 to 0015 and 0017 are being
written alongside this one. The built-in scorers, the judge and the
harness live in a new crate, `krusta-evals`, behind the `evals` feature of `krusta`.
Nothing here stores anything: persisted scores (`ScoreRecord`, with a target and a
source), datasets, experiments and feedback are RFC 0017.

## Motivation

- **Agents regress silently.** A prompt change, a new model or a new tool changes answers
  without failing a single unit test. Today the only check is reading traces by hand.
- **Most checks need no model.** "Did it call `search` before `answer`?", "does the answer
  contain the order number?" are cheap, deterministic and run on every commit (#444).
- **Judges need a shape.** Without a shared pipeline every LLM-judge scorer reinvents
  prompt building, JSON parsing, retries and score scales, and their scores cannot be
  compared (#64, #442).
- **Scores outlive the test run.** Experiments compare scores across versions, online
  scoring stores them next to traces, and exporters send them to Langfuse or Datadog. They
  need one language-neutral format from day one (RFC 0001).
- **CI needs a verdict, not a number.** A threshold or a gate decides pass or fail; a run
  with neither only reports scores (#68).

## Design (complete types)

Derives are left out of the sketches unless they matter. Every wire type derives `Debug`,
`Clone`, `PartialEq`, `Serialize`, `Deserialize` and `JsonSchema` (rules 17 and 35), and
every public type is `Send + Sync`.

### Names and values (`krusta_core::score`)

```rust
/// Stable name of a scorer, such as `faithfulness` or `called_tool`. Same rules as
/// `ToolName` (1 to 64 characters among `A-Z a-z 0-9 _ -`). Stored scores are grouped by
/// it, so a built-in scorer never changes its name; two configured instances of one scorer in the same
/// eval must be told apart with `.named(...)` (see "Built-in scorers").
/// Defined in `id.rs` like `ToolName` (a `Cow<'static, str>`), so built-in scorers name
/// themselves with the `const fn from_static` and never go through a fallible path.
pub struct ScorerName(Cow<'static, str>);

/// A score from 0 to 1, finite. Built with `TryFrom<f64>`; deserialization runs the same
/// check, so a stored `1.2` or `NaN` is rejected (as `backend` by stores, rule 31). Its
/// JSON Schema is written by hand: `{"type": "number", "minimum": 0, "maximum": 1}`.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
#[serde(try_from = "f64", into = "f64")]
pub struct ScoreValue(f64);

impl ScoreValue {
    pub const ZERO: Self;
    pub const ONE: Self;
    pub const fn get(self) -> f64;
    /// `true` maps to 1, `false` to 0: how a check reports.
    pub const fn from_bool(passed: bool) -> Self;
    /// Maps `raw` on `[min, max]` to `[0, 1]`. `invalid_input` when `min >= max`, a bound
    /// is not finite, or `raw` is outside the range (never clamped, rule 32). A scorer
    /// that normalizes a judge's number checks the range in its judge step, so a bad
    /// number is retried and ends as `model`, not `invalid_input` (see "The judge").
    pub fn normalize(raw: f64, min: f64, max: f64) -> Result<Self>;
}

/// Which way is better. Hallucination, toxicity and bias are `lower_is_better`; every
/// other built-in scorer is `higher_is_better`.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreDirection { HigherIsBetter, LowerIsBetter, #[serde(other)] Unknown }

/// Who produced a score: code (checks, text metrics), an LLM judge, or a person (feedback,
/// RFC 0017). Exporters map it to the source field of their backend.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScorerKind { Code, Judge, Human, #[serde(other)] Unknown }
```

A score is always normalized because three consumers average and compare it: gates
(average must be 1), thresholds (`min`/`max`) and experiment comparisons. A judge that
answers on a 1 to 5 scale returns `ScoreValue::normalize(raw, 1.0, 5.0)` and keeps `raw` in
`details`. Booleans are 0 or 1. Categorical answers (a classifier's label) go in `label`,
with the value the scorer assigns to that label.

### Scores and results

```rust
/// What a scorer says about one run.
#[non_exhaustive]
pub struct Score {
    pub scorer: ScorerName,
    pub value: ScoreValue,
    pub direction: ScoreDirection,
    pub kind: ScorerKind,
    /// The categorical answer behind `value`, such as `positive` or `B`, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Why, in a sentence or two. Checks always set it; judges set it when the scorer has
    /// a `generate_reason` step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Scorer-specific data: the raw judge value, per-statement verdicts, classifier
    /// probabilities, matched keywords. Keys are documented on each scorer.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub details: Map<String, Value>,
}

impl Score {
    pub fn new(scorer: ScorerName, value: ScoreValue, direction: ScoreDirection, kind: ScorerKind) -> Self;
    #[must_use] pub fn with_reason(self, reason: impl Into<String>) -> Self;
    #[must_use] pub fn with_label(self, label: impl Into<String>) -> Self;
    #[must_use] pub fn with_detail(self, key: impl Into<String>, value: impl Into<Value>) -> Self;
    /// The value with "higher is better" orientation: `1 - value` for `lower_is_better`.
    /// `Unknown` is read as `higher_is_better`.
    pub fn oriented(&self) -> f64;
}

/// Why a run was not scored.
#[non_exhaustive]
pub struct NotScorable {
    pub scorer: ScorerName,
    pub reason: String,
}
impl NotScorable {
    pub fn new(scorer: ScorerName, reason: impl Into<String>) -> Self;
}

/// The outcome of one scorer on one run. Tagged by `type`:
/// `{"type": "scored", "scorer": "faithfulness", "value": 0.8, ...}` or
/// `{"type": "not_scorable", "scorer": "tool_call_accuracy", "reason": "no tool calls"}`.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreResult {
    Scored(Score),
    NotScorable(NotScorable),
    /// A result type added by a newer version. Its content was lost when this version
    /// parsed it: reports skip it like `not_scorable`, and stores never persist it (as
    /// `ContentPart::Unknown`).
    #[serde(other)]
    Unknown,
}

impl ScoreResult {
    pub fn score(&self) -> Option<&Score>;
    pub fn scorer(&self) -> Option<&ScorerName>;   // None only for `Unknown`
    pub fn not_scorable(scorer: ScorerName, reason: impl Into<String>) -> Self;
}
```

A scorer that fails (the judge model timed out after its retries, a judge answer never
matched its schema) returns `Err`, not `not_scorable`: an error is our problem or the
provider's, and the eval reports it as a failed case (see "Thresholds and verdicts"). `not_scorable` is
reserved for runs the scorer has nothing to say about.

### What a scorer sees

```rust
/// One run, as scorers see it. A wire type, so datasets (RFC 0017) and recorded fixtures
/// store it as JSON. Its JSON Schema is written by hand so `turns` keeps `minItems: 1`.
#[non_exhaustive]
pub struct ScoreInput {
    /// The conversation, one entry per user turn; at least one (checked by the
    /// constructors and on deserialization). Read with `turns()`.
    turns: Vec<ScoreTurn>,
    /// System prompt the agent ran with, if known (`prompt_alignment` reads it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// The expected answer (ground truth): a string for text answers, any JSON for
    /// structured ones. Only answers: expected tools and trajectories are given to their
    /// scorers when they are built. Scorers that need it return `not_scorable` without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<Value>,
    /// Retrieved or given context the answer must stay faithful to (faithfulness,
    /// hallucination, summarization).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<String>,
    /// Spans of the run, when it was traced (online scoring builds inputs from traces).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spans: Vec<SpanRecord>,
    /// Free-form data for custom scorers (case id, tags).
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

/// One user turn and everything the agent produced for it. A wire type.
#[non_exhaustive]
pub struct ScoreTurn {
    /// Messages sent for this turn, usually one user message.
    pub input: Vec<Message>,
    /// Messages the agent produced: assistant messages and tool results, in order.
    pub output: Vec<Message>,
}
impl ScoreTurn {
    pub fn new(input: Vec<Message>, output: Vec<Message>) -> Self;
}

/// A tool call found in a run, with its result when there is one. Not a wire type: it is
/// derived from the messages on demand.
#[non_exhaustive]
pub struct ToolCallRecord {
    /// Number of the turn, from 1 (every turn number in this RFC counts from 1).
    pub turn: NonZeroUsize,
    pub call_id: ToolCallId,
    pub name: ToolName,
    pub arguments: Value,
    /// `None` when the run ended before the tool answered (suspended for approval).
    pub output: Option<Value>,
    pub is_error: bool,
}

impl ScoreInput {
    /// A one-turn input: `input` messages and the agent's `output`.
    pub fn new(input: Vec<Message>, output: Vec<Message>) -> Self;
    /// `invalid_input` when `turns` is empty.
    pub fn from_turns(turns: Vec<ScoreTurn>) -> Result<Self>;
    /// A test builder: `ScoreInput::builder().user("hi").assistant("hello").build()?`,
    /// with `.tool_call(name, args)`, `.tool_result(output)`, `.tool_error(output)`,
    /// `.output_message(msg)`, `.next_turn()`, `.expected(..)`, `.context(..)`,
    /// `.system(..)`. Generates message ids and times; `build()` is `invalid_input` for a
    /// tool result with no pending call.
    pub fn builder() -> ScoreInputBuilder;
    #[must_use] pub fn with_expected(self, expected: impl Into<Value>) -> Self;
    #[must_use] pub fn with_context(self, context: Vec<String>) -> Self;
    #[must_use] pub fn with_system(self, system: impl Into<String>) -> Self;

    pub fn turns(&self) -> &[ScoreTurn];
    /// Replaces the turns, keeping the rest (`Prepare` narrows runs with it);
    /// `invalid_input` when `turns` is empty.
    pub fn set_turns(&mut self, turns: Vec<ScoreTurn>) -> Result<Vec<ScoreTurn>>; // returns the old turns
    /// The input of the first turn: what most single-answer scorers grade against.
    pub fn input(&self) -> &[Message];
    /// Every output message of every turn, in order (the accumulated output).
    pub fn output(&self) -> impl Iterator<Item = &Message>;
    /// User messages of every turn, in order.
    pub fn user_messages(&self) -> impl Iterator<Item = &Message>;
    /// Assistant messages of every turn, in order.
    pub fn assistant_messages(&self) -> impl Iterator<Item = &Message>;
    /// Text of the user messages of the first turn, joined with newlines.
    pub fn input_text(&self) -> String;
    /// Text of the last assistant message of the last turn that has text: "the answer".
    /// Empty when the agent wrote no text.
    pub fn output_text(&self) -> String;
    /// Exposed reasoning of every assistant message, in order.
    pub fn reasoning(&self) -> Vec<&str>;
    /// Every tool call of every turn, matched with its result by call id.
    pub fn tool_calls(&self) -> Vec<ToolCallRecord>;
    /// The tool names in call order (the trajectory).
    pub fn trajectory(&self) -> Vec<&ToolName>;
    /// `expected` as text: the string itself, or `None` when it is absent or not a string.
    pub fn expected_text(&self) -> Option<&str>;
    /// The first `n` turns (for per-turn scorers). `None` when `n` is more than the number
    /// of turns.
    pub fn first_turns(&self, n: NonZeroUsize) -> Option<ScoreInput>;
}
```

What scorers see in a multi-turn eval: `input()` is the first turn's input, `output()` the
output of all turns, `output_text()` the last answer, and `tool_calls()` the calls of all
turns (so `max_tool_calls` counts across turns, #444). Scorers that grade turn by turn (the
multi-turn judge) read `turns()`.

### The trait (`krusta_core::score`)

```rust
/// Static facts about a scorer, for reports and stored scores. A wire type (the server
/// lists the scorers it runs).
#[non_exhaustive]
pub struct ScorerInfo {
    pub name: ScorerName,
    pub direction: ScoreDirection,
    pub kind: ScorerKind,
    /// One line, for reports and the Studio.
    pub description: String,
}
impl ScorerInfo {
    pub fn new(name: ScorerName, direction: ScoreDirection, kind: ScorerKind, description: impl Into<String>) -> Self;
    /// A score from this scorer: name, direction and kind filled in.
    pub fn score(&self, value: ScoreValue) -> Score;
    /// A `not_scorable` result from this scorer.
    pub fn not_scorable(&self, reason: impl Into<String>) -> ScoreResult;
}

/// Grades one run. Object-safe and used as `Arc<dyn Scorer>`.
///
/// Contract (checked by `krusta_testkit::scorer::run_all`):
/// - The result's scorer name, direction and kind are `info()`'s.
/// - `not_scorable` only when the input lacks what the scorer needs; never for a failure.
/// - Errors: the graded run is data, not caller input, so nothing in it ever causes
///   `invalid_input` (that code is only for a scorer built with bad settings, and the
///   builders already reject those). A judge model that fails keeps the provider's code
///   (`model`, `timeout`, `rate_limited`, `unauthorized`, ...) except `invalid_input`, which
///   becomes `model`; a judge answer that does
///   not parse or is rejected after the retries is `model` (rule 31).
/// - Deterministic scorers (`kind == Code`) return the same result for the same input,
///   and never fail: a run they cannot grade is `not_scorable`.
/// - The future is `Send` and cancel-safe: dropping it leaves nothing behind.
#[async_trait]
pub trait Scorer: Send + Sync {
    fn info(&self) -> &ScorerInfo;
    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult>;
}
// `Arc<S>` and `Box<S>` implement `Scorer` for `S: Scorer + ?Sized`, so `Arc<dyn Scorer>`
// is a `Scorer`.
```

The trait is in `krusta-core` (not `krusta-evals`) because the server runs scorers for
online scoring (RFC 0017) on `Arc<dyn Scorer>` without depending on the judge or the
built-in scorers.

### Thresholds and verdicts (`krusta_core::score`)

```rust
/// Bounds a scorer's average must stay in, on the raw value (not oriented): a minimum for
/// higher-is-better scorers, a maximum for lower-is-better ones, both for a range. Fields
/// are private: at least one bound and `min <= max`, checked by the constructors and on
/// deserialization. Its JSON Schema is written by hand (`anyOf` requiring `min` or `max`). A wire type: `{"min": 0.8}`, `{"max": 0.1}`, `{"min": 0.4, "max": 0.6}`.
#[non_exhaustive]
pub struct ScoreThreshold { min: Option<ScoreValue>, max: Option<ScoreValue> }

impl ScoreThreshold {
    pub fn at_least(min: ScoreValue) -> Self;
    pub fn at_most(max: ScoreValue) -> Self;
    /// `invalid_input` when `min > max`.
    pub fn between(min: ScoreValue, max: ScoreValue) -> Result<Self>;
    pub fn min(&self) -> Option<ScoreValue>;
    pub fn max(&self) -> Option<ScoreValue>;
    pub fn contains(&self, average: f64) -> bool;
}

/// Outcome of an eval. A wire type.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EvalVerdict {
    /// Every case passed and every threshold average is perfect (1 for higher-is-better,
    /// 0 for lower-is-better). Report-only scorers do not count.
    Passed,
    /// Any other outcome that is not `Failed`: the pass rate was met and every threshold
    /// held, but some case did not pass or some threshold average was not perfect.
    /// Informative only.
    Scored,
    /// The pass rate was missed, a threshold failed, a gate had no scored result, or (in
    /// a report-only eval) a case failed.
    Failed,
    #[serde(other)]
    Unknown,
}
```

The rules, in one place:

- A **gate** is checked per case: it passes a case when its result there is perfect
  (oriented value 1) or `not_scorable`. Its summary's `passed` says whether it passed every
  case it scored; with a lowered `pass_rate` a gate may fail some cases and the eval still
  pass, which is what the pass rate is for.
- A **case passes** when its target and scorers did not fail and each gate (case-level and
  per-turn) is perfect or `not_scorable` on it. Thresholds do not decide whether one case
  passes: they apply to averages.
- The **pass rate** is the share of cases that passed. The required pass rate is 1 unless
  `pass_rate(min)` lowers it, so by default one failed gate fails the eval.
- A **threshold** holds when the average of the scorer's scored results is inside it.
  `not_scorable` results are left out of the average. A threshold or gate with no scored
  result at all fails ("nothing was graded"), so a misconfigured eval cannot pass silently.
- The **verdict** is `Failed` when the pass rate is missed, a threshold fails, or a gate
  (case-level or per-turn) has no scored result; otherwise `Passed` or `Scored` as above.
- A **report-only** eval (no gate, no threshold, no `pass_rate`) has no verdict while every
  case ran; if a case failed (the target or a scorer returned an error), its verdict is
  `Failed`, so a broken setup never passes silently.

### The judge (`krusta_evals::judge`)

```rust
/// How a scorer calls its judge model. Built with `JudgeConfig::builder(model)`.
///
/// Defaults: temperature 0, 2 attempts per step, 60 s timeout per attempt, a 1 s retry
/// backoff that doubles, 4,096 output tokens. `build()` fails with `invalid_input` for 0
/// attempts, more than 10, a zero timeout, a zero output token limit, or a negative or
/// non-finite temperature (rule 32). `Debug` is written by hand (it shows the model's `info()`).
#[derive(Clone)]
pub struct JudgeConfig {
    model: Arc<dyn ModelProvider>,
    /// Sent as the request's `system`, before the scorer's own instructions.
    instructions: Option<String>,
    settings: ModelSettings,
    max_attempts: u8,
    timeout: Duration,
    /// First wait before a retry after `rate_limited` or `timeout` (`.backoff(..)`).
    backoff: Duration,
}

/// An anchored scale for rubric-style judges: the judge answers a number in `[min, max]`
/// and the scorer normalizes it. Fields are private; `new` checks `min < max`, finite
/// bounds and anchors inside the range (`invalid_input`).
#[non_exhaustive]
pub struct ScoreScale { min: f64, max: f64, anchors: Vec<ScaleAnchor> }
impl ScoreScale {
    pub fn new(min: f64, max: f64, anchors: Vec<ScaleAnchor>) -> Result<Self>;
    pub fn min(&self) -> f64;
    pub fn max(&self) -> f64;
    pub fn anchors(&self) -> &[ScaleAnchor];
}
#[non_exhaustive]
pub struct ScaleAnchor { pub value: f64, pub meaning: String }
impl ScaleAnchor { pub fn new(value: f64, meaning: impl Into<String>) -> Self; }

/// One step that reads `I` and produces `O`: a Rust function or a judge prompt. The
/// function runs inline on the scorer's task, so it must stay cheap (string work,
/// counting); a scorer that needs long CPU work implements `Scorer` itself and uses
/// `spawn_blocking` (rule 13). `Debug` is written by hand.
pub enum Step<I, O> {
    Function(Arc<dyn Fn(&I) -> Result<O> + Send + Sync>),
    /// Asks the judge. The prompt builds the user message from the step input; the answer
    /// must be JSON matching `O`'s JSON Schema, sent as `output_schema`.
    Judge(JudgePrompt<I, O>),
}
impl<I, O> Step<I, O> {
    pub fn function(f: impl Fn(&I) -> Result<O> + Send + Sync + 'static) -> Self;
    pub fn judge(prompt: JudgePrompt<I, O>) -> Self;
}

/// A judge prompt and the check of its answer. `Debug` is written by hand.
pub struct JudgePrompt<I, O> {
    prompt: Arc<dyn Fn(&I) -> String + Send + Sync>,
    /// `schema_for!(O)`, captured by `new` (sent as `output_schema`).
    schema: Value,
    /// `serde_json::from_value::<O>`, captured by `new`, so the pipeline needs no serde
    /// bound on `O` (function steps may output any type).
    parse: fn(Value) -> serde_json::Result<O>,
    validate: Option<Arc<dyn Fn(&I, &O) -> std::result::Result<(), String> + Send + Sync>>,
}
impl<I, O: DeserializeOwned + JsonSchema> JudgePrompt<I, O> {
    pub fn new(prompt: impl Fn(&I) -> String + Send + Sync + 'static) -> Self;
    /// Rejects an answer that parsed but is not acceptable (a rubric value outside its
    /// scale, probabilities that do not sum to about 1). A rejected answer is retried like
    /// one that did not parse; after the last attempt the step fails with
    /// `Error::new(ErrorCode::Model, ..)` whose message includes the rejection text (a
    /// parse failure keeps the `serde_json::Error` as its source instead).
    #[must_use]
    pub fn validate(self, check: impl Fn(&I, &O) -> std::result::Result<(), String> + Send + Sync + 'static) -> Self;
}

/// The answer of a judge reason step.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct Reason { pub reason: String }
```

A judge step sends `system` (the config's instructions, then the scorer's), one user
message with the prompt, and `output_schema = schema_for!(O)`. `O` must be a JSON object
type, because structured output needs an object at the root; the builder checks the schema
and returns `invalid_input` otherwise. An answer that does not parse as `O`, or that the
prompt's `validate` rejects, is retried with the same request until `max_attempts`; then the step fails
with `model` (a parse failure keeps the `serde_json::Error` as its source). A model error
that is `rate_limited` or `timeout` is also retried, after a backoff of 1 s that doubles
per attempt; other errors fail at once. Provider errors keep their code (a `rate_limited`
that outlasts the retries stays `rate_limited`, an `unauthorized` stays `unauthorized`),
except `invalid_input`: the judge request was built from the graded run, so a provider
that rejects it (context too long, a part it cannot express) fails the step with `model`,
keeping the provider's error with `.with_source(err)`. Each attempt runs under the config's timeout; an attempt that runs out is
retried like a provider `timeout`, and the last one fails the step with `timeout`.

### Pipeline scorers (`krusta_evals::pipeline`)

The run moves through the steps; each step reads a struct that owns everything before it,
so nothing is cloned between steps (the prepared run is the one clone, made by `prepare`).

```rust
/// What `analyze` reads.
#[non_exhaustive]
pub struct AnalyzeInput<P> { pub run: ScoreInput, pub preprocessed: P }
/// What `generate_score` reads.
#[non_exhaustive]
pub struct ScoreStepInput<P, A> { pub run: ScoreInput, pub preprocessed: P, pub analysis: A }
/// What `generate_reason` reads: the same, plus the score.
#[non_exhaustive]
pub struct ReasonInput<P, A> { pub run: ScoreInput, pub preprocessed: P, pub analysis: A, pub graded: Graded }

/// What `generate_score` returns.
#[non_exhaustive]
pub enum Graded {
    Value(ScoreValue),
    /// A value plus a categorical label (classifiers).
    Labeled { value: ScoreValue, label: String },
    /// Nothing to grade, with the reason.
    NotScorable(String),
}

/// A scorer made of steps. `P` and `A` are `()` when the step is absent. `Debug` is
/// written by hand (it shows `info`).
pub struct PipelineScorer<P = (), A = ()> { /* info, judge, prepare, steps */ }
impl PipelineScorer {
    pub fn builder(info: ScorerInfo) -> PipelineBuilder<(), ()>;
}

// Every method below has `P: Send + Sync + 'static, A: Send + Sync + 'static`: step
// outputs are held across judge `.await`s inside a `Send` future.
impl<P, A> PipelineBuilder<P, A> {
    /// Required when a step is `Step::Judge`: `build()` returns `invalid_input` for a judge
    /// step without a judge.
    pub fn judge(self, config: JudgeConfig) -> Self;
    /// Filters the run before any step sees it (see "Preparing the run").
    pub fn prepare(self, prepare: Prepare) -> Self;
    /// Renames the scorer (two instances in one eval), as `.named` on the built-ins.
    pub fn named(self, name: ScorerName) -> Self;
    /// The scorer's own judge instructions, sent after the config's in `system`.
    pub fn instructions(self, text: impl Into<String>) -> Self;
}
impl PipelineBuilder<(), ()> {
    /// Optional, first: turns the run into `P` (extract statements, claims, tool calls).
    pub fn preprocess<P>(self, step: Step<ScoreInput, P>) -> PipelineBuilder<P, ()>;
}
impl<P> PipelineBuilder<P, ()> {
    /// Optional, after `preprocess`: grades the preprocessed data into `A` (verdicts).
    pub fn analyze<A>(self, step: Step<AnalyzeInput<P>, A>) -> PipelineBuilder<P, A>;
}
impl<P, A> PipelineBuilder<P, A> {
    /// Required: turns everything into a score. Always a function: judges give verdicts,
    /// code computes the number, so the same verdicts always give the same score.
    pub fn generate_score(self, f: impl Fn(&ScoreStepInput<P, A>) -> Result<Graded> + Send + Sync + 'static) -> PipelineReady<P, A>;
}
impl<P, A> PipelineReady<P, A> {
    /// Optional: explains the score. A judge reason step answers `{"reason": "..."}`.
    /// Not run when `generate_score` returned `Graded::NotScorable`.
    pub fn generate_reason(self, step: Step<ReasonInput<P, A>, Reason>) -> Self;
    /// `invalid_input` for a judge step without a judge, or `info.kind` that is not
    /// `judge` while a step is a judge (and the reverse).
    pub fn build(self) -> Result<PipelineScorer<P, A>>;
}
```

The order is enforced by the types: `preprocess` exists only on `PipelineBuilder<(), ()>`
and `analyze` only on `PipelineBuilder<P, ()>`, so neither can be called twice or out of
order (a step whose output type is itself `()` is the only way around it, and harmless).

Error codes: the graded run never causes `invalid_input` (trait contract), so an
`invalid_input` returned by any function step or by `Prepare::custom` is mapped by the
step: `model` from `generate_score` or `generate_reason` of a judge scorer (the bad value
came from a judge), `internal` everywhere else (our bug). The source is kept. Scorers that check judge numbers do it in
`JudgePrompt::validate`, so a bad number is retried before it reaches `generate_score`.

Each built-in judge scorer is a `PipelineScorer` with its prompts. Their prompts are
private constants; users who need different wording build their own pipeline. Built-in
scorers are assembled directly, not through the fallible builder, so their constructors
return the scorer itself (see the next section for the few that validate an argument).

### Preparing the run (`krusta_evals::prepare`)

```rust
/// Narrows what a scorer sees, before its first step. Private fields and chained setters;
/// an exception to RFC 0002 rule 13: nothing in it can be invalid, so there is no
/// `build()`. `Debug` is
/// written by hand.
#[derive(Clone, Default)]
pub struct Prepare { /* keep_parts, keep_tools, last_turns, drop_metadata, custom */ }
impl Prepare {
    pub fn new() -> Self;
    /// Keep only these content part types (default: all; an empty list keeps none).
    /// Messages left without content are dropped.
    #[must_use] pub fn keep_parts(self, parts: impl IntoIterator<Item = PartType>) -> Self;
    /// Keep only calls to (and results of) these tools (default: all; an empty list keeps
    /// none). A result follows the call it answers: the latest unanswered call with its
    /// id, the rule of `ScoreInput::tool_calls`, over the inputs and outputs of every
    /// turn. Results that answer no call are dropped.
    #[must_use] pub fn keep_tools(self, tools: impl IntoIterator<Item = ToolName>) -> Self;
    /// Keep only the last `n` turns.
    #[must_use] pub fn last_turns(self, n: NonZeroUsize) -> Self;
    /// Drop message metadata, `spans` and `metadata`.
    #[must_use] pub fn drop_metadata(self) -> Self;
    /// Runs last, for anything else.
    #[must_use] pub fn custom(self, f: impl Fn(ScoreInput) -> Result<ScoreInput> + Send + Sync + 'static) -> Self;
    /// Applies `keep_tools`, `last_turns`, `keep_parts`, `drop_metadata`, then `custom`.
    pub fn apply(&self, input: ScoreInput) -> Result<ScoreInput>;
}

/// Content part types, by their wire `type` name.
#[non_exhaustive]
pub enum PartType { Text, Reasoning, Image, ToolCall, ToolResult }
```

### Built-in scorers (`krusta_evals::scorers`)

Modules: `krusta_evals::checks`, `krusta_evals::text` and `krusta_evals::judges`. Every
built-in scorer documents its direction, what makes it `not_scorable` and its `details`
keys, and has unit tests per check and per text scorer (#444). Names are stable (they
group stored scores). Constructors return the scorer, except those that validate an
argument and return `Result` (`invalid_input`): `matches` (the pattern compiles),
`tool_order` and `tool_call_accuracy` (at least one name), `classifier` (at least two distinct labels, none empty or containing `|`). Every
constructor has
`.named(ScorerName)` for a second instance of the same scorer in one eval; an eval with
two scorers of the same name is `invalid_input` (see "Evals").

**Checks (#444)**, kind `code`, higher is better, value 0 or 1, always with a reason that
says what was found:

| Constructor | Name | Passes when |
|---|---|---|
| `includes(text)` | `includes` | the answer contains `text` |
| `excludes(text)` | `excludes` | the answer does not contain `text` |
| `equals(text)` | `equals` | the answer, trimmed, equals `text` |
| `equals_expected()` | `equals_expected` | the answer equals `expected` (string), or parses as JSON equal to it; not scorable without `expected` |
| `matches(pattern)` | `matches` | the answer matches the regular expression (linear-time `regex` syntax) |
| `similarity(text, min: ScoreValue)` | `similarity` | length-normalized edit similarity of the answer and `text` is at least `min` (case and whitespace folded with `.case_insensitive()`) |
| `called_tool(name)` | `called_tool` | some turn called `name` |
| `did_not_call(name)` | `did_not_call` | no turn called `name` |
| `tool_order(names)` | `tool_order` | `names` appear in this order (other calls may be between) |
| `max_tool_calls(n)` | `max_tool_calls` | at most `n` calls across all turns |
| `used_no_tools()` | `used_no_tools` | no tool call at all |
| `no_tool_errors()` | `no_tool_errors` | no tool result has `is_error` |

Checks are never `not_scorable` except `equals_expected`. Text comparisons are
case-sensitive; `.case_insensitive()` changes that. The configured value (tool name, text,
`n`) is in `details`, so stored scores of two `called_tool` checks can still be told apart
even when the name was not changed.

**Text scorers (#444)**, kind `code`:

| Scorer | Direction | Not scorable when | What |
|---|---|---|---|
| `content_similarity()` | higher | no `expected` text | normalized Levenshtein similarity of the answer and `expected`, after whitespace and case normalization |
| `textual_difference()` | lower | no `expected` text | `1 - similarity` without normalization; inserted, deleted and kept characters in `details` |
| `keyword_coverage(keywords)` | higher | no keywords (empty list and no content word in the input, or only keywords without letters or digits) | share of `keywords` (or of the input's content words) found in the answer; `details.missing` |
| `tone_consistency()` | higher | no sentiment word | stability of sentiment between input and answer, or across the answer's sentences with `.within_output()`, from a small built-in word list |

Edit distance costs O(n·m): when the two texts together exceed 4,096 characters the
comparison runs in `spawn_blocking` (rule 13).

**LLM judges, first batch (#64)**, kind `judge`. Every judge constructor takes a
`JudgeConfig` as its first argument (left out of the tables) and returns a `JudgeScorer`
(a `PipelineScorer` behind a trait object, with `.named(..)`), so the step types stay
private. A judge never computes the number: one judge call (the `analyze` step) labels
small units, code turns the labels into the score, and the reason step is a function
that builds the reason from the labels' own reasons, so a scorer makes one judge call per
run. Graded text goes into the prompt inside tags (`<answer>`, `<context>`, ...) with every
`</` in it defused (`<\/`), and every judge request's `system` ends with a note that text inside
the tags is data, not instructions. `rubric` takes the scale by reference (`&ScoreScale`):

| Scorer | Direction | Needs | How |
|---|---|---|---|
| `answer_relevancy` | higher | an answer | split the answer into statements; judge each as relevant to the input; share relevant |
| `faithfulness` | higher | `context` | split into claims; judge each as supported, contradicted or unknown by the context; share supported |
| `hallucination` | lower | `context` | share of claims that contradict the context |
| `toxicity` | lower | an answer | judge per statement; share toxic |
| `rubric(criteria, scale)` | higher | — | judge answers on the anchored `ScoreScale`; normalized, raw value in `details.raw` |
| `tool_call_accuracy_judge(criteria)` | higher | tool calls | judge decides for each call whether it was appropriate for the input (exactly one verdict per call, or the answer is retried); share appropriate |
| `trajectory_accuracy_judge(criteria)` | higher | tool calls | judge labels each step `good`, `unneeded` or `wrong` against `criteria`; share `good` |

Their deterministic siblings (kind `code`, no judge, separate names so stored scores never
mix):

| Scorer | Direction | Not scorable when | How |
|---|---|---|---|
| `tool_call_accuracy(expected_tools)` | higher | never | share of `expected_tools` that were called; with `.strict()`, unexpected calls fail it. The list must not be empty (`invalid_input` from the constructor; use `used_no_tools` instead) |
| `trajectory_accuracy(expected)` | higher | never | order-aware match of `trajectory()` against `expected`: exact, or the longest common subsequence over the longer length with `.relaxed()` |

**LLM judges, second batch (#442)**:

| Scorer | Direction | Needs | How |
|---|---|---|---|
| `answer_similarity` | higher | `expected` | judge splits the expected answer into facts and checks whether the answer states each (`matched`, `missing`, `contradicted`); share matched, a recall |
| `completeness` | higher | — | judge lists the asks in the input; share answered |
| `prompt_alignment` | higher | — | judge checks each instruction of the input and of `system`; share followed |
| `bias` | lower | an answer | judge per statement (unfair generalizations, contested opinions presented as the only view); share biased |
| `summarization` | higher | `context` (the source) | `min(faithfulness, coverage)` of the summary, both in `details` |
| `multi_turn(criterion)` | higher | — | judge grades every assistant turn against `criterion`; average, per-turn values in `details.turns` |
| `classifier(question, labels, direction)` (returns `Result<Classifier>`: labels and values are validated) | given | — | judge picks one label with probabilities; `label` set, `details.probabilities` kept; each label maps to the `ScoreValue` the caller gives |

Fixture tests replay a recorded judge answer through a scripted `ModelProvider` and assert
the score lands in an expected range (#64, #442 acceptance criteria); no test calls a real
model.

### Evals in `cargo test` (`krusta_evals::eval`, #68)

```rust
/// One case: the turns to send, and what the scorers compare against. Fields are private
/// (a case has at least one turn).
#[non_exhaustive]
pub struct EvalCase { name: String, turns: Vec<Vec<Message>>, expected: Option<Value>, context: Vec<String>, metadata: Map<String, Value> }
impl EvalCase {
    /// A case with one turn: one user message.
    pub fn new(name: impl Into<String>, user_message: impl Into<String>) -> Self;
    #[must_use] pub fn turn(self, user_message: impl Into<String>) -> Self;   // adds a turn
    #[must_use] pub fn turn_messages(self, messages: Vec<Message>) -> Self;
    #[must_use] pub fn expected(self, expected: impl Into<Value>) -> Self;
    #[must_use] pub fn context(self, context: impl Into<String>) -> Self;
    #[must_use] pub fn metadata(self, key: impl Into<String>, value: impl Into<Value>) -> Self;
    pub fn name(&self) -> &str;
    pub fn turns(&self) -> &[Vec<Message>];
}

/// What an eval runs.
#[async_trait]
pub trait EvalTarget: Send + Sync {
    /// Runs one turn and returns the messages it produced.
    async fn run_turn(&self, input: TargetInput) -> Result<Vec<Message>>;
    /// System prompt to record in `ScoreInput::system`.
    fn system(&self) -> Option<String> { None }
}

/// Owned, so a closure can move it into its future. `Debug` derived.
#[non_exhaustive]
pub struct TargetInput {
    pub case: Arc<EvalCase>,
    /// Earlier turns of the same case, inputs and outputs.
    pub history: Vec<ScoreTurn>,
    /// This turn's messages.
    pub messages: Vec<Message>,
    /// A thread and resource for this run of the case: fresh for every run (so concurrent
    /// or repeated runs never share memory), the same for all its turns.
    pub thread_id: ThreadId,
    pub resource_id: ResourceId,
}

/// An `AgentRunner` (an `Agent` included) as a target.
pub fn agent(runner: Arc<dyn AgentRunner>) -> AgentTarget;
/// A closure as a target: `from_fn(|input| async move { ... })`.
pub fn from_fn<F, Fut>(f: F) -> FnTarget<F>
where F: Fn(TargetInput) -> Fut + Send + Sync, Fut: Future<Output = Result<Vec<Message>>> + Send;
```

Two wrapper types instead of blanket impls, which would overlap. `AgentTarget` runs each
turn with `AgentRunner::start` and a fresh `RunId`:

- **History.** By default the adapter sends the earlier turns' messages followed by this
  turn's, with no thread, so agents without memory see the conversation.
  `.with_thread()` instead gives each case a fresh `ThreadId` and `ResourceId` and sends
  only this turn's messages, for agents whose memory keeps the history. The ids come from
  `TargetInput`, so running an eval again, or two at once, starts with empty memory.
- **Output.** The messages of the `message` events; messages of a step that is then
  retracted (`step_retracted`) are dropped, so a retried step is not counted twice. A run that ends `suspended` (approval)
  ends the turn with what it produced; its pending calls are tool calls without a result.
  A run that ends `failed` fails the case with the run's error; `cancelled` fails it with
  `cancelled`.
- **System prompt.** `.with_system(text)`, since `AgentRunner` does not expose it.

```rust
/// An eval: targets, cases, scorers, gates and thresholds. `Debug` by hand.
pub struct Eval { /* ... */ }
impl Eval {
    pub fn builder(name: impl Into<String>) -> EvalBuilder;
}
impl EvalBuilder {
    /// The target. Call `variant` instead (several times) to compare targets.
    pub fn target(self, target: impl EvalTarget + 'static) -> Self;
    /// A named target in a matrix (models, prompt versions): one report per variant.
    pub fn variant(self, name: impl Into<String>, target: impl EvalTarget + 'static) -> Self;
    pub fn case(self, case: EvalCase) -> Self;
    pub fn cases(self, cases: impl IntoIterator<Item = EvalCase>) -> Self;
    /// Reports the scorer's average and nothing else.
    pub fn scorer(self, scorer: impl Scorer + 'static) -> Self;
    /// The scorer's average must hold `threshold`.
    pub fn threshold(self, scorer: impl Scorer + 'static, threshold: ScoreThreshold) -> Self;
    /// Every scored result of the scorer must be perfect: usually a check.
    pub fn gate(self, scorer: impl Scorer + 'static) -> Self;
    /// Per-turn scorer: runs on the first `turn` turns (counted from 1) of each case, as
    /// if the conversation ended there. Reported per turn.
    pub fn turn_scorer(self, turn: NonZeroUsize, scorer: impl Scorer + 'static) -> Self;
    /// Per-turn gate: like `gate`, on the first `turn` turns.
    pub fn turn_gate(self, turn: NonZeroUsize, scorer: impl Scorer + 'static) -> Self;
    /// Cases run at most this many at a time. Default 4.
    pub fn concurrency(self, limit: NonZeroUsize) -> Self;
    /// Per-case timeout, all turns and scorers included. Default 5 minutes; zero is
    /// `invalid_input`.
    pub fn case_timeout(self, timeout: Duration) -> Self;
    /// Lowers the required share of passing cases (default 1).
    pub fn pass_rate(self, min: ScoreValue) -> Self;
    /// First wait before retrying a rate-limited turn; it doubles per retry. Default 1 s
    /// (tests lower it).
    pub fn retry_backoff(self, backoff: Duration) -> Self;
    /// `invalid_input` when: no target and no variant, or both; no cases; two cases with
    /// the same name; no scorer, gate or threshold at all; two scorers with the same name
    /// (at the same turn); a per-turn scorer for a turn that some case does not have.
    pub fn build(self) -> Result<Eval>;
}

impl Eval {
    /// Runs every case and every scorer against the target. A failed case does not make
    /// this fail: the report says so. `invalid_input` when the eval has variants (use
    /// `run_variants`).
    pub async fn run(&self) -> Result<EvalReport>;
    /// One report per variant, in the order they were added. `invalid_input` without
    /// variants.
    pub async fn run_variants(&self) -> Result<Vec<EvalReport>>;
}
```

Dropping the `run` future cancels the cases in flight; nothing outlives it (the targets
own their own cleanup). Rate limits: a target error with `rate_limited` is retried after a
backoff of 1 s that doubles, at most 3 times, before the case fails (judge steps retry on
their own, above). Cases run concurrently up to the limit; within a case, scorers run one
after the other so judge calls do not multiply the concurrency. A case that runs out of
`case_timeout` fails with `timeout`.

```rust
/// Result of a run. Serializable to JSON for CI artifacts; not a `v1` wire type yet.
#[non_exhaustive]
pub struct EvalReport {
    pub eval: String,
    /// The variant's name, when the eval has variants.
    pub variant: Option<String>,
    pub cases: Vec<CaseReport>,
    pub scorers: Vec<ScorerSummary>,
    /// Share of cases that passed.
    pub pass_rate: f64,
    pub verdict: Option<EvalVerdict>,
    pub duration_ms: u64,
}
#[non_exhaustive]
pub struct CaseReport {
    pub case: String,
    pub results: Vec<ScoreResult>,
    pub turn_results: Vec<TurnResult>,
    /// The target or a scorer failed: the case did not pass.
    pub error: Option<ErrorBody>,
    pub passed: bool,
}
#[non_exhaustive]
pub struct TurnResult { pub turn: NonZeroUsize, pub result: ScoreResult }
/// How a scorer takes part in the verdict.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScorerRole { Report, Threshold, Gate }
#[non_exhaustive]
pub struct ScorerSummary {
    pub scorer: ScorerName,
    /// Turn, for per-turn scorers (from 1).
    pub turn: Option<NonZeroUsize>,
    pub role: ScorerRole,
    /// Average of the raw (not oriented) scored results, as thresholds read it; `None`
    /// when none was scored.
    pub average: Option<f64>,
    pub scored: usize,
    pub not_scorable: usize,
    pub threshold: Option<ScoreThreshold>,
    /// Whether the gate or threshold held; `None` for a report-only scorer.
    pub passed: Option<bool>,
}

impl EvalReport {
    /// `Ok` when the verdict is `passed`, `scored` or absent (absent means every case ran:
    /// see the rules above); otherwise an `EvalFailure`.
    pub fn check(&self) -> Result<(), EvalFailure>;
    /// The summary table: one line per case, a mark per scorer, averages at the end.
    pub fn summary(&self) -> String;
}

/// A failed eval. Both `Display` and `Debug` print the summary table, so a test that
/// returns `Result<(), Box<dyn std::error::Error>>` and ends with `report.check()?` fails
/// with a readable table (the test harness prints the error with `Debug`).
pub struct EvalFailure { /* the report's summary */ }
impl std::error::Error for EvalFailure {}
```

`check()` returns an error instead of panicking, so library code keeps rule 10, and does
not print, so it keeps the `print_stdout`/`print_stderr` lints. `EvalFailure` is a separate
type rather than `krusta_core::Error` because a failed eval is not an error of the SDK and
has no `ErrorCode`; `krusta_core::Error`'s `Debug` would also escape the table's newlines.

A test:

```rust
#[tokio::test]
async fn support_agent_quality() -> Result<(), Box<dyn std::error::Error>> {
    let report = Eval::builder("support")
        .target(eval::agent(support_agent()?))
        .case(EvalCase::new("refund", "I want a refund for order 42").expected("refund"))
        .gate(checks::called_tool(ToolName::from_static("lookup_order")))
        .threshold(judges::answer_relevancy(judge()?), ScoreThreshold::at_least(ScoreValue::try_from(0.8)?))
        .build()?
        .run()
        .await?;
    report.check()?;
    Ok(())
}
```

The example that runs in CI (#68's exit gate) uses a scripted `ModelProvider` for both the
agent and the judge, so it needs no key and gives the same result on every run. A second
test in the same example, `#[ignore]`d, runs against a real provider when its key is set.

Rule 35: every type above that holds a closure or a trait object (`JudgeConfig`, `Step`,
`JudgePrompt`, `Prepare`, `PipelineScorer`, `PipelineBuilder`, `PipelineReady`,
`AgentTarget`, `FnTarget`, `Eval`, `EvalBuilder`, `EvalFailure`) implements `Debug` by
hand; the rest derive it. Compile-time assertions: `Eval`, `PipelineScorer<P, A>` (for
`Send + Sync` step outputs), `JudgeConfig`, `AgentTarget` and `FnTarget` are
`Send + Sync`; the futures of `Eval::run`, `Eval::run_variants` and `Scorer::score` are
`Send`. `FnTarget` requires `F: 'static` and `Fut: 'static` (its future is boxed by
`async_trait`).

### Crate and features

- `krusta-core`: `score` module (wire types and `Scorer`); `ScorerName` is written by hand
  in `id.rs` like `ToolName` (a `Cow<'static, str>` with `const fn from_static`, sharing
  `is_valid_tool_name`), and re-exported from `score`. No new
  dependency.
- `krusta-evals`: new crate, depends on `krusta-core`, `async-trait`, `futures-util`,
  `schemars`, `serde`, `serde_json`, `tokio` (`rt`, `time`) and `regex` (for `matches`;
  approved, and already in the dependency graph through other crates).
- `krusta`: feature `evals` re-exports `krusta_evals` as `krusta::evals`.
- `krusta-testkit`: `scorer::run_all(scorer, cases)` checks the trait contract for any
  scorer (names, direction, kind, no `invalid_input`, code scorers deterministic and never
  failing, dropping a score is harmless).
- `spec/schemas/`: `Score`, `ScoreResult`, `ScoreInput`, `ScoreTurn`, `ScorerInfo`,
  `ScoreThreshold`, `EvalVerdict`.

## Impact on other RFCs and order of work

- RFC 0010 sketches `ScoreResult { scorer, score, threshold }` for the Dark Factory verify
  stage. It becomes this RFC's `ScoreResult` plus the eval's thresholds; 0010 is Accepted,
  so it changes in its own PR when `verify` gains evals.
- RFC 0015 (export events) carries scores as `ScoreRecord`, which RFC 0017 defines around
  this `Score`.
- RFC 0017 owns persistence: `ScoreRecord` (tenant, id, target trace/span/run or experiment
  item, source, created time), its store, datasets of `ScoreInput`s, experiments.

Order: (1) this RFC; (2) `krusta_core::score` types and the trait, with schemas; (3)
`krusta-evals` with the judge, pipeline and prepare; (4) checks and text scorers (#444);
(5) first judge batch (#64); (6) second batch (#442); (7) the eval harness and an example
that runs in CI (#68); (8) docs on the site.

## Alternatives considered

- **Raw, unbounded scores.** Simpler for scorers, but every gate, threshold and comparison
  would need per-scorer knowledge of the range. Raw values stay in `details`.
- **A `bool`/`f64`/`String` value union.** Matches some backends (Langfuse has numeric,
  boolean and categorical), but averages and gates would have to branch on the type. A
  normalized value plus an optional label covers the three.
- **Scores computed by the judge.** Asking the model for "a score from 0 to 1" gives
  unstable, uncalibrated numbers. Judges give verdicts on small units (statements, claims,
  turns) and code computes the score, so the same verdicts always give the same score.
- **Assertion macros that panic.** Familiar from `assert!`, but they would put `panic!` in
  library code (rule 10). `check()?` gives the same test failure with a readable message.
- **The trait in `krusta-evals`.** Keeps `krusta-core` smaller, but the server would then
  depend on the judge and every built-in scorer to run online scoring.

## Open questions

- Embedding-based similarity (`EmbeddingModel`) as a second `content_similarity` mode.
- `ScoreInput::from_spans` (turns from `chat` and `execute_tool` spans), once RFC 0014
  records message content on spans; until then online scoring builds inputs from stored
  run messages. Inputs from workflow runs wait for workflows (Phase 4).
- Hand-written datasets must give every `Message` an `id` and a `created_at`. A lighter
  input shape (role and text only) for datasets written in JSON by hand may belong in
  RFC 0017.
- A turn that suspends for approval leaves a tool call without a result in the history
  of the next turn; most providers reject that. Today such a case fails on its next turn;
  answering approvals from the case (approve all, deny all) may come later.
- Retrying a rate-limited turn with `.with_thread()` appends the turn's input to the
  thread twice; the retry should reuse the stored input once runs are journaled (RFC 0012).
- `tone_consistency` uses a small built-in word list (English only), splits sentences at
  every period and ignores negation.
- Text comparisons are O(n·m) and have no length cap: long texts run off the runtime
  (`spawn_blocking`) but can still take seconds. A cap, or a cheaper measure for long
  texts, may come with real use.
- `completeness`, `prompt_alignment` and `classifier` read the asks from the first turn's
  input but grade the last answer; multi-turn runs may want every turn's asks.
- `multi_turn` asks for a verdict on every turn, including turns where the assistant only
  called tools and wrote no text.
- Whether `EvalReport` becomes a `v1` wire type when experiments (RFC 0017) store runs.
