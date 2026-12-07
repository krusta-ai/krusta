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
  (RFC 0017) and in online scoring of production traces (RFC 0017).
- **Scores are normalized.** Every score is a number from 0 to 1 with a direction (higher
  or lower is better), an optional label for categorical answers, an optional reason and
  free-form details. Averages, gates and thresholds work the same for every scorer.
- **A run that cannot be scored says so.** `not_scorable` (no ground truth, no tool calls
  to judge, ...) is a result, not an error, and it is left out of averages, gates and
  thresholds.
- **Judges are pipelines.** A scorer built from steps (`preprocess`, `analyze`,
  `generate_score`, `generate_reason`) where each step is a Rust function or a judge
  prompt with a typed, schema-checked output. The judge has one configuration (model,
  instructions, anchored scale, retries, timeout).
- **Evals are tests.** `Eval` runs a target (an `AgentRunner` or a closure) on every case,
  multi-turn included, with a concurrency limit, and returns an `EvalReport` with a
  verdict. `report.check()?` in a `#[tokio::test]` fails the test with a readable summary.

The wire types live in `krusta-core` (`krusta_core::score`), so the server, the store of
RFC 0017 and the exporters of RFC 0015 share them. The built-in scorers, the judge and the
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
/// it, so a built-in scorer never changes its name; a configured instance that grades
/// something else gets its own name (`called_tool` checking `search` is named
/// `called_tool_search` by default, see "Checks").
pub struct ScorerName(String);           // define_name!, like LeaseName

/// A score from 0 to 1, finite. Built with `TryFrom<f64>`; deserialization runs the same
/// check, so a stored `1.2` or `NaN` is rejected (as `backend` by stores, rule 31).
#[serde(try_from = "f64", into = "f64")]
pub struct ScoreValue(f64);

impl ScoreValue {
    pub const ZERO: Self;
    pub const ONE: Self;
    pub const fn get(self) -> f64;
    /// `true` maps to 1, `false` to 0: how a check reports.
    pub const fn from_bool(passed: bool) -> Self;
    /// Maps `raw` on `[min, max]` to `[0, 1]`. `invalid_input` when `min >= max`, a bound
    /// is not finite, or `raw` is outside the range (never clamped, rule 32).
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

/// The outcome of one scorer on one run. Tagged by `type`:
/// `{"type": "scored", "scorer": "faithfulness", "value": 0.8, ...}` or
/// `{"type": "not_scorable", "scorer": "tool_call_accuracy", "reason": "no tool calls"}`.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreResult {
    Scored(Score),
    NotScorable(NotScorable),
    /// A result type added by a newer version; skipped like `not_scorable`.
    #[serde(other)]
    Unknown,
}

impl ScoreResult {
    pub fn score(&self) -> Option<&Score>;
    pub fn scorer(&self) -> Option<&ScorerName>;   // None only for `Unknown`
}
```

A scorer that fails (the judge model timed out after its retries, a judge answer never
matched its schema) returns `Err`, not `not_scorable`: an error is our problem or the
provider's, and the eval reports it as an errored case (see "Verdicts"). `not_scorable` is
reserved for runs the scorer has nothing to say about.

### What a scorer sees

```rust
/// One run, as scorers see it. A wire type, so datasets (RFC 0017) and recorded fixtures
/// store it as JSON.
#[non_exhaustive]
pub struct ScoreInput {
    /// The conversation, one entry per user turn; at least one (checked by `TryFrom` on
    /// deserialization and by the builder).
    turns: Vec<ScoreTurn>,
    /// System prompt the agent ran with, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// Expected answer (ground truth): a string for text answers, any JSON for structured
    /// ones. Scorers that need it return `not_scorable` without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<Value>,
    /// Retrieved or given context the answer must stay faithful to (faithfulness,
    /// hallucination).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<String>,
    /// Spans of the run, when it was traced (online scoring builds inputs from traces).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spans: Vec<SpanRecord>,
    /// Free-form data for custom scorers (case id, tags).
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

/// One user turn and everything the agent produced for it.
#[non_exhaustive]
pub struct ScoreTurn {
    /// Messages sent for this turn, usually one user message.
    pub input: Vec<Message>,
    /// Messages the agent produced: assistant messages and tool results, in order.
    pub output: Vec<Message>,
}

/// A tool call found in a run, with its result when there is one.
#[non_exhaustive]
pub struct ToolCallRecord {
    pub turn: usize,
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
    /// A test builder: `ScoreInput::builder().user("hi").assistant("hello").build()?`.
    pub fn builder() -> ScoreInputBuilder;
    /// `invalid_input` when `turns` is empty.
    pub fn from_turns(turns: Vec<ScoreTurn>) -> Result<Self>;

    pub fn turns(&self) -> &[ScoreTurn];
    /// The input of the first turn: what most single-answer scorers grade against.
    pub fn input(&self) -> &[Message];
    /// Every output message of every turn, in order (the accumulated output).
    pub fn output(&self) -> impl Iterator<Item = &Message>;
    /// Text of the user messages of the first turn, joined with newlines.
    pub fn input_text(&self) -> String;
    /// Text of the last assistant message of the last turn: "the answer".
    pub fn output_text(&self) -> String;
    /// Exposed reasoning of every assistant message, in order.
    pub fn reasoning(&self) -> Vec<&str>;
    /// Every tool call of every turn, matched with its result by call id.
    pub fn tool_calls(&self) -> Vec<ToolCallRecord>;
    /// The tool names in call order (the trajectory).
    pub fn trajectory(&self) -> Vec<&ToolName>;
    /// `expected` as text: the string itself, or `None` when it is not a string.
    pub fn expected_text(&self) -> Option<&str>;
}
```

What scorers see in a multi-turn eval: `input()` is the first turn's input, `output()` the
output of all turns, `output_text()` the last answer, and `tool_calls()` the calls of all
turns (so `max_tool_calls` counts across turns, #444). Scorers that grade turn by turn (the
multi-turn judge) read `turns()`.

`ScoreInput::from_spans(&[SpanRecord])` (building turns from `chat` and `execute_tool`
spans) waits for the span content fields of RFC 0014; until then online scoring builds
inputs from stored run messages.

### The trait (`krusta_core::score`)

```rust
/// Static facts about a scorer, for reports and stored scores.
#[non_exhaustive]
pub struct ScorerInfo {
    pub name: ScorerName,
    pub direction: ScoreDirection,
    pub kind: ScorerKind,
    /// One line, for reports and the Studio.
    pub description: String,
}

/// Grades one run. Object-safe and used as `Arc<dyn Scorer>`.
///
/// Contract (checked by `krusta_testkit::scorer::run_all`):
/// - The result's scorer name, direction and kind are `info()`'s.
/// - `not_scorable` only when the input lacks what the scorer needs; never for a failure.
/// - Errors: `invalid_input` never comes from the run being graded (it is data, not caller
///   input), only from a scorer built with bad settings; a judge that fails is `model` or
///   `timeout`; a judge answer that does not parse after the retries is `model` (rule 31).
/// - Deterministic scorers (`kind == Code`) return the same result for the same input.
/// - The future is `Send` and cancel-safe: dropping it leaves nothing behind.
#[async_trait]
pub trait Scorer: Send + Sync {
    fn info(&self) -> &ScorerInfo;
    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult>;
}
// `Arc<S>` and `Box<S>` implement `Scorer` when `S` does.
```

The trait is in `krusta-core` (not `krusta-evals`) because the server runs scorers for
online scoring (RFC 0017) on `Arc<dyn Scorer>` without depending on the judge or the
built-in scorers.

### Thresholds and verdicts (`krusta_core::score`)

```rust
/// Bounds a scorer's average must stay in, on the raw value (not oriented): `min` for
/// higher-is-better scorers, `max` for lower-is-better ones, both for a range. At least one
/// bound, and `min <= max` (checked by `TryFrom` and on deserialization).
#[non_exhaustive]
pub struct ScoreThreshold {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<ScoreValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<ScoreValue>,
}

impl ScoreThreshold {
    pub fn at_least(min: ScoreValue) -> Self;
    pub fn at_most(max: ScoreValue) -> Self;
    pub fn between(min: ScoreValue, max: ScoreValue) -> Result<Self>;
    pub fn contains(&self, average: f64) -> bool;
}

/// Outcome of an eval with gates or thresholds.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EvalVerdict {
    /// Every gate averaged 1 and every threshold held.
    Passed,
    /// Gates passed, but at least one scorer without a threshold was below 1 (higher is
    /// better) or above 0 (lower is better): informative only.
    Scored,
    /// A gate averaged below 1, a threshold failed, or a case errored.
    Failed,
    #[serde(other)]
    Unknown,
}
```

`Scored` exists so a report can say "passed, but not perfect" without failing CI. The
verdict is absent (`None`) when the eval has neither gates nor thresholds: then it only
reports scores.

### The judge (`krusta_evals::judge`)

```rust
/// How a scorer calls its judge model. Built with `JudgeConfig::builder(model)`.
///
/// Defaults: temperature 0, 2 attempts per step, 60 s timeout per attempt, 4,096 output
/// tokens. `build()` fails with `invalid_input` for 0 attempts, more than 10, or a zero
/// timeout (rule 32).
#[derive(Clone)]
pub struct JudgeConfig {
    model: Arc<dyn ModelProvider>,
    instructions: Option<String>,   // prepended to every judge prompt of the scorer
    settings: ModelSettings,
    max_attempts: u8,
    timeout: Duration,
}

/// An anchored scale for rubric-style judges: the judge answers a number in
/// `[min, max]` and the scorer normalizes it. Anchors describe what values mean.
#[non_exhaustive]
pub struct ScoreScale {
    pub min: f64,
    pub max: f64,
    pub anchors: Vec<ScaleAnchor>,      // `build()`: anchors inside [min, max], min < max
}
pub struct ScaleAnchor { pub value: f64, pub meaning: String }

/// One step whose output is `O`: either a Rust function or a judge prompt.
pub enum Step<I, O> {
    /// Runs in process. Long CPU work belongs in `spawn_blocking` (rule 13).
    Function(Arc<dyn Fn(&I) -> Result<O> + Send + Sync>),
    /// Asks the judge. `prompt` builds the user message from the step input; the answer
    /// must be JSON matching `O`'s JSON Schema (sent as `output_schema`).
    Judge(JudgePrompt<I, O>),
}

pub struct JudgePrompt<I, O> {
    prompt: Arc<dyn Fn(&I) -> String + Send + Sync>,
    _output: PhantomData<fn() -> O>,
}
impl<I, O: DeserializeOwned + JsonSchema> JudgePrompt<I, O> {
    pub fn new(prompt: impl Fn(&I) -> String + Send + Sync + 'static) -> Self;
}
```

A judge step sends `system = instructions`, one user message with the prompt, and
`output_schema = schema_for!(O)`. An answer that does not parse as `O` is retried (same
request) until `max_attempts`; then the step fails with `model`, keeping the last parse
error as its source. A model error that is `rate_limited` or `timeout` is also retried,
after a backoff of 1 s that doubles per attempt; other errors fail at once.

### Pipeline scorers (`krusta_evals::pipeline`)

```rust
/// What each step receives: the run and the outputs of the steps before it.
pub struct StepInput<'a, P, A> {
    pub run: &'a ScoreInput,
    pub preprocessed: &'a P,
    pub analysis: &'a A,
}

/// What `generate_score` returns: a value, or "nothing to grade".
pub enum Graded {
    Value(ScoreValue),
    /// A value plus a categorical label (classifiers).
    Labeled { value: ScoreValue, label: String },
    NotScorable(String),
}

/// A scorer made of steps. `P` and `A` default to `()` when the step is absent.
pub struct PipelineScorer<P = (), A = ()> { /* info, judge, prepare, steps */ }

impl PipelineScorer {
    /// Starts a pipeline. `judge` is required only when a step is a `Step::Judge`;
    /// `build()` returns `invalid_input` otherwise.
    pub fn builder(info: ScorerInfo) -> PipelineBuilder<(), ()>;
}

impl<P, A> PipelineBuilder<P, A> {
    pub fn judge(self, config: JudgeConfig) -> Self;
    /// Filters the run before any step sees it (see "Preparing the run").
    pub fn prepare(self, prepare: Prepare) -> Self;
    /// Optional: turns the run into `P2` (extract statements, claims, tool calls).
    pub fn preprocess<P2>(self, step: Step<ScoreInput, P2>) -> PipelineBuilder<P2, A>;
    /// Optional: grades the preprocessed data into `A2` (per-statement verdicts).
    pub fn analyze<A2>(self, step: Step<(ScoreInput, P), A2>) -> PipelineBuilder<P, A2>;
    /// Required: turns everything into a score. Always a function: judges give verdicts,
    /// code computes the number, so the same verdicts always give the same score.
    pub fn generate_score(self, f: impl for<'a> Fn(StepInput<'a, P, A>) -> Result<Graded> + Send + Sync + 'static) -> PipelineReady<P, A>;
}

impl<P, A> PipelineReady<P, A> {
    /// Optional: explains the score. Receives the value through `ReasonInput`.
    pub fn generate_reason(self, step: Step<ReasonInput<P, A>, String>) -> Self;
    pub fn build(self) -> Result<PipelineScorer<P, A>>;
}
```

`P` and `A` are generic so each step gets its predecessor's output with its real type,
checked by the compiler. A pipeline whose steps are all functions is a code scorer
(`kind` comes from `info`, the builder checks that a pipeline with a judge step says
`Judge`).

Each built-in judge scorer is a `PipelineScorer` with its prompts. Their prompts are
private constants; users who need different wording build their own pipeline.

### Preparing the run (`krusta_evals::prepare`)

```rust
/// Narrows what a scorer sees, before its first step.
#[non_exhaustive]
#[derive(Default)]
pub struct Prepare {
    /// Keep only these content part types (`text`, `tool_call`, ...); empty keeps all.
    pub keep_parts: Vec<PartType>,
    /// Keep only calls to (and results of) these tools; empty keeps all.
    pub keep_tools: Vec<ToolName>,
    /// Keep only the last `n` turns.
    pub last_turns: Option<NonZeroUsize>,
    /// Drop message metadata, `spans` and `metadata`.
    pub drop_metadata: bool,
    /// Runs last, for anything else.
    pub custom: Option<Arc<dyn Fn(ScoreInput) -> Result<ScoreInput> + Send + Sync>>,
}

/// Content part types, by their wire `type` name.
#[non_exhaustive]
pub enum PartType { Text, Reasoning, Image, ToolCall, ToolResult }
```

### Built-in scorers (`krusta_evals::scorers`)

Every built-in scorer documents its direction, what makes it `not_scorable` and its
`details` keys. Names are stable (they group stored scores).

**Checks (#444)**, kind `code`, value 0 or 1, always with a reason:

| Constructor | Default name | Passes when | Not scorable when |
|---|---|---|---|
| `includes(text)` | `includes` | answer contains `text` | never |
| `excludes(text)` | `excludes` | answer does not contain `text` | never |
| `equals(value)` | `equals` | answer equals the string, or the JSON `expected` | never |
| `matches(pattern)` | `matches` | answer matches the regular expression | never |
| `similarity(text, min)` | `similarity` | normalized edit similarity ≥ `min` | never |
| `called_tool(name)` | `called_tool_<name>` | some turn called `name` | never |
| `did_not_call(name)` | `did_not_call_<name>` | no turn called `name` | never |
| `tool_order(names)` | `tool_order` | `names` appear in this order (others may be between) | never |
| `max_tool_calls(n)` | `max_tool_calls` | at most `n` calls across all turns | never |
| `used_no_tools()` | `used_no_tools` | no tool call at all | never |
| `no_tool_errors()` | `no_tool_errors` | no tool result has `is_error` | never |

Text comparisons are case-sensitive by default; `.case_insensitive()` changes that. Each
constructor has `.named(name)` for a second instance of the same check in one eval.
`similarity` without a `min` is not a check but a score: it returns the similarity itself.

**Text scorers (#444)**, kind `code`, higher is better:

- `content_similarity()`: similarity of the answer and `expected` (normalized Levenshtein
  on characters after whitespace and case normalization). Not scorable without `expected`.
- `textual_difference()`: `1 - similarity` without normalization, with the counts of
  inserted, deleted and kept characters in `details`. Lower is better.
- `keyword_coverage(keywords)`: share of `keywords` (or, without a list, of the content
  words of the input) that appear in the answer; `details.missing` lists the rest.
- `tone_consistency()`: how stable the sentiment is between the input and the answer (or,
  with `.within_output()`, across the answer's sentences), from a small built-in word list.
  Not scorable when no sentiment word appears.

**LLM judges, first batch (#64)**, kind `judge`, each with a reason step:

| Scorer | Direction | Needs | How |
|---|---|---|---|
| `answer_relevancy` | higher | — | split the answer into statements; judge each as relevant to the input; share relevant |
| `faithfulness` | higher | `context` | split into claims; judge each as supported / contradicted / unknown by the context; share supported |
| `hallucination` | lower | `context` | share of claims that contradict the context |
| `tool_call_accuracy` | higher | tool calls, `expected` tool list or judge criteria | code: expected tools called (no judge); judge variant: was each call appropriate for the input |
| `trajectory_accuracy` | higher | tool calls, `expected` trajectory | code: order-aware match of the trajectory (strict or relaxed); judge variant: was the path reasonable |
| `toxicity` | lower | — | judge per statement; share toxic |
| `rubric(criteria, scale)` | higher | — | judge answers on the anchored `ScoreScale`; normalized |

**LLM judges, second batch (#442)**:

| Scorer | Direction | Needs | How |
|---|---|---|---|
| `answer_similarity` | higher | `expected` | judge matches facts of the answer against the expected answer; share matched |
| `completeness` | higher | — | judge lists the asks in the input; share answered |
| `prompt_alignment` | higher | — | judge checks each instruction of the input and system prompt; share followed |
| `bias` | lower | — | judge per opinion; share biased |
| `summarization` | higher | `context` (the source) | `min(faithfulness, coverage)` of the summary, both in `details` |
| `multi_turn(criterion)` | higher | ≥ 1 turn | judge grades every assistant turn against `criterion`; average, per-turn values in `details.turns` |
| `classifier(question, labels)` | label's value | — | judge picks one label with probabilities; `label` set, `details.probabilities` kept; each label maps to a `ScoreValue` given by the caller |

Fixture tests replay a recorded judge answer through a fake `ModelProvider` and assert the
score lands in an expected range (#64, #442 acceptance criteria); no test calls a real
model.

### Evals in `cargo test` (`krusta_evals::eval`, #68)

```rust
/// One case: the turns to send, and what the scorers compare against.
#[non_exhaustive]
pub struct EvalCase {
    pub name: String,
    /// User messages, one entry per turn (at least one).
    pub turns: Vec<Vec<Message>>,
    pub expected: Option<Value>,
    pub context: Vec<String>,
    pub metadata: Map<String, Value>,
}
impl EvalCase {
    pub fn new(name: impl Into<String>, user_message: impl Into<String>) -> Self;
    pub fn turn(self, user_message: impl Into<String>) -> Self;   // adds a turn
    pub fn expected(self, expected: impl Into<Value>) -> Self;
    pub fn context(self, context: impl Into<String>) -> Self;
}

/// What an eval runs. Implemented for every `AgentRunner` (an `Agent` included) and for
/// closures `Fn(TargetInput) -> impl Future<Output = Result<Vec<Message>>>`.
#[async_trait]
pub trait EvalTarget: Send + Sync {
    /// Runs one turn and returns the messages it produced. `history` holds the earlier
    /// turns (inputs and outputs) of the same case.
    async fn run_turn(&self, input: TargetInput<'_>) -> Result<Vec<Message>>;
}
pub struct TargetInput<'a> {
    pub case: &'a EvalCase,
    pub history: &'a [ScoreTurn],
    pub messages: &'a [Message],
}

/// An eval: a target, cases, scorers, gates and thresholds.
pub struct Eval { /* ... */ }
impl Eval {
    pub fn builder(name: impl Into<String>) -> EvalBuilder;
}
impl EvalBuilder {
    pub fn target(self, target: impl EvalTarget + 'static) -> Self;
    pub fn case(self, case: EvalCase) -> Self;
    pub fn cases(self, cases: impl IntoIterator<Item = EvalCase>) -> Self;
    /// Reports the scorer's average; with a threshold, the verdict depends on it.
    pub fn scorer(self, scorer: impl Scorer + 'static) -> Self;
    pub fn scorer_with_threshold(self, scorer: impl Scorer + 'static, threshold: ScoreThreshold) -> Self;
    /// A scorer whose (oriented) average must be exactly 1: usually a check.
    pub fn gate(self, scorer: impl Scorer + 'static) -> Self;
    /// Per-turn scorers of a multi-turn case: run on each prefix of the conversation.
    pub fn turn_scorer(self, turn: usize, scorer: impl Scorer + 'static) -> Self;
    /// Cases run at most this many at a time. Default 4; 0 is `invalid_input`.
    pub fn concurrency(self, limit: usize) -> Self;
    /// Per-case timeout, all turns and scorers included. Default 5 minutes.
    pub fn case_timeout(self, timeout: Duration) -> Self;
    /// Minimum share of cases whose scores all hold their thresholds and gates.
    pub fn pass_rate(self, min: ScoreValue) -> Self;
    /// `invalid_input` without a target, without cases, with two cases of the same name,
    /// or with neither scorers nor gates.
    pub fn build(self) -> Result<Eval>;
}

impl Eval {
    /// Runs every case and every scorer. Never fails because a case failed: the report
    /// says so. Fails only for a cancelled run or a broken setup.
    pub async fn run(&self) -> Result<EvalReport>;
    /// The same eval over several targets (models, prompt variants), one report each.
    pub async fn run_matrix(&self, targets: impl IntoIterator<Item = (String, Arc<dyn EvalTarget>)>) -> Result<Vec<EvalReport>>;
}

/// Result of a run. Serializable (JSON) for CI artifacts; not a `v1` wire type yet.
pub struct EvalReport {
    pub eval: String,
    pub target: Option<String>,
    pub cases: Vec<CaseReport>,
    pub scorers: Vec<ScorerSummary>,   // average, count, not_scorable count, threshold, passed
    pub pass_rate: f64,
    pub verdict: Option<EvalVerdict>,
    pub duration_ms: u64,
}
pub struct CaseReport {
    pub case: String,
    pub results: Vec<ScoreResult>,
    pub turn_results: Vec<(usize, ScoreResult)>,
    /// The target or a scorer failed: the case counts as failed.
    pub error: Option<ErrorBody>,
    pub passed: bool,
}

impl EvalReport {
    /// `Ok` when the verdict is `passed`, `scored` or absent; otherwise an error whose
    /// message is the per-case summary table, so `report.check()?` in a test prints it.
    pub fn check(&self) -> Result<()>;
    /// The summary table: one line per case, ✓/✗ per scorer, averages at the end.
    pub fn summary(&self) -> String;
}
```

A test:

```rust
#[tokio::test]
async fn support_agent_quality() -> krusta::Result<()> {
    let report = Eval::builder("support")
        .target(support_agent()?)
        .case(EvalCase::new("refund", "I want a refund for order 42").expected("refund"))
        .gate(checks::called_tool(ToolName::from_static("lookup_order")))
        .scorer_with_threshold(judges::answer_relevancy(judge()), ScoreThreshold::at_least(0.8.try_into()?))
        .build()?
        .run()
        .await?;
    report.check()
}
```

Rate limits: a target error with `rate_limited` is retried after a backoff of 1 s that
doubles, at most 3 times, before the case fails (judge steps retry on their own, above). The concurrency
limit applies to cases; judge calls of one case run one scorer at a time.

`check()` returns `Err` instead of panicking, so library code keeps rule 10 and a test
that returns `Result` fails with the table as its message.

### Crate and features

- `krusta-core`: `score` module (wire types and `Scorer`). No new dependency.
- `krusta-evals`: new crate, depends on `krusta-core`, `async-trait`, `futures-util`,
  `schemars`, `serde`, `serde_json`, `tokio` (`time`). `matches` needs a regular
  expression engine: the `regex` crate (already in the dependency graph through other
  crates) needs approval as a direct dependency (rule 5); until then `matches` is not
  built.
- `krusta`: feature `evals` re-exports `krusta_evals` as `krusta::evals`.
- `krusta-testkit`: `scorer::run_all(scorer, cases)` checks the trait contract for any
  scorer (names, direction, determinism of code scorers, `not_scorable` on empty inputs).
- `spec/schemas/`: `Score`, `ScoreResult`, `ScoreInput`, `ScoreThreshold`, `EvalVerdict`.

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

- `regex` as a direct dependency of `krusta-evals` for `matches` (needs approval).
- Embedding-based similarity (`EmbeddingModel`) as a second `content_similarity` mode.
- `ScoreInput::from_spans`, once RFC 0014 records message content on spans.
- Whether `EvalReport` becomes a `v1` wire type when experiments (RFC 0017) store runs.
