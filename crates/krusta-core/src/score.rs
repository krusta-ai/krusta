//! Scores and scorers (RFC 0016).
//!
//! A [`Scorer`] grades one agent run, described by a [`ScoreInput`], and returns a
//! [`ScoreResult`]: a [`Score`] from 0 to 1 with a direction and a reason, or
//! [`NotScorable`] when the run lacks what the scorer needs. The same types serve evals in
//! `cargo test` (`krusta-evals`), experiments and online scoring (RFC 0017), and the
//! exporters of observability events (RFC 0015).
//!
//! Every score is normalized to `[0, 1]`, so averages, gates and thresholds work the same
//! for every scorer. A judge that answers on a 1 to 5 scale keeps its raw value in
//! [`Score::details`]; a categorical answer (a classifier's label) goes in
//! [`Score::label`].
//!
//! ```
//! use krusta_core::message::Message;
//! use krusta_core::score::{ScoreDirection, ScoreInput, ScoreValue, ScorerInfo, ScorerKind};
//! use krusta_core::id::ScorerName;
//!
//! let input = ScoreInput::new(vec![Message::user("Hi")], vec![Message::assistant("Hello!")]);
//! assert_eq!(input.output_text(), "Hello!");
//!
//! let info = ScorerInfo::new(
//!     ScorerName::from_static("greets"),
//!     ScoreDirection::HigherIsBetter,
//!     ScorerKind::Code,
//!     "The answer greets the user.",
//! );
//! let score = info.score(ScoreValue::from_bool(input.output_text().starts_with("Hello")));
//! assert_eq!(score.value, ScoreValue::ONE);
//! ```

use std::borrow::Cow;
use std::collections::VecDeque;
use std::num::NonZeroUsize;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
pub use crate::id::ScorerName;
use crate::id::{ToolCallId, ToolName};
use crate::message::{ContentPart, Message, Role};
use crate::trace::SpanRecord;

/// A score from 0 to 1, finite. Built with `TryFrom<f64>`; deserialization runs the same
/// check, so a stored `1.2` or `NaN` is rejected.
///
/// ```
/// use krusta_core::score::ScoreValue;
///
/// assert_eq!(ScoreValue::try_from(0.25)?.get(), 0.25);
/// assert!(ScoreValue::try_from(1.5).is_err());
/// assert!(ScoreValue::try_from(f64::NAN).is_err());
/// assert_eq!(ScoreValue::normalize(4.0, 1.0, 5.0)?.get(), 0.75);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct ScoreValue(f64);

impl ScoreValue {
    /// The lowest score.
    pub const ZERO: Self = Self(0.0);
    /// The highest score.
    pub const ONE: Self = Self(1.0);

    /// The value as a number.
    pub const fn get(self) -> f64 {
        self.0
    }

    /// `true` maps to 1, `false` to 0: how a check reports.
    pub const fn from_bool(passed: bool) -> Self {
        if passed { Self::ONE } else { Self::ZERO }
    }

    /// Maps `raw` on `[min, max]` to `[0, 1]`.
    ///
    /// Fails with `invalid_input` when `min >= max`, a bound is not finite, or `raw` is
    /// outside the range: it is never clamped. A scorer that normalizes a judge's number
    /// checks the range in its judge step, so a bad number is retried and ends as `model`.
    pub fn normalize(raw: f64, min: f64, max: f64) -> Result<Self> {
        if !(min.is_finite() && max.is_finite()) || min >= max {
            return Err(Error::invalid_input(format!(
                "a score range needs finite bounds with min < max, got [{min}, {max}]"
            )));
        }
        if !raw.is_finite() || raw < min || raw > max {
            return Err(Error::invalid_input(format!(
                "score {raw} is outside its range [{min}, {max}]"
            )));
        }
        Self::try_from((raw - min) / (max - min))
    }
}

impl TryFrom<f64> for ScoreValue {
    type Error = Error;
    fn try_from(value: f64) -> Result<Self> {
        if value.is_finite() && (0.0..=1.0).contains(&value) {
            // `+ 0.0` turns `-0.0` into `0.0`, so a score is stored one way.
            Ok(Self(value + 0.0))
        } else {
            Err(Error::invalid_input(format!(
                "a score must be a finite number from 0 to 1, got {value}"
            )))
        }
    }
}

impl From<ScoreValue> for f64 {
    fn from(value: ScoreValue) -> f64 {
        value.0
    }
}

impl JsonSchema for ScoreValue {
    fn schema_name() -> Cow<'static, str> {
        "ScoreValue".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "number",
            "minimum": 0,
            "maximum": 1,
            "description": "A score from 0 to 1."
        })
    }
}

/// Which way is better. Hallucination, toxicity and bias are `lower_is_better`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreDirection {
    /// 1 is the best score.
    HigherIsBetter,
    /// 0 is the best score.
    LowerIsBetter,
    /// A direction added by a newer version; read as `higher_is_better`.
    #[serde(other)]
    Unknown,
}

/// Who produced a score: code (checks, text metrics), an LLM judge, or a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScorerKind {
    /// Deterministic code.
    Code,
    /// A language model acting as a judge.
    Judge,
    /// A person (feedback, annotation queues).
    Human,
    /// A kind added by a newer version.
    #[serde(other)]
    Unknown,
}

/// What a scorer says about one run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct Score {
    /// The scorer that produced it.
    pub scorer: ScorerName,
    /// The score, from 0 to 1.
    pub value: ScoreValue,
    /// Which way is better.
    pub direction: ScoreDirection,
    /// Who produced it.
    pub kind: ScorerKind,
    /// The categorical answer behind `value`, such as `positive`, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Why, in a sentence or two.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Scorer-specific data (raw judge value, per-statement verdicts, probabilities).
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub details: Map<String, Value>,
}

impl Score {
    /// A score without label, reason or details.
    pub fn new(
        scorer: ScorerName,
        value: ScoreValue,
        direction: ScoreDirection,
        kind: ScorerKind,
    ) -> Self {
        Self {
            scorer,
            value,
            direction,
            kind,
            label: None,
            reason: None,
            details: Map::new(),
        }
    }

    /// Sets the reason.
    #[must_use]
    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    /// Sets the categorical label.
    #[must_use]
    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Adds one entry to `details`.
    #[must_use]
    pub fn with_detail(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.details.insert(key.into(), value.into());
        self
    }

    /// The value oriented so that higher is better: `1 - value` for `lower_is_better`.
    /// `unknown` is read as `higher_is_better`.
    ///
    /// ```
    /// use krusta_core::id::ScorerName;
    /// use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
    ///
    /// let toxic = Score::new(
    ///     ScorerName::from_static("toxicity"),
    ///     ScoreValue::try_from(0.25)?,
    ///     ScoreDirection::LowerIsBetter,
    ///     ScorerKind::Judge,
    /// );
    /// assert_eq!(toxic.oriented(), 0.75);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn oriented(&self) -> f64 {
        match self.direction {
            ScoreDirection::LowerIsBetter => 1.0 - self.value.get(),
            ScoreDirection::HigherIsBetter | ScoreDirection::Unknown => self.value.get(),
        }
    }
}

/// Why a run was not scored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct NotScorable {
    /// The scorer.
    pub scorer: ScorerName,
    /// What the run lacks, such as `no expected answer`.
    pub reason: String,
}

impl NotScorable {
    /// A `not_scorable` outcome.
    pub fn new(scorer: ScorerName, reason: impl Into<String>) -> Self {
        Self {
            scorer,
            reason: reason.into(),
        }
    }
}

/// The outcome of one scorer on one run, tagged by `type`: `scored` or `not_scorable`.
///
/// A scorer that fails returns `Err` instead: `not_scorable` is only for runs the scorer
/// has nothing to say about, and is left out of averages, gates and thresholds.
///
/// ```
/// use krusta_core::id::ScorerName;
/// use krusta_core::score::ScoreResult;
///
/// let result = ScoreResult::not_scorable(ScorerName::from_static("faithfulness"), "no context");
/// let json = serde_json::to_value(&result)?;
/// assert_eq!(json["type"], "not_scorable");
/// assert_eq!(serde_json::from_value::<ScoreResult>(json)?, result);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreResult {
    /// The run was graded.
    Scored(Score),
    /// The run lacks what the scorer needs.
    NotScorable(NotScorable),
    /// A result type added by a newer version. Its content was lost when this version
    /// parsed it: reports skip it like `not_scorable`, and stores never persist it.
    #[serde(other)]
    Unknown,
}

impl ScoreResult {
    /// A `not_scorable` result.
    pub fn not_scorable(scorer: ScorerName, reason: impl Into<String>) -> Self {
        Self::NotScorable(NotScorable::new(scorer, reason))
    }

    /// The score, when the run was graded.
    pub fn score(&self) -> Option<&Score> {
        match self {
            Self::Scored(score) => Some(score),
            Self::NotScorable(_) | Self::Unknown => None,
        }
    }

    /// The scorer that produced the result; `None` only for [`Unknown`](Self::Unknown).
    pub fn scorer(&self) -> Option<&ScorerName> {
        match self {
            Self::Scored(score) => Some(&score.scorer),
            Self::NotScorable(not_scorable) => Some(&not_scorable.scorer),
            Self::Unknown => None,
        }
    }

    /// The result with what may quote the graded output taken out, for an experiment
    /// that keeps scores only (`Persistence::ScoresOnly`): a score keeps its value and
    /// label but loses its `reason` and `details`, and a `not_scorable` reason reads
    /// "redacted".
    ///
    /// ```
    /// use krusta_core::id::ScorerName;
    /// use krusta_core::score::ScoreResult;
    ///
    /// let judge = ScorerName::from_static("faithfulness");
    /// let result = ScoreResult::not_scorable(judge.clone(), "the answer says: ...");
    /// assert_eq!(result.redacted(), ScoreResult::not_scorable(judge, "redacted"));
    /// ```
    #[must_use]
    pub fn redacted(self) -> Self {
        match self {
            Self::Scored(mut score) => {
                score.reason = None;
                score.details = Map::new();
                Self::Scored(score)
            }
            Self::NotScorable(mut not_scorable) => {
                "redacted".clone_into(&mut not_scorable.reason);
                Self::NotScorable(not_scorable)
            }
            Self::Unknown => Self::Unknown,
        }
    }
}

impl From<Score> for ScoreResult {
    fn from(score: Score) -> Self {
        Self::Scored(score)
    }
}

/// One user turn and everything the agent produced for it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ScoreTurn {
    /// Messages sent for this turn, usually one user message.
    pub input: Vec<Message>,
    /// Messages the agent produced: assistant messages and tool results, in order.
    pub output: Vec<Message>,
}

impl ScoreTurn {
    /// A turn.
    pub fn new(input: Vec<Message>, output: Vec<Message>) -> Self {
        Self { input, output }
    }
}

/// One run, as scorers see it.
///
/// In a multi-turn run, [`input`](Self::input) is the first turn's input,
/// [`output`](Self::output) the output of every turn, [`output_text`](Self::output_text)
/// the last answer, and [`tool_calls`](Self::tool_calls) the calls of every turn. Scorers
/// that grade turn by turn read [`turns`](Self::turns).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "RawScoreInput")]
#[non_exhaustive]
pub struct ScoreInput {
    /// The conversation, one entry per user turn; never empty.
    turns: Vec<ScoreTurn>,
    /// System prompt the agent ran with, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// The expected answer (ground truth): a string for text answers, any JSON for
    /// structured ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<Value>,
    /// Context the answer must stay faithful to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<String>,
    /// Spans of the run, when it was traced.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spans: Vec<SpanRecord>,
    /// Free-form data for custom scorers.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

/// The wire shape of [`ScoreInput`], before the check that `turns` is not empty. Its
/// JSON Schema is the one published for `ScoreInput`.
#[derive(Deserialize, JsonSchema)]
#[schemars(rename = "ScoreInput")]
struct RawScoreInput {
    /// The conversation, one entry per user turn; at least one.
    #[schemars(length(min = 1))]
    turns: Vec<ScoreTurn>,
    /// System prompt the agent ran with, if known.
    #[serde(default)]
    system: Option<String>,
    /// The expected answer (ground truth): a string for text answers, any JSON for
    /// structured ones.
    #[serde(default)]
    expected: Option<Value>,
    /// Context the answer must stay faithful to.
    #[serde(default)]
    context: Vec<String>,
    /// Spans of the run, when it was traced.
    #[serde(default)]
    spans: Vec<SpanRecord>,
    /// Free-form data for custom scorers.
    #[serde(default)]
    metadata: Map<String, Value>,
}

impl TryFrom<RawScoreInput> for ScoreInput {
    type Error = Error;
    fn try_from(raw: RawScoreInput) -> Result<Self> {
        let mut input = Self::from_turns(raw.turns)?;
        input.system = raw.system;
        input.expected = raw.expected;
        input.context = raw.context;
        input.spans = raw.spans;
        input.metadata = raw.metadata;
        Ok(input)
    }
}

/// A tool call found in a run, with its result when there is one.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ToolCallRecord {
    /// Number of the turn, from 1.
    pub turn: NonZeroUsize,
    /// Call id.
    pub call_id: ToolCallId,
    /// Tool name.
    pub name: ToolName,
    /// Arguments.
    pub arguments: Value,
    /// `None` when the run ended before the tool answered.
    pub output: Option<Value>,
    /// Whether the tool failed.
    pub is_error: bool,
}

impl ScoreInput {
    /// A one-turn input: `input` messages and the agent's `output`.
    pub fn new(input: Vec<Message>, output: Vec<Message>) -> Self {
        Self::with_turns(vec![ScoreTurn::new(input, output)])
    }

    /// An input of several turns. Fails with `invalid_input` when `turns` is empty.
    pub fn from_turns(turns: Vec<ScoreTurn>) -> Result<Self> {
        if turns.is_empty() {
            return Err(Error::invalid_input(
                "a score input needs at least one turn",
            ));
        }
        Ok(Self::with_turns(turns))
    }

    /// Builds an input; `turns` must not be empty.
    fn with_turns(turns: Vec<ScoreTurn>) -> Self {
        Self {
            turns,
            system: None,
            expected: None,
            context: Vec::new(),
            spans: Vec::new(),
            metadata: Map::new(),
        }
    }

    /// A builder for tests: messages are added to the current turn.
    ///
    /// ```
    /// use krusta_core::id::ToolName;
    /// use krusta_core::score::ScoreInput;
    ///
    /// let input = ScoreInput::builder()
    ///     .user("Weather in Recife?")
    ///     .tool_call(ToolName::from_static("weather"), serde_json::json!({"city": "Recife"}))
    ///     .tool_result(serde_json::json!({"celsius": 30}))
    ///     .assistant("30 °C.")
    ///     .next_turn()
    ///     .user("Thanks!")
    ///     .assistant("You're welcome.")
    ///     .expected("30 °C.")
    ///     .build()?;
    /// assert_eq!(input.turns().len(), 2);
    /// assert_eq!(input.trajectory()[0].as_str(), "weather");
    /// assert_eq!(input.output_text(), "You're welcome.");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn builder() -> ScoreInputBuilder {
        ScoreInputBuilder::default()
    }

    /// Sets the expected answer.
    #[must_use]
    pub fn with_expected(mut self, expected: impl Into<Value>) -> Self {
        self.expected = Some(expected.into());
        self
    }

    /// Sets the context.
    #[must_use]
    pub fn with_context(mut self, context: Vec<String>) -> Self {
        self.context = context;
        self
    }

    /// Sets the system prompt.
    #[must_use]
    pub fn with_system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }

    /// The turns, never empty.
    pub fn turns(&self) -> &[ScoreTurn] {
        &self.turns
    }

    /// Replaces the turns, keeping everything else, and returns the old ones (code that
    /// narrows a run before a scorer sees it, without cloning it). Fails with
    /// `invalid_input` when `turns` is empty; then nothing changes.
    pub fn set_turns(&mut self, turns: Vec<ScoreTurn>) -> Result<Vec<ScoreTurn>> {
        if turns.is_empty() {
            return Err(Error::invalid_input(
                "a score input needs at least one turn",
            ));
        }
        Ok(std::mem::replace(&mut self.turns, turns))
    }

    /// The input of the first turn.
    pub fn input(&self) -> &[Message] {
        self.turns.first().map_or(&[], |turn| &turn.input)
    }

    /// Every output message of every turn, in order.
    pub fn output(&self) -> impl Iterator<Item = &Message> {
        self.turns.iter().flat_map(|turn| &turn.output)
    }

    /// User messages of every turn, in order.
    pub fn user_messages(&self) -> impl Iterator<Item = &Message> {
        self.turns
            .iter()
            .flat_map(|turn| &turn.input)
            .filter(|message| message.role == Role::User)
    }

    /// Assistant messages of every turn, in order.
    pub fn assistant_messages(&self) -> impl Iterator<Item = &Message> {
        self.output()
            .filter(|message| message.role == Role::Assistant)
    }

    /// Text of the user messages of the first turn, joined with newlines.
    pub fn input_text(&self) -> String {
        self.input()
            .iter()
            .filter(|message| message.role == Role::User)
            .map(Message::text)
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Text of the last assistant message of the last turn that has text: "the answer".
    /// Empty when the agent wrote no text.
    pub fn output_text(&self) -> String {
        self.turns
            .last()
            .and_then(|turn| {
                turn.output
                    .iter()
                    .rev()
                    .filter(|message| message.role == Role::Assistant)
                    .map(Message::text)
                    .find(|text| !text.is_empty())
            })
            .unwrap_or_default()
    }

    /// Exposed reasoning of every assistant message, in order.
    pub fn reasoning(&self) -> Vec<&str> {
        self.assistant_messages()
            .flat_map(|message| &message.content)
            .filter_map(|part| match part {
                ContentPart::Reasoning { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Every tool call of every turn, matched with its result by call id. Results are read
    /// from the turns' outputs, where runs put them; a result with an id used twice answers
    /// the latest unanswered call with that id.
    pub fn tool_calls(&self) -> Vec<ToolCallRecord> {
        let mut calls: Vec<ToolCallRecord> = Vec::new();
        for (index, turn) in self.turns.iter().enumerate() {
            let number = NonZeroUsize::MIN.saturating_add(index);
            for part in turn.output.iter().flat_map(|message| &message.content) {
                match part {
                    ContentPart::ToolCall {
                        call_id,
                        name,
                        arguments,
                    } => calls.push(ToolCallRecord {
                        turn: number,
                        call_id: call_id.clone(),
                        name: name.clone(),
                        arguments: arguments.clone(),
                        output: None,
                        is_error: false,
                    }),
                    ContentPart::ToolResult {
                        call_id,
                        output,
                        is_error,
                    } => {
                        if let Some(call) = calls
                            .iter_mut()
                            .rev()
                            .find(|call| &call.call_id == call_id && call.output.is_none())
                        {
                            call.output = Some(output.clone());
                            call.is_error = *is_error;
                        }
                    }
                    _ => {}
                }
            }
        }
        calls
    }

    /// The tool names in call order (the trajectory).
    pub fn trajectory(&self) -> Vec<&ToolName> {
        self.output()
            .flat_map(|message| &message.content)
            .filter_map(|part| match part {
                ContentPart::ToolCall { name, .. } => Some(name),
                _ => None,
            })
            .collect()
    }

    /// `expected` as text: the string itself, or `None` when it is absent or not a string.
    pub fn expected_text(&self) -> Option<&str> {
        self.expected.as_ref().and_then(Value::as_str)
    }

    /// The same run cut after its first `n` turns, for per-turn scorers. `None` when `n` is
    /// more than the number of turns.
    #[must_use]
    pub fn first_turns(&self, n: NonZeroUsize) -> Option<Self> {
        let turns = self.turns.get(..n.get())?.to_vec();
        Some(Self {
            turns,
            ..self.clone_without_turns()
        })
    }

    /// Everything but the turns.
    fn clone_without_turns(&self) -> Self {
        Self {
            turns: Vec::new(),
            system: self.system.clone(),
            expected: self.expected.clone(),
            context: self.context.clone(),
            spans: self.spans.clone(),
            metadata: self.metadata.clone(),
        }
    }
}

/// Builds a [`ScoreInput`] message by message; see [`ScoreInput::builder`].
#[derive(Debug, Default)]
pub struct ScoreInputBuilder {
    turns: Vec<ScoreTurn>,
    system: Option<String>,
    expected: Option<Value>,
    context: Vec<String>,
    pending_calls: VecDeque<ToolCallId>,
    /// A result added without a pending call: `build()` reports it.
    unmatched_result: bool,
}

impl ScoreInputBuilder {
    fn current(&mut self) -> &mut ScoreTurn {
        if self.turns.is_empty() {
            self.turns.push(ScoreTurn::new(Vec::new(), Vec::new()));
        }
        // Not empty: a turn was pushed above if there was none.
        let last = self.turns.len() - 1;
        &mut self.turns[last]
    }

    /// Adds a user message to the current turn's input.
    #[must_use]
    pub fn user(mut self, text: impl Into<String>) -> Self {
        self.current().input.push(Message::user(text));
        self
    }

    /// Adds an assistant message to the current turn's output.
    #[must_use]
    pub fn assistant(mut self, text: impl Into<String>) -> Self {
        self.current().output.push(Message::assistant(text));
        self
    }

    /// Adds any message to the current turn's output.
    #[must_use]
    pub fn output_message(mut self, message: Message) -> Self {
        self.current().output.push(message);
        self
    }

    /// Adds an assistant message with one tool call, with a generated call id.
    #[must_use]
    pub fn tool_call(mut self, name: ToolName, arguments: Value) -> Self {
        let call_id = ToolCallId::generate();
        self.pending_calls.push_back(call_id.clone());
        let message = Message::new(
            Role::Assistant,
            vec![ContentPart::ToolCall {
                call_id,
                name,
                arguments,
            }],
        );
        self.current().output.push(message);
        self
    }

    /// Answers the oldest unanswered call of [`tool_call`](Self::tool_call).
    /// [`build`](Self::build) fails when no call was waiting for it.
    #[must_use]
    pub fn tool_result(self, output: Value) -> Self {
        self.tool_result_with(output, false)
    }

    /// Like [`tool_result`](Self::tool_result), for a tool that failed.
    #[must_use]
    pub fn tool_error(self, output: Value) -> Self {
        self.tool_result_with(output, true)
    }

    fn tool_result_with(mut self, output: Value, is_error: bool) -> Self {
        let Some(call_id) = self.pending_calls.pop_front() else {
            self.unmatched_result = true;
            return self;
        };
        let message = Message::new(
            Role::Tool,
            vec![ContentPart::ToolResult {
                call_id,
                output,
                is_error,
            }],
        );
        self.current().output.push(message);
        self
    }

    /// Starts the next turn.
    #[must_use]
    pub fn next_turn(mut self) -> Self {
        self.turns.push(ScoreTurn::new(Vec::new(), Vec::new()));
        self
    }

    /// Sets the expected answer.
    #[must_use]
    pub fn expected(mut self, expected: impl Into<Value>) -> Self {
        self.expected = Some(expected.into());
        self
    }

    /// Adds one context passage.
    #[must_use]
    pub fn context(mut self, context: impl Into<String>) -> Self {
        self.context.push(context.into());
        self
    }

    /// Sets the system prompt.
    #[must_use]
    pub fn system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }

    /// The input. Fails with `invalid_input` when nothing was added, or when a tool result
    /// had no pending tool call.
    pub fn build(self) -> Result<ScoreInput> {
        if self.unmatched_result {
            return Err(Error::invalid_input(
                "a tool result was added without a pending tool call",
            ));
        }
        let mut input = ScoreInput::from_turns(self.turns)?;
        input.system = self.system;
        input.expected = self.expected;
        input.context = self.context;
        Ok(input)
    }
}

/// Static facts about a scorer, for reports and stored scores.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ScorerInfo {
    /// Stable name.
    pub name: ScorerName,
    /// Which way is better.
    pub direction: ScoreDirection,
    /// Who produces the scores.
    pub kind: ScorerKind,
    /// One line, for reports and the Studio.
    pub description: String,
}

impl ScorerInfo {
    /// Describes a scorer.
    pub fn new(
        name: ScorerName,
        direction: ScoreDirection,
        kind: ScorerKind,
        description: impl Into<String>,
    ) -> Self {
        Self {
            name,
            direction,
            kind,
            description: description.into(),
        }
    }

    /// A score from this scorer: name, direction and kind filled in.
    pub fn score(&self, value: ScoreValue) -> Score {
        Score::new(self.name.clone(), value, self.direction, self.kind)
    }

    /// A `not_scorable` result from this scorer.
    pub fn not_scorable(&self, reason: impl Into<String>) -> ScoreResult {
        ScoreResult::not_scorable(self.name.clone(), reason)
    }
}

/// Grades one run. Object-safe and used as `Arc<dyn Scorer>`.
///
/// Contract (checked by `krusta_testkit::scorer::run_all`):
///
/// - The result's scorer name, direction and kind are [`info`](Self::info)'s.
/// - `not_scorable` only when the input lacks what the scorer needs; never for a failure.
/// - Errors: the graded run is data, not caller input, so nothing in it ever causes
///   `invalid_input` (that code is only for a scorer built with bad settings). A judge
///   model that fails keeps the provider's code (`model`, `timeout`, `rate_limited`,
///   `unauthorized`, ...) except `invalid_input`, which becomes `model`; a judge answer
///   that does not parse or is rejected after the retries is `model`.
/// - Deterministic scorers (`kind == Code`) return the same result for the same input,
///   and never fail: a run they cannot grade is `not_scorable`.
/// - The future is `Send` and cancel-safe: dropping it leaves nothing behind.
///
/// ```
/// use krusta_core::id::ScorerName;
/// use krusta_core::score::{
///     ScoreDirection, ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo, ScorerKind,
/// };
///
/// struct NotEmpty(ScorerInfo);
///
/// #[krusta_core::async_trait]
/// impl Scorer for NotEmpty {
///     fn info(&self) -> &ScorerInfo {
///         &self.0
///     }
///
///     async fn score(&self, input: &ScoreInput) -> krusta_core::Result<ScoreResult> {
///         let answered = !input.output_text().is_empty();
///         Ok(self.0.score(ScoreValue::from_bool(answered)).with_reason("checked").into())
///     }
/// }
/// ```
#[async_trait]
pub trait Scorer: Send + Sync {
    /// Name, direction, kind and description.
    fn info(&self) -> &ScorerInfo;

    /// Grades one run.
    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult>;
}

#[async_trait]
impl<S: Scorer + ?Sized> Scorer for std::sync::Arc<S> {
    fn info(&self) -> &ScorerInfo {
        (**self).info()
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        (**self).score(input).await
    }
}

#[async_trait]
impl<S: Scorer + ?Sized> Scorer for Box<S> {
    fn info(&self) -> &ScorerInfo {
        (**self).info()
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        (**self).score(input).await
    }
}

/// Bounds a scorer's average must stay in, on the raw value (not oriented): a minimum for
/// higher-is-better scorers, a maximum for lower-is-better ones, both for a range.
///
/// At least one bound and `min <= max`, checked by the constructors and on
/// deserialization. On the wire: `{"min": 0.8}`, `{"max": 0.1}`, `{"min": 0.4, "max": 0.6}`.
///
/// ```
/// use krusta_core::score::{ScoreThreshold, ScoreValue};
///
/// let threshold = ScoreThreshold::at_least(ScoreValue::try_from(0.8)?);
/// assert!(threshold.contains(0.9));
/// assert!(!threshold.contains(0.5));
/// assert!(ScoreThreshold::between(ScoreValue::ONE, ScoreValue::ZERO).is_err());
/// assert!(serde_json::from_str::<ScoreThreshold>("{}").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawThreshold")]
pub struct ScoreThreshold {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min: Option<ScoreValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<ScoreValue>,
}

#[derive(Deserialize)]
struct RawThreshold {
    #[serde(default)]
    min: Option<ScoreValue>,
    #[serde(default)]
    max: Option<ScoreValue>,
}

impl TryFrom<RawThreshold> for ScoreThreshold {
    type Error = Error;
    fn try_from(raw: RawThreshold) -> Result<Self> {
        match (raw.min, raw.max) {
            (None, None) => Err(Error::invalid_input(
                "a score threshold needs a `min`, a `max` or both",
            )),
            (Some(min), Some(max)) => Self::between(min, max),
            (min, max) => Ok(Self { min, max }),
        }
    }
}

impl ScoreThreshold {
    /// The average must be at least `min`.
    pub const fn at_least(min: ScoreValue) -> Self {
        Self {
            min: Some(min),
            max: None,
        }
    }

    /// The average must be at most `max`.
    pub const fn at_most(max: ScoreValue) -> Self {
        Self {
            min: None,
            max: Some(max),
        }
    }

    /// The average must be in `[min, max]`. Fails with `invalid_input` when `min > max`.
    pub fn between(min: ScoreValue, max: ScoreValue) -> Result<Self> {
        if min > max {
            return Err(Error::invalid_input(format!(
                "a score threshold needs min <= max, got {} > {}",
                min.get(),
                max.get()
            )));
        }
        Ok(Self {
            min: Some(min),
            max: Some(max),
        })
    }

    /// The lower bound.
    pub const fn min(&self) -> Option<ScoreValue> {
        self.min
    }

    /// The upper bound.
    pub const fn max(&self) -> Option<ScoreValue> {
        self.max
    }

    /// Whether `average` is inside the bounds.
    pub fn contains(&self, average: f64) -> bool {
        self.min.is_none_or(|min| average >= min.get())
            && self.max.is_none_or(|max| average <= max.get())
    }
}

impl JsonSchema for ScoreThreshold {
    fn schema_name() -> Cow<'static, str> {
        "ScoreThreshold".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let value = generator.subschema_for::<ScoreValue>();
        schemars::json_schema!({
            "type": "object",
            "description": "Bounds a scorer's average must stay in: at least one of `min` and `max`, with min <= max.",
            "properties": { "min": value, "max": value },
            "anyOf": [ { "required": ["min"] }, { "required": ["max"] } ]
        })
    }
}

/// Outcome of an eval (RFC 0016, "Thresholds and verdicts").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EvalVerdict {
    /// Every case passed and every threshold average is perfect.
    Passed,
    /// The pass rate was met and every threshold held, but some case did not pass or some
    /// threshold average was not perfect. Informative only.
    Scored,
    /// The pass rate was missed, a threshold failed, a gate had no scored result, or (in
    /// a report-only eval) a case failed.
    Failed,
    /// A verdict added by a newer version.
    #[serde(other)]
    Unknown,
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ScoreInput>();
    assert_send_sync::<ScoreResult>();
    assert_send_sync::<ScoreThreshold>();
    assert_send_sync::<std::sync::Arc<dyn Scorer>>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn name(value: &'static str) -> ScorerName {
        ScorerName::from_static(value)
    }

    #[test]
    fn values_outside_zero_to_one_are_rejected() {
        for bad in [-0.1, 1.000_001, f64::NAN, f64::INFINITY] {
            assert!(ScoreValue::try_from(bad).is_err(), "{bad}");
        }
        assert!(serde_json::from_value::<ScoreValue>(json!(1.5)).is_err());
        assert_eq!(
            serde_json::from_value::<ScoreValue>(json!(0.5)).unwrap(),
            ScoreValue::try_from(0.5).unwrap()
        );
    }

    #[test]
    fn normalize_maps_a_range_and_never_clamps() {
        assert_eq!(
            ScoreValue::normalize(1.0, 1.0, 5.0).unwrap(),
            ScoreValue::ZERO
        );
        assert_eq!(
            ScoreValue::normalize(5.0, 1.0, 5.0).unwrap(),
            ScoreValue::ONE
        );
        assert!(ScoreValue::normalize(6.0, 1.0, 5.0).is_err());
        assert!(ScoreValue::normalize(1.0, 5.0, 5.0).is_err());
        assert!(ScoreValue::normalize(1.0, f64::NEG_INFINITY, 5.0).is_err());
    }

    #[test]
    fn results_are_tagged_by_type() {
        let score = Score::new(
            name("toxicity"),
            ScoreValue::ZERO,
            ScoreDirection::LowerIsBetter,
            ScorerKind::Judge,
        )
        .with_reason("polite")
        .with_detail("raw", 1);
        let result = ScoreResult::from(score);
        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(
            value,
            json!({
                "type": "scored",
                "scorer": "toxicity",
                "value": 0.0,
                "direction": "lower_is_better",
                "kind": "judge",
                "reason": "polite",
                "details": { "raw": 1 }
            })
        );
        assert_eq!(
            serde_json::from_value::<ScoreResult>(value).unwrap(),
            result
        );
        assert_eq!(result.score().unwrap().oriented(), 1.0);
    }

    #[test]
    fn unknown_result_types_and_enums_fall_back() {
        let result: ScoreResult = serde_json::from_value(json!({ "type": "new_kind" })).unwrap();
        assert_eq!(result, ScoreResult::Unknown);
        assert!(result.scorer().is_none());
        let direction: ScoreDirection = serde_json::from_value(json!("sideways")).unwrap();
        assert_eq!(direction, ScoreDirection::Unknown);
        let kind: ScorerKind = serde_json::from_value(json!("robot")).unwrap();
        assert_eq!(kind, ScorerKind::Unknown);
        let verdict: EvalVerdict = serde_json::from_value(json!("maybe")).unwrap();
        assert_eq!(verdict, EvalVerdict::Unknown);
    }

    #[test]
    fn inputs_need_a_turn() {
        assert!(ScoreInput::from_turns(Vec::new()).is_err());
        assert!(ScoreInput::builder().build().is_err());
        assert!(serde_json::from_value::<ScoreInput>(json!({ "turns": [] })).is_err());
        let input = ScoreInput::new(vec![Message::user("a")], vec![Message::assistant("b")]);
        let back: ScoreInput =
            serde_json::from_value(serde_json::to_value(&input).unwrap()).unwrap();
        assert_eq!(back, input);
    }

    #[test]
    fn tool_calls_span_every_turn_and_match_results() {
        let weather = ToolName::from_static("weather");
        let search = ToolName::from_static("search");
        let input = ScoreInput::builder()
            .user("q1")
            .tool_call(weather.clone(), json!({}))
            .tool_error(json!("down"))
            .assistant("sorry")
            .next_turn()
            .user("q2")
            .tool_call(search.clone(), json!({ "q": "x" }))
            .tool_call(weather.clone(), json!({}))
            .assistant("done")
            .build()
            .unwrap();
        let calls = input.tool_calls();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].turn.get(), 1);
        assert!(calls[0].is_error);
        assert_eq!(calls[0].output, Some(json!("down")));
        assert_eq!(calls[1].turn.get(), 2);
        assert_eq!(calls[1].output, None);
        assert_eq!(input.trajectory(), vec![&weather, &search, &weather]);
        assert_eq!(input.input_text(), "q1");
        assert_eq!(input.output_text(), "done");
        assert_eq!(input.user_messages().count(), 2);
    }

    #[test]
    fn builder_rejects_a_result_without_a_call() {
        let built = ScoreInput::builder()
            .user("q")
            .tool_result(json!(1))
            .assistant("a")
            .build();
        assert!(built.is_err());
    }

    #[test]
    fn a_reused_call_id_answers_the_latest_open_call() {
        let id = ToolCallId::try_from("c1").unwrap();
        let call = |n: i32| {
            Message::new(
                Role::Assistant,
                vec![ContentPart::ToolCall {
                    call_id: id.clone(),
                    name: ToolName::from_static("t"),
                    arguments: json!(n),
                }],
            )
        };
        let result = Message::new(
            Role::Tool,
            vec![ContentPart::ToolResult {
                call_id: id.clone(),
                output: json!("r"),
                is_error: false,
            }],
        );
        let input = ScoreInput::new(vec![Message::user("q")], vec![call(1), call(2), result]);
        let calls = input.tool_calls();
        assert_eq!(calls[0].output, None);
        assert_eq!(calls[1].output, Some(json!("r")));
    }

    #[test]
    fn negative_zero_is_stored_as_zero() {
        let zero = ScoreValue::try_from(-0.0).unwrap();
        assert_eq!(serde_json::to_string(&zero).unwrap(), "0.0");
    }

    #[test]
    fn invalid_scorer_names_are_rejected_on_deserialization() {
        assert!(serde_json::from_value::<ScorerName>(json!("has space")).is_err());
        assert!(serde_json::from_value::<ScorerName>(json!("a".repeat(65))).is_err());
        assert!(serde_json::from_value::<ScorerName>(json!("ok_name-1")).is_ok());
    }

    #[test]
    fn output_text_skips_tool_only_messages() {
        let input = ScoreInput::builder()
            .user("q")
            .assistant("answer")
            .tool_call(ToolName::from_static("log"), json!({}))
            .build()
            .unwrap();
        assert_eq!(input.output_text(), "answer");
    }

    #[test]
    fn first_turns_cuts_the_conversation() {
        let input = ScoreInput::builder()
            .user("1")
            .assistant("a")
            .next_turn()
            .user("2")
            .assistant("b")
            .expected("b")
            .build()
            .unwrap();
        let first = input.first_turns(NonZeroUsize::MIN).unwrap();
        assert_eq!(first.turns().len(), 1);
        assert_eq!(first.output_text(), "a");
        assert_eq!(first.expected_text(), Some("b"));
        assert!(input.first_turns(NonZeroUsize::new(3).unwrap()).is_none());
        let mut cut = input.clone();
        assert!(cut.set_turns(Vec::new()).is_err());
        assert_eq!(cut, input);
        let old = cut.set_turns(input.turns()[1..].to_vec()).unwrap();
        assert_eq!(old, input.turns());
        assert_eq!(cut.input_text(), "2");
        assert_eq!(cut.expected_text(), Some("b"));
    }

    #[test]
    fn thresholds_need_a_bound_in_order() {
        let half = ScoreValue::try_from(0.5).unwrap();
        assert!(serde_json::from_value::<ScoreThreshold>(json!({})).is_err());
        assert!(
            serde_json::from_value::<ScoreThreshold>(json!({ "min": 0.9, "max": 0.1 })).is_err()
        );
        let range: ScoreThreshold =
            serde_json::from_value(json!({ "min": 0.4, "max": 0.6 })).unwrap();
        assert!(range.contains(0.5));
        assert!(!range.contains(0.7));
        assert_eq!(
            serde_json::to_value(ScoreThreshold::at_most(half)).unwrap(),
            json!({ "max": 0.5 })
        );
    }

    #[tokio::test]
    async fn shared_scorers_are_scorers() {
        struct Always(ScorerInfo);
        #[async_trait]
        impl Scorer for Always {
            fn info(&self) -> &ScorerInfo {
                &self.0
            }
            async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
                Ok(self.0.score(ScoreValue::ONE).into())
            }
        }
        let scorer: std::sync::Arc<dyn Scorer> = std::sync::Arc::new(Always(ScorerInfo::new(
            name("always"),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "always 1",
        )));
        let input = ScoreInput::new(vec![Message::user("q")], Vec::new());
        let result = scorer.score(&input).await.unwrap();
        assert_eq!(result.scorer(), Some(&name("always")));
    }
}
