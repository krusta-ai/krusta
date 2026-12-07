//! Checks: deterministic, zero-model scorers that return 0 or 1 with a reason (RFC 0016,
//! "Built-in scorers", #444).
//!
//! Checks are `kind: code`, higher is better, and never `not_scorable` (except
//! [`equals_expected`] without an expected answer). The configured value (tool name,
//! text, limit) is in `details`, so stored scores of two checks of the same kind can be
//! told apart; give the second one its own name with [`Check::named`] when both run in
//! one eval. Tool checks count calls across every turn of a multi-turn run.
//!
//! ```
//! use krusta_core::id::ToolName;
//! use krusta_core::score::{ScoreInput, ScoreValue, Scorer};
//! use krusta_evals::checks;
//!
//! let run = ScoreInput::builder()
//!     .user("Where is order 42?")
//!     .tool_call(ToolName::from_static("lookup_order"), serde_json::json!({"id": 42}))
//!     .tool_result(serde_json::json!({"status": "shipped"}))
//!     .assistant("Order 42 has shipped.")
//!     .build()?;
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let called = checks::called_tool(ToolName::from_static("lookup_order")).score(&run).await?;
//! assert_eq!(called.score().unwrap().value, ScoreValue::ONE);
//! let mentions = checks::includes("shipped").score(&run).await?;
//! assert_eq!(mentions.score().unwrap().value, ScoreValue::ONE);
//! # Ok::<(), krusta_core::Error>(())
//! # })?;
//! # Ok::<(), krusta_core::Error>(())
//! ```

use krusta_core::id::{ScorerName, ToolName};
use krusta_core::score::{
    ScoreDirection, ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo, ScorerKind,
};
use krusta_core::{Error, Result, async_trait};
use serde_json::{Value, json};

use crate::distance::{compare_async, normalize};

/// What a check tests.
#[derive(Debug, Clone)]
enum Rule {
    Includes(String),
    Excludes(String),
    Equals(String),
    /// The pattern as written, and compiled case-insensitively for `case_insensitive`.
    Matches {
        exact: regex::Regex,
        folded: regex::Regex,
    },
    EqualsExpected,
    Similarity {
        text: String,
        min: ScoreValue,
    },
    CalledTool(ToolName),
    DidNotCall(ToolName),
    ToolOrder(Vec<ToolName>),
    MaxToolCalls(usize),
    UsedNoTools,
    NoToolErrors,
}

/// A deterministic check. Built by the functions of this module.
#[derive(Debug, Clone)]
pub struct Check {
    info: ScorerInfo,
    rule: Rule,
    case_insensitive: bool,
}

impl Check {
    fn new(name: &'static str, description: impl Into<String>, rule: Rule) -> Self {
        Self {
            info: ScorerInfo::new(
                ScorerName::from_static(name),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Code,
                description,
            ),
            rule,
            case_insensitive: false,
        }
    }

    /// Renames the check, for a second check of the same kind in one eval.
    #[must_use]
    pub fn named(mut self, name: ScorerName) -> Self {
        self.info.name = name;
        self
    }

    /// Compares text without regard to case (and, for `similarity`, to runs of
    /// whitespace).
    #[must_use]
    pub fn case_insensitive(mut self) -> Self {
        self.case_insensitive = true;
        self
    }

    /// Lowercases when the check is case-insensitive.
    fn fold(&self, text: &str) -> String {
        if self.case_insensitive {
            text.to_lowercase()
        } else {
            text.to_owned()
        }
    }

    /// Whether the run passes, why, and the configured value for `details`; `None` when
    /// the run lacks an expected answer the check needs.
    async fn evaluate(&self, run: &ScoreInput) -> Result<Option<Outcome>> {
        let answer = run.output_text();
        let outcome = match &self.rule {
            Rule::EqualsExpected => {
                let Some(expected) = &run.expected else {
                    return Ok(None);
                };
                let equal = match expected {
                    Value::String(text) => self.fold(answer.trim()) == self.fold(text.trim()),
                    other => serde_json::from_str::<Value>(answer.trim())
                        .is_ok_and(|parsed| &parsed == other),
                };
                let reason = if equal {
                    "the answer equals the expected answer".to_owned()
                } else {
                    "the answer differs from the expected answer".to_owned()
                };
                (equal, reason, expected.clone())
            }
            Rule::Similarity { text, min } => {
                let (a, b) = if self.case_insensitive {
                    (normalize(text), normalize(&answer))
                } else {
                    (text.clone(), answer.clone())
                };
                let similarity = compare_async(a, b).await?.similarity;
                let passed = similarity >= min.get();
                let reason = format!(
                    "{}: the answer is {:.1}% similar to the text (at least {:.1}% needed)",
                    if passed { "passed" } else { "failed" },
                    similarity * 100.0,
                    min.get() * 100.0
                );
                (
                    passed,
                    reason,
                    json!({ "text": text, "min": min.get(), "similarity": similarity }),
                )
            }
            _ => self
                .text_outcome(&answer)
                .or_else(|| tool_outcome(&self.rule, run))
                .ok_or_else(|| Error::internal("a check has no rule to evaluate"))?,
        };
        Ok(Some(outcome))
    }

    /// The outcome of a check on the answer's text.
    fn text_outcome(&self, answer: &str) -> Option<Outcome> {
        Some(match &self.rule {
            Rule::Includes(text) => {
                let found = self.fold(answer).contains(&self.fold(text));
                let reason = if found {
                    format!("the answer contains {text:?}")
                } else {
                    format!("the answer does not contain {text:?}")
                };
                (found, reason, json!(text))
            }
            Rule::Excludes(text) => {
                let found = self.fold(answer).contains(&self.fold(text));
                let reason = if found {
                    format!("the answer contains {text:?}")
                } else {
                    format!("the answer does not contain {text:?}")
                };
                (!found, reason, json!(text))
            }
            Rule::Equals(text) => {
                let equal = self.fold(answer.trim()) == self.fold(text.trim());
                let reason = if equal {
                    format!("the answer equals {text:?}")
                } else {
                    format!("the answer {:?} is not {text:?}", preview(answer.trim()))
                };
                (equal, reason, json!(text))
            }
            Rule::Matches { exact, folded } => {
                let pattern = if self.case_insensitive { folded } else { exact };
                let found = pattern.is_match(answer);
                let reason = if found {
                    format!("the answer matches /{pattern}/")
                } else {
                    format!("the answer does not match /{pattern}/")
                };
                (found, reason, json!(pattern.as_str()))
            }
            _ => return None,
        })
    }
}

/// At most 200 characters of `text`, for reasons.
fn preview(text: &str) -> String {
    const MAX: usize = 200;
    match text.char_indices().nth(MAX) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_owned(),
    }
}

/// What a check found: passed, why, and the configured value.
type Outcome = (bool, String, Value);

/// The outcome of a check on the run's tool calls.
fn tool_outcome(rule: &Rule, run: &ScoreInput) -> Option<Outcome> {
    let calls = run.tool_calls();
    Some(match rule {
        Rule::CalledTool(name) => {
            let count = calls.iter().filter(|call| &call.name == name).count();
            let reason = if count == 0 {
                format!("`{name}` was not called")
            } else {
                format!("`{name}` was called {count} time(s)")
            };
            (count > 0, reason, json!(name))
        }
        Rule::DidNotCall(name) => {
            let count = calls.iter().filter(|call| &call.name == name).count();
            let reason = if count == 0 {
                format!("`{name}` was not called")
            } else {
                format!("`{name}` was called {count} time(s)")
            };
            (count == 0, reason, json!(name))
        }
        Rule::ToolOrder(names) => {
            let trajectory = run.trajectory();
            let mut remaining = names.iter().peekable();
            for called in &trajectory {
                if remaining.peek().is_some_and(|next| next == called) {
                    remaining.next();
                }
            }
            let missing: Vec<&ToolName> = remaining.collect();
            let reason = match missing.first() {
                None => "the tools were called in the expected order".to_owned(),
                Some(next) => format!("`{next}` was not called in the expected order"),
            };
            (missing.is_empty(), reason, json!(names))
        }
        Rule::MaxToolCalls(max) => {
            let reason = format!("{} tool call(s), at most {max} allowed", calls.len());
            (calls.len() <= *max, reason, json!(max))
        }
        Rule::UsedNoTools => {
            let reason = format!("{} tool call(s)", calls.len());
            (calls.is_empty(), reason, Value::Null)
        }
        Rule::NoToolErrors => {
            let failed: Vec<&str> = calls
                .iter()
                .filter(|call| call.is_error)
                .map(|call| call.name.as_str())
                .collect();
            let reason = if failed.is_empty() {
                "no tool failed".to_owned()
            } else {
                format!("failed tool(s): {}", failed.join(", "))
            };
            (failed.is_empty(), reason, Value::Null)
        }
        _ => return None,
    })
}

#[async_trait]
impl Scorer for Check {
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let Some((passed, reason, configured)) = self.evaluate(input).await? else {
            return Ok(self.info.not_scorable("no expected answer"));
        };
        let mut score = self
            .info
            .score(ScoreValue::from_bool(passed))
            .with_reason(reason);
        if !configured.is_null() {
            score = score.with_detail("configured", configured);
        }
        if self.case_insensitive {
            score = score.with_detail("case_insensitive", true);
        }
        Ok(score.into())
    }
}

/// Passes when the answer contains `text`. An empty `text` is in every answer.
pub fn includes(text: impl Into<String>) -> Check {
    Check::new(
        "includes",
        "The answer contains a text.",
        Rule::Includes(text.into()),
    )
}

/// Passes when the answer does not contain `text`. An empty `text` is in every answer,
/// so it never passes.
pub fn excludes(text: impl Into<String>) -> Check {
    Check::new(
        "excludes",
        "The answer does not contain a text.",
        Rule::Excludes(text.into()),
    )
}

/// Passes when the answer, trimmed, equals `text`.
pub fn equals(text: impl Into<String>) -> Check {
    Check::new(
        "equals",
        "The answer equals a text.",
        Rule::Equals(text.into()),
    )
}

/// Passes when the answer matches the regular expression `pattern` ([`regex`] syntax;
/// matching takes linear time). Use `(?i)` in the pattern for a case-insensitive match;
/// [`Check::case_insensitive`] does the same. Fails with `invalid_input` when the pattern
/// does not compile, in either case mode, or needs more than [`MATCHES_SIZE_LIMIT`].
///
/// [`regex`]: https://docs.rs/regex
pub fn matches(pattern: &str) -> Result<Check> {
    let compile = |case_insensitive: bool| {
        regex::RegexBuilder::new(pattern)
            .case_insensitive(case_insensitive)
            .size_limit(MATCHES_SIZE_LIMIT)
            .build()
            .map_err(|err| {
                Error::invalid_input(format!(
                    "invalid pattern for the matches check: {pattern:?}"
                ))
                .with_source(err)
            })
    };
    Ok(Check::new(
        "matches",
        "The answer matches a regular expression.",
        Rule::Matches {
            exact: compile(false)?,
            folded: compile(true)?,
        },
    ))
}

/// Most memory a compiled `matches` pattern may use, in bytes (1 MiB). A larger pattern
/// is `invalid_input`.
pub const MATCHES_SIZE_LIMIT: usize = 1 << 20;

/// Passes when the answer equals the expected answer: the same string (trimmed), or JSON
/// equal to a non-string `expected`. Not scorable without `expected`.
pub fn equals_expected() -> Check {
    Check::new(
        "equals_expected",
        "The answer equals the expected answer.",
        Rule::EqualsExpected,
    )
}

/// Passes when the edit similarity of the answer and `text` (1 minus the Levenshtein
/// distance over the longer length) is at least `min`. The similarity is in
/// `details.configured.similarity`.
pub fn similarity(text: impl Into<String>, min: ScoreValue) -> Check {
    Check::new(
        "similarity",
        "The answer is similar to a text.",
        Rule::Similarity {
            text: text.into(),
            min,
        },
    )
}

/// Passes when some turn called `name`.
pub fn called_tool(name: ToolName) -> Check {
    Check::new("called_tool", "A tool was called.", Rule::CalledTool(name))
}

/// Passes when no turn called `name`.
pub fn did_not_call(name: ToolName) -> Check {
    Check::new(
        "did_not_call",
        "A tool was not called.",
        Rule::DidNotCall(name),
    )
}

/// Passes when `names` were called in this order; other calls may come between them.
/// Fails with `invalid_input` for an empty list.
pub fn tool_order(names: impl IntoIterator<Item = ToolName>) -> Result<Check> {
    let names: Vec<ToolName> = names.into_iter().collect();
    if names.is_empty() {
        return Err(Error::invalid_input("tool_order needs at least one tool"));
    }
    Ok(Check::new(
        "tool_order",
        "Tools were called in an order.",
        Rule::ToolOrder(names),
    ))
}

/// Passes when the run made at most `max` tool calls across all turns.
pub fn max_tool_calls(max: usize) -> Check {
    Check::new(
        "max_tool_calls",
        "The run made few enough tool calls.",
        Rule::MaxToolCalls(max),
    )
}

/// Passes when the run called no tool at all.
pub fn used_no_tools() -> Check {
    Check::new(
        "used_no_tools",
        "The run called no tool.",
        Rule::UsedNoTools,
    )
}

/// Passes when no tool result is an error.
pub fn no_tool_errors() -> Check {
    Check::new("no_tool_errors", "No tool failed.", Rule::NoToolErrors)
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Check>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(name: &'static str) -> ToolName {
        ToolName::from_static(name)
    }

    fn multi_turn() -> ScoreInput {
        ScoreInput::builder()
            .user("find it")
            .tool_call(tool("search"), json!({}))
            .tool_error(json!("timeout"))
            .tool_call(tool("search"), json!({}))
            .tool_result(json!("found"))
            .assistant("Found it.")
            .next_turn()
            .user("book it")
            .tool_call(tool("book"), json!({}))
            .tool_result(json!("ok"))
            .assistant("Booked: Order 42.")
            .build()
            .unwrap()
    }

    async fn value(check: &Check, run: &ScoreInput) -> f64 {
        let result = check.score(run).await.unwrap();
        let score = result.score().unwrap();
        assert!(score.reason.is_some());
        assert_eq!(score.scorer, check.info().name);
        score.value.get()
    }

    #[tokio::test]
    async fn text_checks() {
        let run = multi_turn();
        assert_eq!(value(&includes("Order 42"), &run).await, 1.0);
        assert_eq!(value(&includes("order 42"), &run).await, 0.0);
        assert_eq!(
            value(&includes("order 42").case_insensitive(), &run).await,
            1.0
        );
        assert_eq!(value(&excludes("Order 42"), &run).await, 0.0);
        assert_eq!(value(&excludes("refund"), &run).await, 1.0);
        assert_eq!(value(&equals(" Booked: Order 42. "), &run).await, 1.0);
        assert_eq!(value(&equals("Booked"), &run).await, 0.0);
    }

    #[tokio::test]
    async fn matches_uses_regular_expressions() {
        let run = multi_turn();
        assert_eq!(value(&matches(r"Order \d+").unwrap(), &run).await, 1.0);
        assert_eq!(value(&matches(r"^Order").unwrap(), &run).await, 0.0);
        assert_eq!(value(&matches(r"order \d+").unwrap(), &run).await, 0.0);
        let folded = matches(r"order \d+").unwrap().case_insensitive();
        assert_eq!(value(&folded, &run).await, 1.0);
        let result = folded.score(&run).await.unwrap();
        assert_eq!(result.score().unwrap().details["case_insensitive"], true);
        let huge = matches(r"\w{50000}").unwrap_err();
        assert_eq!(huge.code(), krusta_core::ErrorCode::InvalidInput);
        let err = matches("(unclosed").unwrap_err();
        assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
    }

    #[tokio::test]
    async fn equals_expected_reads_strings_and_json() {
        let run = ScoreInput::builder()
            .user("q")
            .assistant("{\"a\": 1}")
            .build()
            .unwrap();
        let result = equals_expected().score(&run).await.unwrap();
        assert!(matches!(result, ScoreResult::NotScorable(_)));
        assert_eq!(
            value(
                &equals_expected(),
                &run.clone().with_expected(json!({"a": 1}))
            )
            .await,
            1.0
        );
        assert_eq!(
            value(&equals_expected(), &run.clone().with_expected("{\"a\": 1}")).await,
            1.0
        );
        assert_eq!(
            value(&equals_expected(), &run.with_expected(json!({"a": 2}))).await,
            0.0
        );
    }

    #[tokio::test]
    async fn similarity_uses_a_minimum() {
        let run = ScoreInput::builder()
            .user("q")
            .assistant("Hello World")
            .build()
            .unwrap();
        let half = ScoreValue::try_from(0.5).unwrap();
        assert_eq!(value(&similarity("Hello world!", half), &run).await, 1.0);
        assert_eq!(value(&similarity("Goodbye", half), &run).await, 0.0);
        let exact = similarity("hello   world", ScoreValue::ONE).case_insensitive();
        assert_eq!(value(&exact, &run).await, 1.0);
        let result = similarity("Goodbye", half).score(&run).await.unwrap();
        let reason = result.score().unwrap().reason.clone().unwrap();
        assert!(reason.starts_with("failed: "), "{reason}");
    }

    #[tokio::test]
    async fn equals_quotes_at_most_200_characters() {
        let reason = |answer: String| async move {
            let run = ScoreInput::builder()
                .user("q")
                .assistant(answer)
                .build()
                .unwrap();
            let result = equals("x").score(&run).await.unwrap();
            result.score().unwrap().reason.clone().unwrap()
        };
        let long = reason("é".repeat(300)).await;
        assert!(
            long.contains(&format!("\"{}...\"", "é".repeat(200))),
            "{long}"
        );
        assert!(!long.contains(&"é".repeat(201)));
        let exact = reason("é".repeat(200)).await;
        assert!(
            exact.contains(&format!("\"{}\"", "é".repeat(200))),
            "{exact}"
        );
        assert!(!exact.contains("..."));
    }

    #[tokio::test]
    async fn tool_checks_count_every_turn() {
        let run = multi_turn();
        assert_eq!(value(&called_tool(tool("book")), &run).await, 1.0);
        assert_eq!(value(&called_tool(tool("cancel")), &run).await, 0.0);
        assert_eq!(value(&did_not_call(tool("cancel")), &run).await, 1.0);
        assert_eq!(value(&did_not_call(tool("search")), &run).await, 0.0);
        assert_eq!(value(&max_tool_calls(3), &run).await, 1.0);
        assert_eq!(value(&max_tool_calls(2), &run).await, 0.0);
        assert_eq!(value(&used_no_tools(), &run).await, 0.0);
        assert_eq!(value(&no_tool_errors(), &run).await, 0.0);
        let quiet = ScoreInput::builder()
            .user("q")
            .assistant("a")
            .build()
            .unwrap();
        assert_eq!(value(&used_no_tools(), &quiet).await, 1.0);
        assert_eq!(value(&no_tool_errors(), &quiet).await, 1.0);
    }

    #[tokio::test]
    async fn tool_order_allows_calls_between() {
        let run = multi_turn();
        let ordered = tool_order([tool("search"), tool("book")]).unwrap();
        assert_eq!(value(&ordered, &run).await, 1.0);
        let reversed = tool_order([tool("book"), tool("search")]).unwrap();
        assert_eq!(value(&reversed, &run).await, 0.0);
        assert!(tool_order([]).is_err());
    }

    #[tokio::test]
    async fn names_are_stable_and_renamable() {
        let run = multi_turn();
        let check = called_tool(tool("book"));
        let result = check.score(&run).await.unwrap();
        let score = result.score().unwrap();
        assert_eq!(score.scorer.as_str(), "called_tool");
        assert_eq!(score.details["configured"], "book");
        let renamed = called_tool(tool("search")).named(ScorerName::from_static("called_search"));
        let result = renamed.score(&run).await.unwrap();
        assert_eq!(result.scorer().unwrap().as_str(), "called_search");
    }
}
