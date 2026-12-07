//! Narrowing a run before a scorer sees it (RFC 0016, "Preparing the run").

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;

use krusta_core::Result;
use krusta_core::id::ToolName;
use krusta_core::message::ContentPart;
use krusta_core::score::{ScoreInput, ScoreTurn};
use serde_json::Map;

/// Content part types, by their wire `type` name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PartType {
    /// `text`.
    Text,
    /// `reasoning`.
    Reasoning,
    /// `image`.
    Image,
    /// `tool_call`.
    ToolCall,
    /// `tool_result`.
    ToolResult,
}

impl PartType {
    /// The type of `part`; `None` for a part this version does not know.
    pub fn of(part: &ContentPart) -> Option<Self> {
        match part {
            ContentPart::Text { .. } => Some(Self::Text),
            ContentPart::Reasoning { .. } => Some(Self::Reasoning),
            ContentPart::Image { .. } => Some(Self::Image),
            ContentPart::ToolCall { .. } => Some(Self::ToolCall),
            ContentPart::ToolResult { .. } => Some(Self::ToolResult),
            _ => None,
        }
    }
}

/// A custom preparation, run last.
type Custom = Arc<dyn Fn(ScoreInput) -> Result<ScoreInput> + Send + Sync>;

/// Narrows what a scorer sees, before its first step.
///
/// Private fields and chained setters; an exception to RFC 0002 rule 13: nothing in it can
/// be invalid, so there is no `build()`.
///
/// ```
/// use krusta_core::id::ToolName;
/// use krusta_core::score::ScoreInput;
/// use krusta_evals::prepare::Prepare;
///
/// let input = ScoreInput::builder()
///     .user("q")
///     .tool_call(ToolName::from_static("search"), serde_json::json!({}))
///     .tool_call(ToolName::from_static("log"), serde_json::json!({}))
///     .assistant("a")
///     .build()?;
/// let prepared = Prepare::new()
///     .keep_tools([ToolName::from_static("search")])
///     .apply(input)?;
/// assert_eq!(prepared.trajectory().len(), 1);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone, Default)]
pub struct Prepare {
    /// `None` keeps every part type; `Some` keeps only those listed, possibly none.
    keep_parts: Option<Vec<PartType>>,
    /// `None` keeps every tool; `Some` keeps only those listed, possibly none.
    keep_tools: Option<Vec<ToolName>>,
    last_turns: Option<NonZeroUsize>,
    drop_metadata: bool,
    custom: Option<Custom>,
}

impl fmt::Debug for Prepare {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Prepare")
            .field("keep_parts", &self.keep_parts)
            .field("keep_tools", &self.keep_tools)
            .field("last_turns", &self.last_turns)
            .field("drop_metadata", &self.drop_metadata)
            .field("custom", &self.custom.is_some())
            .finish()
    }
}

impl Prepare {
    /// Keeps everything.
    pub fn new() -> Self {
        Self::default()
    }

    /// Keep only these content part types (default: all). An empty list keeps none.
    /// Messages left without content are dropped.
    #[must_use]
    pub fn keep_parts(mut self, parts: impl IntoIterator<Item = PartType>) -> Self {
        self.keep_parts = Some(parts.into_iter().collect());
        self
    }

    /// Keep only calls to (and results of) these tools (default: all). An empty list
    /// drops every tool call and result.
    #[must_use]
    pub fn keep_tools(mut self, tools: impl IntoIterator<Item = ToolName>) -> Self {
        self.keep_tools = Some(tools.into_iter().collect());
        self
    }

    /// Keep only the last `n` turns.
    #[must_use]
    pub fn last_turns(mut self, n: NonZeroUsize) -> Self {
        self.last_turns = Some(n);
        self
    }

    /// Drop message metadata, `spans` and `metadata`.
    #[must_use]
    pub fn drop_metadata(mut self) -> Self {
        self.drop_metadata = true;
        self
    }

    /// Runs last, for anything else.
    #[must_use]
    pub fn custom(
        mut self,
        f: impl Fn(ScoreInput) -> Result<ScoreInput> + Send + Sync + 'static,
    ) -> Self {
        self.custom = Some(Arc::new(f));
        self
    }

    /// Whether it changes nothing, so the run can be used as it is.
    pub(crate) fn is_noop(&self) -> bool {
        self.keep_parts.is_none()
            && self.keep_tools.is_none()
            && self.last_turns.is_none()
            && !self.drop_metadata
            && self.custom.is_none()
    }

    /// Applies the settings in this order: `last_turns`, `keep_tools`, `keep_parts`,
    /// `drop_metadata`, then `custom`. Tool calls are matched to their tool across the
    /// whole run, so `keep_tools` also drops a result whose call `last_turns` cut off.
    pub fn apply(&self, mut input: ScoreInput) -> Result<ScoreInput> {
        let dropped = self
            .keep_tools
            .as_deref()
            .map(|keep| dropped_calls(input.turns(), keep));
        // Take the turns out instead of cloning them; a placeholder keeps `input` valid.
        let mut turns = input.set_turns(vec![ScoreTurn::new(Vec::new(), Vec::new())])?;
        if let Some(n) = self.last_turns {
            let skip = turns.len().saturating_sub(n.get());
            turns.drain(..skip);
        }
        if let Some(dropped) = dropped {
            retain_parts(&mut turns, |part| match part {
                ContentPart::ToolCall { call_id, .. } | ContentPart::ToolResult { call_id, .. } => {
                    !dropped.contains(call_id.as_str())
                }
                _ => true,
            });
        }
        if let Some(keep) = &self.keep_parts {
            retain_parts(&mut turns, |part| {
                PartType::of(part).is_some_and(|kind| keep.contains(&kind))
            });
        }
        if self.drop_metadata {
            for message in turns
                .iter_mut()
                .flat_map(|turn| turn.input.iter_mut().chain(turn.output.iter_mut()))
            {
                message.metadata = Map::new();
            }
            input.spans = Vec::new();
            input.metadata = Map::new();
        }
        input.set_turns(turns)?;
        match &self.custom {
            Some(custom) => custom(input),
            None => Ok(input),
        }
    }
}

/// Ids of the calls to tools outside `keep`.
fn dropped_calls(turns: &[ScoreTurn], keep: &[ToolName]) -> HashSet<String> {
    turns
        .iter()
        .flat_map(|turn| turn.input.iter().chain(&turn.output))
        .flat_map(|message| &message.content)
        .filter_map(|part| match part {
            ContentPart::ToolCall { call_id, name, .. } if !keep.contains(name) => {
                Some(call_id.as_str().to_owned())
            }
            _ => None,
        })
        .collect()
}

/// Keeps the parts `keep` accepts, then drops messages left empty.
fn retain_parts(turns: &mut [ScoreTurn], keep: impl Fn(&ContentPart) -> bool) {
    for turn in turns.iter_mut() {
        for messages in [&mut turn.input, &mut turn.output] {
            for message in messages.iter_mut() {
                message.content.retain(&keep);
            }
            messages.retain(|message| !message.content.is_empty());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::message::{Message, Role};
    use serde_json::json;

    fn run() -> ScoreInput {
        ScoreInput::builder()
            .user("first")
            .assistant("one")
            .next_turn()
            .user("second")
            .tool_call(ToolName::from_static("search"), json!({}))
            .tool_result(json!("found"))
            .tool_call(ToolName::from_static("log"), json!({}))
            .tool_result(json!("ok"))
            .output_message(Message::new(
                Role::Assistant,
                vec![
                    ContentPart::Reasoning {
                        text: "think".into(),
                    },
                    ContentPart::text("two"),
                ],
            ))
            .build()
            .unwrap()
    }

    #[test]
    fn noop_keeps_the_run() {
        let input = run();
        assert!(Prepare::new().is_noop());
        assert_eq!(Prepare::new().apply(input.clone()).unwrap(), input);
    }

    #[test]
    fn keeps_the_last_turns() {
        let prepared = Prepare::new()
            .last_turns(NonZeroUsize::MIN)
            .apply(run())
            .unwrap();
        assert_eq!(prepared.turns().len(), 1);
        assert_eq!(prepared.input_text(), "second");
    }

    #[test]
    fn drops_calls_and_results_of_other_tools() {
        let prepared = Prepare::new()
            .keep_tools([ToolName::from_static("search")])
            .apply(run())
            .unwrap();
        let calls = prepared.tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].output, Some(json!("found")));
        assert_eq!(prepared.output().count(), 4);
    }

    #[test]
    fn empty_lists_keep_nothing() {
        let no_tools = Prepare::new().keep_tools([]);
        assert!(!no_tools.is_noop());
        let prepared = no_tools.apply(run()).unwrap();
        assert_eq!(prepared.tool_calls().len(), 0);
        assert_eq!(prepared.output_text(), "two");

        let only_text = Prepare::new().keep_parts([PartType::Text]).keep_tools([]);
        assert_eq!(only_text.apply(run()).unwrap().tool_calls().len(), 0);
    }

    #[test]
    fn keep_parts_with_no_types_drops_every_message() {
        let prepared = Prepare::new().keep_parts([]).apply(run()).unwrap();
        assert!(
            prepared
                .turns()
                .iter()
                .all(|turn| turn.input.is_empty() && turn.output.is_empty())
        );
    }

    #[test]
    fn keeps_part_types_and_drops_empty_messages() {
        let prepared = Prepare::new()
            .keep_parts([PartType::Text])
            .apply(run())
            .unwrap();
        assert_eq!(prepared.tool_calls().len(), 0);
        assert_eq!(prepared.reasoning(), Vec::<&str>::new());
        assert_eq!(prepared.output_text(), "two");
        assert_eq!(prepared.turns()[1].output.len(), 1);
    }

    #[test]
    fn drops_metadata_and_runs_custom_last() {
        let mut input = run();
        input.metadata.insert("case".into(), json!("c1"));
        let prepared = Prepare::new()
            .drop_metadata()
            .custom(|input| Ok(input.with_system("custom")))
            .apply(input)
            .unwrap();
        assert!(prepared.metadata.is_empty());
        assert_eq!(prepared.system.as_deref(), Some("custom"));
    }
}
