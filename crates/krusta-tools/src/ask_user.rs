//! The `ask_user` tool: the model asks a person a question and waits for the answer.

use std::collections::HashSet;

use krusta_core::id::ToolName;
use krusta_core::tool::{ToolContext, TypedTool};
use krusta_core::{Error, Result, async_trait};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Asks a person a question, with free text or a choice between options: the `ask_user`
/// tool.
///
/// The tool requires approval ([`TypedTool::REQUIRES_APPROVAL`]), so a call suspends the
/// run with a `tool_approval` request whose pending call carries the question as its
/// `arguments` (an [`AskUserInput`]: question, options, selection mode). The client shows
/// it and resumes the run with the answer as the call's `output`
/// (`ToolCallApproval::output`): a string for free text or a single select, a list of
/// strings for a multi select. Answers are not checked against the options, so a person
/// can give their own ("other") answer. Declining the call tells the model the person did
/// not answer.
///
/// The arguments come from the model: a client shows them as plain text, never as markup.
/// They are checked before the run suspends
/// ([`Tool::check_input`](krusta_core::tool::Tool::check_input)): a malformed question
/// (an empty question or label, a repeated label, `multi_select` without options, an
/// unknown `selection_mode`) goes back to the model as `invalid_input` and is never shown
/// to a person.
///
/// When the tool runs without an answer (approved without an `output`, or called outside
/// a run), it returns a readable fallback with the question and options, so the model can
/// ask in its reply instead.
///
/// ```
/// use krusta_core::id::{RunId, ToolCallId};
/// use krusta_core::tool::{Tool, ToolContext};
/// use krusta_tools::AskUser;
/// use serde_json::json;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> krusta_core::Result<()> {
/// let spec = AskUser.spec();
/// assert_eq!(spec.name.as_str(), "ask_user");
/// assert!(spec.requires_approval);
///
/// // Outside a run nobody can answer: the model gets the question back as text.
/// let ctx = ToolContext::new(RunId::generate(), ToolCallId::generate());
/// let out = AskUser
///     .call(&ctx, json!({
///         "question": "Which plan?",
///         "options": [{"label": "Free"}, {"label": "Pro", "recommended": true}],
///     }))
///     .await?;
/// let text = out.as_str().unwrap_or_default();
/// assert!(text.contains("Which plan?") && text.contains("Pro (recommended)"));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct AskUser;

/// Arguments of `ask_user`: the question the client shows a person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AskUserInput {
    /// The question, in the person's language. Short and specific.
    pub question: String,
    /// Choices to offer. Leave out for a free-text answer.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<AskUserOption>,
    /// Whether the person picks one option or several. Only used with options.
    #[serde(default)]
    pub selection_mode: SelectionMode,
}

/// One choice of an `ask_user` question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AskUserOption {
    /// Short text of the choice; the answer repeats it.
    pub label: String,
    /// More detail about the choice, if useful.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Display hint: the choice the model suggests.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recommended: bool,
}

/// How many options a person may pick.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SelectionMode {
    /// Exactly one option (the default). The answer is a string.
    #[default]
    SingleSelect,
    /// Any number of options. The answer is a list of strings.
    MultiSelect,
}

/// What `ask_user` returns: the person's answer, or a fallback text when nobody could
/// answer. On the wire, a string or a list of strings; the fallback is a plain string too,
/// worded for the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum AskUserAnswer {
    /// Free text, a single selected label, or the fallback text.
    Text(String),
    /// The selected labels of a multi-select question.
    Choices(Vec<String>),
}

#[async_trait]
impl TypedTool for AskUser {
    type Input = AskUserInput;
    type Output = AskUserAnswer;
    const NAME: ToolName = ToolName::from_static("ask_user");
    const DESCRIPTION: &'static str = "Asks the user a question and waits for the answer. Use \
        it when you need a decision or information only the user has; do not use it for \
        things you can find out yourself. Give `options` for a choice (mark at most one \
        `recommended`; `selection_mode` `multi_select` to allow several), or leave them out \
        for a free-text answer. The answer is a string, or a list of strings for \
        `multi_select`, and may be an option the user wrote themselves.";
    const REQUIRES_APPROVAL: bool = true;

    /// Refuses questions a person could not answer.
    fn validate(&self, input: &AskUserInput) -> Result<()> {
        check_question(input)
    }

    async fn run(&self, _ctx: &ToolContext, input: AskUserInput) -> Result<AskUserAnswer> {
        Ok(AskUserAnswer::Text(fallback(&input)))
    }
}

/// Refuses questions a person could not answer: an empty question or label, a repeated
/// label, or `multi_select` without options.
fn check_question(input: &AskUserInput) -> Result<()> {
    if input.question.trim().is_empty() {
        return Err(Error::invalid_input(
            "ask_user needs a non-empty `question`",
        ));
    }
    if input
        .options
        .iter()
        .any(|option| option.label.trim().is_empty())
    {
        return Err(Error::invalid_input(
            "every ask_user option needs a `label`",
        ));
    }
    let mut seen = HashSet::new();
    if let Some(option) = input
        .options
        .iter()
        .find(|option| !seen.insert(option.label.trim()))
    {
        return Err(Error::invalid_input(format!(
            "ask_user option `{}` appears twice",
            option.label.trim()
        )));
    }
    if input.selection_mode == SelectionMode::MultiSelect && input.options.is_empty() {
        return Err(Error::invalid_input(
            "ask_user `multi_select` needs `options`",
        ));
    }
    Ok(())
}

/// The text the model gets when nobody answered.
fn fallback(input: &AskUserInput) -> String {
    let mut text = format!(
        "Nobody could answer this question here, so ask it in your reply instead.\n\
         Question: {}",
        input.question.trim()
    );
    if !input.options.is_empty() {
        text.push_str(match input.selection_mode {
            SelectionMode::SingleSelect => "\nOptions (pick one):",
            SelectionMode::MultiSelect => "\nOptions (pick any):",
        });
        for option in &input.options {
            text.push_str("\n- ");
            text.push_str(option.label.trim());
            if option.recommended {
                text.push_str(" (recommended)");
            }
            if let Some(description) = option.description.as_deref().map(str::trim)
                && !description.is_empty()
            {
                text.push_str(": ");
                text.push_str(description);
            }
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::ErrorCode;
    use krusta_core::id::{RunId, ToolCallId};
    use krusta_core::tool::Tool;
    use serde_json::json;

    fn ctx() -> ToolContext {
        ToolContext::new(RunId::generate(), ToolCallId::generate())
    }

    #[test]
    fn input_parses_all_question_kinds() {
        let free: AskUserInput = serde_json::from_value(json!({"question": "Name?"})).unwrap();
        assert_eq!(free.options, Vec::<AskUserOption>::new());
        assert_eq!(free.selection_mode, SelectionMode::SingleSelect);

        let multi: AskUserInput = serde_json::from_value(json!({
            "question": "Which days?",
            "options": [{"label": "Mon", "description": "morning"}, {"label": "Tue"}],
            "selection_mode": "multi_select",
        }))
        .unwrap();
        assert_eq!(multi.selection_mode, SelectionMode::MultiSelect);
        assert_eq!(multi.options[0].description.as_deref(), Some("morning"));
        assert!(!multi.options[1].recommended);
    }

    #[test]
    fn answers_are_a_string_or_a_list() {
        let text: AskUserAnswer = serde_json::from_value(json!("Pro")).unwrap();
        assert_eq!(text, AskUserAnswer::Text("Pro".into()));
        let list: AskUserAnswer = serde_json::from_value(json!(["Mon", "Other day"])).unwrap();
        assert_eq!(
            list,
            AskUserAnswer::Choices(vec!["Mon".into(), "Other day".into()])
        );
        assert_eq!(
            serde_json::to_value(&list).unwrap(),
            json!(["Mon", "Other day"])
        );
    }

    #[tokio::test]
    async fn without_an_answer_the_model_gets_the_question_back() {
        let out = AskUser
            .call(
                &ctx(),
                json!({
                    "question": "Which days?",
                    "options": [
                        {"label": "Mon", "description": "morning", "recommended": true},
                        {"label": "Tue"},
                    ],
                    "selection_mode": "multi_select",
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            out,
            json!(
                "Nobody could answer this question here, so ask it in your reply instead.\n\
                 Question: Which days?\nOptions (pick any):\n- Mon (recommended): morning\n- Tue"
            )
        );
    }

    #[tokio::test]
    async fn unanswerable_questions_are_invalid_input() {
        for input in [
            json!({"question": "  "}),
            json!({"question": "Pick", "options": [{"label": ""}]}),
            json!({"question": "Pick", "options": [{"label": "A"}, {"label": " A "}]}),
            json!({"question": "Pick", "selection_mode": "multi_select"}),
            json!({"question": "Pick", "selection_mode": "any"}),
        ] {
            let err = AskUser.call(&ctx(), input.clone()).await.unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{input}");
        }
    }
}
