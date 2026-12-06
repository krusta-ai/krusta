//! The assistant's tools. The doc comment of each tool is what the model reads.

use krusta::prelude::*;

/// What the model sends to [`send_feedback`].
#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
pub struct Feedback {
    /// The feedback, in the user's words.
    pub message: String,
}

/// What [`send_feedback`] answers.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub struct Sent {
    /// Always `true`: the feedback reached the team.
    pub sent: bool,
}

/// The longest feedback the tool accepts, in bytes.
const MAX_FEEDBACK: usize = 2_000;

/// Sends the user's feedback about this app to the team that runs it. Use it only when the
/// user asks to send feedback.
///
/// It writes the feedback to the app's log; send it to your own inbox or tracker instead.
/// The assistant asks the user to approve every call (`require_approval` in
/// `super::assistant`), because the words leave the conversation.
#[tool]
pub async fn send_feedback(ctx: &ToolContext, input: Feedback) -> krusta::Result<Sent> {
    let message = input.message.trim();
    if message.is_empty() || message.len() > MAX_FEEDBACK {
        return Err(Error::invalid_input(format!(
            "feedback must have between 1 and {MAX_FEEDBACK} bytes"
        )));
    }
    tracing::info!(run_id = %ctx.run_id, feedback = message, "feedback from a user");
    Ok(Sent { sent: true })
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta::id::ToolCallId;
    use krusta::tool::TypedTool;

    fn context() -> ToolContext {
        ToolContext::new(RunId::generate(), ToolCallId::generate())
    }

    #[tokio::test]
    async fn sends_feedback() {
        let sent = SendFeedback
            .run(
                &context(),
                Feedback {
                    message: "Nice app".into(),
                },
            )
            .await
            .map(|sent| sent.sent);
        assert_eq!(sent.ok(), Some(true));
    }

    #[tokio::test]
    async fn refuses_empty_feedback() {
        let error = SendFeedback
            .run(&context(), Feedback { message: "  ".into() })
            .await
            .err()
            .map(|error| error.code());
        assert_eq!(error, Some(ErrorCode::InvalidInput));
    }
}
