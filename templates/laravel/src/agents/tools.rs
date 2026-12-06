//! The assistant's tools. The doc comment of each tool is what the model reads.

use krusta::prelude::*;

/// The feedback to send.
#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
pub struct Feedback {
    /// The feedback, in the user's words.
    pub message: String,
}

/// The answer when the feedback was sent.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub struct Sent {
    /// `true`: the team received the feedback.
    pub sent: bool,
}

/// The longest feedback the tool accepts, in bytes.
const MAX_FEEDBACK: usize = 2_000;

// The doc comment below is the tool's description for the model, so notes for developers go
// here: this writes the feedback to the app's log (send it to your inbox or tracker instead),
// tagged with the signed-in user, their tenant and the conversation's resource,
// `users.krusta_resource`. A resource id is scoped by its owner (user and tenant), so log all
// three: the resource alone does not say who wrote it. `assistant` asks the user to approve
// every call, because the words leave the conversation.

/// Sends the user's feedback about this app to the team that runs it. Use it only when the
/// user asks to send feedback.
#[tool]
pub async fn send_feedback(ctx: &ToolContext, input: Feedback) -> krusta::Result<Sent> {
    let message = input.message.trim();
    if message.is_empty() || message.len() > MAX_FEEDBACK {
        return Err(Error::invalid_input(format!(
            "feedback must have between 1 and {MAX_FEEDBACK} bytes"
        )));
    }
    let resource = ctx.resource_id.as_ref().map(ToString::to_string);
    let user = ctx
        .request
        .caller
        .principal
        .as_ref()
        .and_then(|p| p.user_id())
        .map(ToString::to_string);
    let tenant = ctx.request.caller.scope.tenant_id.as_str();
    tracing::info!(
        run_id = %ctx.run_id,
        user,
        tenant,
        resource,
        feedback = message,
        "feedback from a user"
    );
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
