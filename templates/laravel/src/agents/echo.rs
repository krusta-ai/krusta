//! A model that repeats the user's last message, word by word, so the app runs without an
//! API key. Set `KRUSTA_MODEL` to a real model for real answers.
//!
//! A message such as `/send_feedback {"message": "Nice app"}` makes it call that tool with
//! those arguments, so tools and their approvals can be tried (and tested) without a model.

use futures_util::stream::{self, BoxStream, StreamExt};
use krusta::connector::{FinishReason, ModelEvent, ModelInfo, ModelRequest, ModelResponse};
use krusta::id::ToolCallId;
use krusta::prelude::*;
use krusta::run::Usage;
use serde_json::Value;

/// Repeats the text of the user's last message, or calls the tool it names after a `/`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Echo;

/// What the model answers.
enum Reply {
    Text(String),
    Call { name: ToolName, arguments: Value },
}

impl Echo {
    fn reply(request: &ModelRequest) -> Reply {
        let Some(last) = request.messages.last() else {
            return Reply::Text(String::new());
        };
        if last.role == Role::Tool {
            return Reply::Text(Self::describe_results(last));
        }
        let text = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == Role::User)
            .map(Message::text)
            .unwrap_or_default();
        Self::tool_call(request, &text).unwrap_or(Reply::Text(text))
    }

    /// `/<tool> <JSON arguments>`, when the request offers that tool.
    fn tool_call(request: &ModelRequest, text: &str) -> Option<Reply> {
        let command = text.trim().strip_prefix('/')?;
        let (name, arguments) = command.split_once(char::is_whitespace).unwrap_or((command, ""));
        let tool = request.tools.iter().find(|tool| tool.name.as_str() == name)?;
        let arguments = match arguments.trim() {
            "" => Value::Object(serde_json::Map::new()),
            json => match serde_json::from_str(json) {
                Ok(arguments) => arguments,
                Err(error) => return Some(Reply::Text(format!("The arguments are not JSON: {error}"))),
            },
        };
        Some(Reply::Call {
            name: tool.name.clone(),
            arguments,
        })
    }

    fn describe_results(message: &Message) -> String {
        message
            .content
            .iter()
            .filter_map(|part| match part {
                ContentPart::ToolResult { output, is_error, .. } if *is_error => {
                    let reason = output.pointer("/error/message").and_then(Value::as_str);
                    Some(format!(
                        "The tool failed: {}",
                        reason.map_or_else(|| output.to_string(), str::to_owned)
                    ))
                }
                ContentPart::ToolResult { output, .. } => Some(format!("The tool answered: {output}")),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn usage(answer: &str) -> Usage {
        let words = u64::try_from(answer.split_whitespace().count()).unwrap_or(u64::MAX);
        Usage {
            input_tokens: words,
            output_tokens: words,
        }
    }
}

#[async_trait]
impl ModelProvider for Echo {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "echo".into(),
            model: "echo".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> krusta::Result<ModelResponse> {
        Ok(match Self::reply(request) {
            Reply::Text(answer) => ModelResponse {
                usage: Self::usage(&answer),
                message: Message::assistant(answer),
                finish_reason: FinishReason::Stop,
            },
            Reply::Call { name, arguments } => ModelResponse {
                usage: Usage::default(),
                message: Message::new(
                    Role::Assistant,
                    vec![ContentPart::ToolCall {
                        call_id: ToolCallId::generate(),
                        name,
                        arguments,
                    }],
                ),
                finish_reason: FinishReason::ToolCalls,
            },
        })
    }

    /// One text delta per word, the way a real model streams its answer.
    async fn stream(&self, request: &ModelRequest) -> krusta::Result<BoxStream<'static, krusta::Result<ModelEvent>>> {
        let (events, finish_reason, usage) = match Self::reply(request) {
            Reply::Text(answer) => {
                let usage = Self::usage(&answer);
                let deltas: Vec<_> = answer
                    .split_inclusive(' ')
                    .map(|word| Ok(ModelEvent::TextDelta { text: word.to_owned() }))
                    .collect();
                (deltas, FinishReason::Stop, usage)
            }
            Reply::Call { name, arguments } => {
                let call = ModelEvent::ToolCall {
                    call_id: ToolCallId::generate(),
                    name,
                    arguments,
                };
                (vec![Ok(call)], FinishReason::ToolCalls, Usage::default())
            }
        };
        let finish = ModelEvent::Finish { finish_reason, usage };
        Ok(stream::iter(events).chain(stream::once(async { Ok(finish) })).boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(text: &str) -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![Message::user(text)],
            tools: Vec::new(),
            output_schema: None,
            settings: Default::default(),
        }
    }

    #[tokio::test]
    async fn streams_the_users_words_back() {
        let events: Vec<_> = Echo.stream(&request("hello there")).await.unwrap().collect().await;
        let text: String = events
            .iter()
            .filter_map(|event| match event {
                Ok(ModelEvent::TextDelta { text }) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "hello there");
        assert!(matches!(events.last(), Some(Ok(ModelEvent::Finish { .. }))));
    }

    #[tokio::test]
    async fn calls_the_tool_a_slash_names() {
        let mut request = request(r#"/send_feedback {"message": "Nice app"}"#);
        request.tools = vec![crate::agents::SendFeedback.spec()];
        let events: Vec<_> = Echo.stream(&request).await.unwrap().collect().await;
        assert!(matches!(
            events.first(),
            Some(Ok(ModelEvent::ToolCall { name, arguments, .. }))
                if name.as_str() == "send_feedback" && arguments["message"] == "Nice app"
        ));
        assert!(matches!(
            events.last(),
            Some(Ok(ModelEvent::Finish {
                finish_reason: FinishReason::ToolCalls,
                ..
            }))
        ));
    }

    #[tokio::test]
    async fn repeats_a_slash_that_names_no_tool() {
        let answer = Echo.generate(&request("/unknown hi")).await.unwrap();
        assert_eq!(answer.message.text(), "/unknown hi");
    }
}
