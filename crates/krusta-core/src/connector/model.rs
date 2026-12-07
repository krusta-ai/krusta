use async_trait::async_trait;
use futures_core::stream::BoxStream;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::id::{ProviderName, ToolCallId, ToolName};
use crate::message::Message;
use crate::run::Usage;
use crate::tool::ToolSpec;

/// Which model answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ModelInfo {
    /// Provider, as in OpenTelemetry's `gen_ai.provider.name` (for example `anthropic`).
    pub provider: String,
    /// Model id, for example `claude-sonnet-5-5`.
    pub model: String,
}

impl ModelInfo {
    /// The provider as a [`ProviderName`], for example to key a rate limit on it.
    ///
    /// Fails with `model` when the provider reports a name that is not a valid
    /// [`ProviderName`]: the name comes from the model connector, not from the caller.
    ///
    /// ```
    /// use krusta_core::connector::ModelInfo;
    ///
    /// let info = ModelInfo { provider: "gcp.gemini".into(), model: "gemini-3-pro".into() };
    /// assert_eq!(info.provider_name()?.as_str(), "gcp.gemini");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn provider_name(&self) -> Result<ProviderName> {
        ProviderName::try_from(self.provider.as_str()).map_err(|err| {
            Error::model(format!(
                "model provider reported an invalid provider name {:?}",
                self.provider
            ))
            .with_source(err)
        })
    }
}

/// Generation settings. `None` means "provider default".
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ModelSettings {
    /// Sampling temperature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
    /// Maximum tokens to generate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    /// Sequences that stop generation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stop: Vec<String>,
}

impl ModelSettings {
    /// Sets the sampling temperature.
    ///
    /// ```
    /// use krusta_core::connector::ModelSettings;
    ///
    /// let settings = ModelSettings::default()
    ///     .with_temperature(0.2)
    ///     .with_max_output_tokens(512)
    ///     .with_stop(vec!["END".to_owned()]);
    /// assert_eq!(settings.temperature, Some(0.2));
    /// assert_eq!(settings.max_output_tokens, Some(512));
    /// ```
    #[must_use]
    pub fn with_temperature(mut self, temperature: f32) -> Self {
        self.temperature = Some(temperature);
        self
    }

    /// Sets the maximum number of tokens to generate.
    #[must_use]
    pub fn with_max_output_tokens(mut self, max_output_tokens: u32) -> Self {
        self.max_output_tokens = Some(max_output_tokens);
        self
    }

    /// Sets the sequences that stop generation.
    #[must_use]
    pub fn with_stop(mut self, stop: Vec<String>) -> Self {
        self.stop = stop;
        self
    }
}

/// One call to a model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ModelRequest {
    /// System instructions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// Conversation so far.
    pub messages: Vec<Message>,
    /// Tools the model may call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSpec>,
    /// When set, the answer must be JSON matching this schema (structured output).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    /// Generation settings.
    #[serde(default)]
    pub settings: ModelSettings,
}

/// Why the model stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FinishReason {
    /// Natural end of the answer.
    Stop,
    /// Hit `max_output_tokens`.
    Length,
    /// Wants tool results before continuing.
    ToolCalls,
    /// Blocked by the provider's safety filters.
    ContentFilter,
    /// Anything else the provider reports, and reasons added by newer versions.
    #[serde(other)]
    Other,
}

/// A complete model answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ModelResponse {
    /// The assistant message (text, reasoning, tool calls).
    pub message: Message,
    /// Why it stopped.
    pub finish_reason: FinishReason,
    /// Tokens used by this call.
    pub usage: Usage,
}

/// One chunk of a streamed model answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ModelEvent {
    /// Text to append.
    TextDelta {
        /// The text.
        text: String,
    },
    /// Reasoning to append.
    ReasoningDelta {
        /// The text.
        text: String,
    },
    /// A complete tool call. Providers that stream arguments in pieces are buffered by
    /// the adapter, so consumers only see whole calls.
    ToolCall {
        /// Call id.
        call_id: ToolCallId,
        /// Tool name.
        name: ToolName,
        /// Arguments.
        arguments: Value,
    },
    /// The answer is complete. Always the last event of a successful stream (see
    /// [`ModelProvider::stream`]).
    Finish {
        /// Why it stopped.
        finish_reason: FinishReason,
        /// Tokens used.
        usage: Usage,
    },
}

/// A language model.
///
/// Adapters wrap `rig-core` providers (Anthropic, OpenAI, Gemini, Ollama) and the
/// OpenAI-compatible endpoints (Cloudflare AI Gateway, Workers AI, Microsoft Foundry).
/// Keeping our own trait in front of Rig isolates users from Rig's 0.x API changes.
#[async_trait]
pub trait ModelProvider: Send + Sync {
    /// Provider and model id, used in traces.
    fn info(&self) -> ModelInfo;

    /// Generates a complete answer.
    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse>;

    /// Streams the answer. A successful stream ends after exactly one
    /// [`ModelEvent::Finish`], its last item. A stream that fails part-way ends instead with
    /// exactly one `Err` item and no `Finish`; nothing follows the error. An error before
    /// the first event may also be returned by this method itself.
    ///
    /// The default implementation calls [`generate`](Self::generate) and replays the result,
    /// so providers without streaming still work.
    async fn stream(
        &self,
        request: &ModelRequest,
    ) -> Result<BoxStream<'static, Result<ModelEvent>>> {
        let response = self.generate(request).await?;
        Ok(Box::pin(futures_util::stream::iter(
            replay(response).into_iter().map(Ok),
        )))
    }
}

/// Turns a complete response into the events a stream would have produced.
fn replay(response: ModelResponse) -> Vec<ModelEvent> {
    use crate::message::ContentPart;

    let mut events: Vec<ModelEvent> = response
        .message
        .content
        .into_iter()
        .filter_map(|part| match part {
            ContentPart::Text { text } => Some(ModelEvent::TextDelta { text }),
            ContentPart::Reasoning { text } => Some(ModelEvent::ReasoningDelta { text }),
            ContentPart::ToolCall {
                call_id,
                name,
                arguments,
            } => Some(ModelEvent::ToolCall {
                call_id,
                name,
                arguments,
            }),
            // Inputs to the model, not something it generates, so a stream never
            // carries them. Listed by name so a new part type shows up here.
            ContentPart::Image { .. } | ContentPart::ToolResult { .. } | ContentPart::Unknown => {
                None
            }
        })
        .collect();
    events.push(ModelEvent::Finish {
        finish_reason: response.finish_reason,
        usage: response.usage,
    });
    events
}

/// A model that turns text into vectors.
#[async_trait]
pub trait EmbeddingModel: Send + Sync {
    /// Provider and model id.
    fn info(&self) -> ModelInfo;
    /// Length of every vector this model returns.
    fn dimensions(&self) -> usize;
    /// Embeds each input. The output has the same length and order as `inputs`.
    async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{ContentPart, Role};
    use futures_util::StreamExt;

    #[test]
    fn provider_name_converts_the_reported_name() {
        for provider in ["gcp.gemini", "azure.ai.openai"] {
            let info = ModelInfo {
                provider: provider.into(),
                model: "m".into(),
            };
            assert_eq!(info.provider_name().unwrap().as_str(), provider);
        }
        let bad = ModelInfo {
            provider: "not a name".into(),
            model: "m".into(),
        };
        assert_eq!(
            bad.provider_name().unwrap_err().code(),
            crate::ErrorCode::Model
        );
    }

    struct Fixed;

    #[async_trait]
    impl ModelProvider for Fixed {
        fn info(&self) -> ModelInfo {
            ModelInfo {
                provider: "test".into(),
                model: "fixed".into(),
            }
        }

        async fn generate(&self, _request: &ModelRequest) -> Result<ModelResponse> {
            let content = vec![
                ContentPart::Reasoning {
                    text: "thinking".into(),
                },
                ContentPart::text("Hi"),
                ContentPart::ToolCall {
                    call_id: ToolCallId::try_from("c1")?,
                    name: ToolName::from_static("lookup"),
                    arguments: serde_json::json!({"q": 1}),
                },
            ];
            Ok(ModelResponse {
                message: Message::new(Role::Assistant, content),
                finish_reason: FinishReason::ToolCalls,
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 2,
                },
            })
        }
    }

    #[tokio::test]
    async fn default_stream_replays_generate_in_order() {
        let request = ModelRequest {
            system: None,
            messages: vec![Message::user("hello")],
            tools: Vec::new(),
            output_schema: None,
            settings: ModelSettings::default(),
        };
        let events: Vec<ModelEvent> = Fixed
            .stream(&request)
            .await
            .unwrap()
            .map(|event| event.unwrap())
            .collect()
            .await;
        assert_eq!(events.len(), 4);
        assert_eq!(
            events[0],
            ModelEvent::ReasoningDelta {
                text: "thinking".into()
            }
        );
        assert_eq!(events[1], ModelEvent::TextDelta { text: "Hi".into() });
        assert!(
            matches!(&events[2], ModelEvent::ToolCall { name, .. } if name.as_str() == "lookup")
        );
        assert_eq!(
            events[3],
            ModelEvent::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 2
                },
            }
        );
    }
}
