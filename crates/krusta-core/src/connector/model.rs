use async_trait::async_trait;
use futures_core::stream::BoxStream;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Result;
use crate::id::{ToolCallId, ToolName};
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

/// Generation settings. `None` means "provider default".
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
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
    /// Anything else the provider reports.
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
    /// The answer is complete. Always the last event.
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

    /// Streams the answer. The stream ends after exactly one [`ModelEvent::Finish`].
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
            _ => None,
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
