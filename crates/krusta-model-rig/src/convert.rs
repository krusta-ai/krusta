//! Conversions between Krusta's model wire types and Rig's.
//!
//! Krusta types in, Krusta types out: nothing here is public. The rules:
//!
//! - Every Krusta [`ContentPart`] that Rig can carry is converted. A part Rig cannot carry
//!   in that position (a tool call in a user message, an image in a system message, a part
//!   added to Krusta after this adapter was written) is an error, never silently dropped.
//! - `ModelSettings::stop` goes to Rig's portable `GenerationOptions::stop`. Rig maps it to
//!   each wire's native field (`stop_sequences` for Anthropic, `stop` for Chat Completions,
//!   `stopSequences` for Gemini). A wire that has none (OpenAI's Responses API) refuses it
//!   under Rig's default `OnUnsupported::Error`, which surfaces as
//!   [`ErrorCode::Unsupported`]: the request is never sent without its stop sequences.
//! - `ToolSpec::output_schema` is not sent: no provider takes a tool's output schema.
//! - A tool's input schema and the request's output schema are sent without a root
//!   `$schema` keyword (schemars adds one). It only names the JSON Schema dialect, and
//!   providers take it unevenly: Rig's own tool schemas leave it out, and Anthropic's
//!   encoder strips it. `$defs` and `$ref` are kept: Rig sends Gemini tool schemas as
//!   `parametersJsonSchema` (and output schemas as `responseJsonSchema`), which take
//!   full JSON Schema with `$defs`/`$ref`, as OpenAI and Anthropic do.
//! - On the way back, provider items with no Krusta equivalent are left out of the
//!   assistant message: redacted reasoning (it has no text) and Rig's opaque provider items
//!   (for example a hosted tool's bookkeeping). In a stream, images are left out too, as
//!   [`ModelEvent`] has no image event (the trait's own replay drops them the same way).

use std::collections::HashMap;
use std::sync::Arc;

use krusta_core::connector::{FinishReason, ModelEvent, ModelRequest, ModelResponse};
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::message::{ContentPart, MediaSource, Message, Role};
use krusta_core::run::Usage;
use krusta_core::tool::ToolSpec;
use krusta_core::{Error, ErrorCode, Result};
use rig_core::ProviderError;
use rig_core::completion::{self as rig, CompletionRequest, CompletionResponse, ToolDefinition};
use rig_core::message::{
    AssistantContent, AssistantMessage, CallId, DocumentSourceKind, Image, ImageMediaType,
    MimeType, Reasoning, ToolCall, ToolFunction, ToolResult, ToolResultContent, UserContent,
};
use rig_core::serde_json::Value;
use rig_core::streaming::{Item, StreamEvent};

/// MIME type reported for a returned image whose media type the provider did not state.
const UNKNOWN_MEDIA_TYPE: &str = "application/octet-stream";

// ---------------------------------------------------------------------------------------
// Request: Krusta -> Rig
// ---------------------------------------------------------------------------------------

/// Builds the Rig request for `request`.
///
/// Fails with `invalid_input` when the request cannot be expressed (no messages, an empty
/// message, a part in the wrong role, a tool result without its call, a non-JSON-Schema
/// output schema), and with `unsupported` for a part this adapter does not know.
pub(crate) fn to_rig_request(request: &ModelRequest) -> Result<CompletionRequest> {
    if request.messages.is_empty() {
        return Err(Error::invalid_input(
            "a model request needs at least one message",
        ));
    }
    let mut history = Vec::with_capacity(request.messages.len() + 1);
    if let Some(system) = &request.system {
        history.push(Arc::new(rig::Message::system(system.clone())));
    }
    let mut calls = HashMap::new();
    for message in &request.messages {
        history.push(Arc::new(to_rig_message(message, &mut calls)?));
    }

    // `CompletionRequest` is `#[non_exhaustive]`: start from a one-message request and
    // replace its public fields.
    let mut out = CompletionRequest::new(rig::Message::user(String::new()));
    out.chat_history = history;
    out.tools = request
        .tools
        .iter()
        .map(|spec| to_rig_tool(spec).map(Arc::new))
        .collect::<Result<_>>()?;
    out.output_schema = request
        .output_schema
        .clone()
        .map(to_rig_schema)
        .transpose()?;
    let settings = &request.settings;
    out.temperature = settings.temperature.map(to_f64).transpose()?;
    out.max_tokens = settings.max_output_tokens.map(u64::from);
    if !settings.stop.is_empty() {
        out = out.stop(settings.stop.iter().cloned());
    }
    Ok(out)
}

/// The tool names of the calls seen so far, by call id, so tool results (which Rig
/// addresses by call id *and* tool name) can name their tool.
type CallNames = HashMap<ToolCallId, ToolName>;

fn to_rig_message(message: &Message, calls: &mut CallNames) -> Result<rig::Message> {
    if message.content.is_empty() {
        return Err(Error::invalid_input(format!(
            "message `{}` has no content",
            message.id
        )));
    }
    match message.role {
        Role::System => {
            let text = message
                .content
                .iter()
                .map(|part| match part {
                    ContentPart::Text { text } => Ok(text.as_str()),
                    other => Err(misplaced(other, Role::System)),
                })
                .collect::<Result<Vec<_>>>()?
                .concat();
            Ok(rig::Message::system(text))
        }
        Role::User | Role::Tool => {
            let content = message
                .content
                .iter()
                .map(|part| to_user_content(part, message.role, calls))
                .collect::<Result<_>>()?;
            Ok(rig::Message::User { content })
        }
        Role::Assistant => {
            let content = message
                .content
                .iter()
                .map(|part| to_assistant_content(part, calls))
                .collect::<Result<_>>()?;
            Ok(rig::Message::Assistant(AssistantMessage::new(content)))
        }
    }
}

fn to_user_content(part: &ContentPart, role: Role, calls: &CallNames) -> Result<UserContent> {
    match (part, role) {
        (ContentPart::Text { text }, Role::User) => Ok(UserContent::text(text.clone())),
        (ContentPart::Image { media_type, source }, Role::User) => {
            Ok(UserContent::Image(to_rig_image(media_type, source)?))
        }
        (
            ContentPart::ToolResult {
                call_id,
                output,
                is_error,
            },
            Role::User | Role::Tool,
        ) => {
            let name = calls.get(call_id).ok_or_else(|| {
                Error::invalid_input(format!(
                    "tool result for call `{call_id}` has no matching tool call earlier in the conversation"
                ))
            })?;
            Ok(UserContent::ToolResult(ToolResult {
                call: CallId::from_wire(call_id.as_str()),
                name: to_rig_tool_name(name)?,
                content: vec![to_tool_result_content(output)],
                is_error: *is_error,
            }))
        }
        (
            ContentPart::Text { .. }
            | ContentPart::Image { .. }
            | ContentPart::Reasoning { .. }
            | ContentPart::ToolCall { .. },
            _,
        ) => Err(misplaced(part, role)),
        _ => Err(unknown_part(part)),
    }
}

fn to_assistant_content(part: &ContentPart, calls: &mut CallNames) -> Result<AssistantContent> {
    match part {
        ContentPart::Text { text } => Ok(AssistantContent::text(text.clone())),
        ContentPart::Reasoning { text } => {
            Ok(AssistantContent::Reasoning(Reasoning::new(text.clone())))
        }
        ContentPart::Image { media_type, source } => {
            Ok(AssistantContent::Image(to_rig_image(media_type, source)?))
        }
        ContentPart::ToolCall {
            call_id,
            name,
            arguments,
        } => {
            calls.insert(call_id.clone(), name.clone());
            Ok(AssistantContent::ToolCall(ToolCall::new(
                CallId::from_wire(call_id.as_str()),
                ToolFunction::new(to_rig_tool_name(name)?, arguments.clone()),
            )))
        }
        ContentPart::ToolResult { .. } => Err(misplaced(part, Role::Assistant)),
        _ => Err(unknown_part(part)),
    }
}

/// A tool's output: a JSON string is sent as literal text, anything else as JSON.
fn to_tool_result_content(output: &Value) -> ToolResultContent {
    match output {
        Value::String(text) => ToolResultContent::text(text.clone()),
        other => ToolResultContent::json(other.clone()),
    }
}

fn to_rig_image(media_type: &str, source: &MediaSource) -> Result<Image> {
    let parsed = ImageMediaType::from_mime_type(media_type).ok_or_else(|| {
        Error::unsupported(format!(
            "image media type `{media_type}` is not supported by rig"
        ))
    })?;
    let data = match source {
        MediaSource::Url { url } => DocumentSourceKind::url(url.clone()),
        MediaSource::Base64 { data } => DocumentSourceKind::base64(data.clone()),
        MediaSource::Blob { .. } => {
            return Err(Error::unsupported(
                "images stored as blob references are not resolved by this adapter yet",
            ));
        }
        // `Unknown` and sources added later: their content cannot be sent.
        _ => {
            return Err(Error::unsupported(
                "image source of an unknown type cannot be sent to the model",
            ));
        }
    };
    Ok(Image {
        data,
        media_type: Some(parsed),
        ..Image::default()
    })
}

fn to_rig_tool(spec: &ToolSpec) -> Result<ToolDefinition> {
    Ok(ToolDefinition::new(
        to_rig_tool_name(&spec.name)?,
        spec.description.clone(),
        without_meta_schema(spec.input_schema.clone()),
    ))
}

/// `schema` without its root `$schema` keyword, the other keys in their order.
fn without_meta_schema(mut schema: Value) -> Value {
    if let Value::Object(root) = &mut schema {
        root.retain(|key, _| key != "$schema");
    }
    schema
}

fn to_rig_tool_name(name: &ToolName) -> Result<rig_core::message::ToolName> {
    // A Krusta `ToolName` is never empty, so this only fails if the rules diverge.
    rig_core::message::ToolName::new(name.as_str())
        .map_err(|err| Error::invalid_input(format!("tool name `{name}`: {err}")).with_source(err))
}

fn to_rig_schema(schema: Value) -> Result<rig_core::schemars::Schema> {
    rig_core::schemars::Schema::try_from(without_meta_schema(schema)).map_err(|err| {
        Error::invalid_input(format!(
            "output_schema must be a JSON Schema object or boolean: {err}"
        ))
        .with_source(err)
    })
}

/// `f32` to `f64` through its shortest decimal form, so `0.7` is sent as `0.7` and not as
/// `0.699999988079071`.
fn to_f64(value: f32) -> Result<f64> {
    if !value.is_finite() {
        return Err(Error::invalid_input(format!(
            "temperature must be a finite number, got {value}"
        )));
    }
    Ok(value
        .to_string()
        .parse::<f64>()
        .unwrap_or_else(|_| f64::from(value)))
}

fn misplaced(part: &ContentPart, role: Role) -> Error {
    Error::invalid_input(format!(
        "a {} part cannot appear in a {} message",
        part_name(part),
        role_name(role)
    ))
}

fn unknown_part(part: &ContentPart) -> Error {
    Error::unsupported(format!(
        "content part {} is not supported by the rig adapter",
        part_name(part)
    ))
}

/// The part's wire tag (its `type` field), read without serializing the part.
const fn part_name(part: &ContentPart) -> &'static str {
    match part {
        ContentPart::Text { .. } => "text",
        ContentPart::Reasoning { .. } => "reasoning",
        ContentPart::Image { .. } => "image",
        ContentPart::ToolCall { .. } => "tool_call",
        ContentPart::ToolResult { .. } => "tool_result",
        // `ContentPart` is non-exhaustive: a new variant needs its tag here.
        _ => "unknown",
    }
}

const fn role_name(role: Role) -> &'static str {
    match role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    }
}

// ---------------------------------------------------------------------------------------
// Response: Rig -> Krusta
// ---------------------------------------------------------------------------------------

/// Builds the Krusta response for a complete Rig response, moving its content.
///
/// A response Rig marks as failed (`CompletionResponse::error`, for example a reply that
/// ended inside a tool call or without a finish reason) is an [`ErrorCode::Model`] error,
/// except when the provider filtered the content: that is reported as
/// [`FinishReason::ContentFilter`].
pub(crate) fn from_rig_response(response: CompletionResponse) -> Result<ModelResponse> {
    let finish_reason = finish_reason_of(&response)?;
    let usage = from_rig_usage(&response.usage);
    let content = response
        .choice
        .into_iter()
        .filter_map(|part| from_assistant_content(part).transpose())
        .collect::<Result<_>>()?;
    Ok(ModelResponse {
        message: Message::new(Role::Assistant, content),
        finish_reason,
        usage,
    })
}

/// The finish reason of a whole response, or the failure it reports.
fn finish_reason_of(response: &CompletionResponse) -> Result<FinishReason> {
    let reported = response.finish_reason();
    if matches!(reported, Some(rig::FinishReason::ContentFilter)) {
        return Ok(FinishReason::ContentFilter);
    }
    if let Some(error) = &response.error {
        return Err(Error::model(error.clone()));
    }
    let has_tool_call = response.tool_calls().next().is_some();
    Ok(from_rig_finish_reason(reported.as_ref(), has_tool_call))
}

/// Maps Rig's finish reason. With none reported, a reply holding a tool call stopped to
/// call it, and any other reply stopped naturally.
pub(crate) fn from_rig_finish_reason(
    reason: Option<&rig::FinishReason>,
    has_tool_call: bool,
) -> FinishReason {
    match reason {
        Some(rig::FinishReason::Stop) | None if has_tool_call => FinishReason::ToolCalls,
        Some(rig::FinishReason::Stop) | None => FinishReason::Stop,
        Some(rig::FinishReason::Length) => FinishReason::Length,
        Some(rig::FinishReason::ToolCalls) => FinishReason::ToolCalls,
        Some(rig::FinishReason::ContentFilter) => FinishReason::ContentFilter,
        Some(_) => FinishReason::Other,
    }
}

/// Rig's usage, with unreported counters as zero.
pub(crate) fn from_rig_usage(usage: &rig::Usage) -> Usage {
    Usage {
        input_tokens: usage.input_tokens.unwrap_or_default(),
        output_tokens: usage.output_tokens.unwrap_or_default(),
    }
}

/// One assistant block as a Krusta part; `None` for blocks Krusta has no part for.
fn from_assistant_content(content: AssistantContent) -> Result<Option<ContentPart>> {
    Ok(match content {
        AssistantContent::Text(text) => Some(ContentPart::text(text.text)),
        AssistantContent::Reasoning(reasoning) if reasoning.redacted => None,
        AssistantContent::Reasoning(reasoning) => Some(ContentPart::Reasoning {
            text: reasoning.text,
        }),
        AssistantContent::ToolCall(call) => {
            let (call_id, name, arguments) = from_rig_tool_call(call)?;
            Some(ContentPart::ToolCall {
                call_id,
                name,
                arguments,
            })
        }
        AssistantContent::Image(image) => Some(from_rig_image(image)?),
        _ => None,
    })
}

/// A Rig tool call as the call id, tool name and arguments of a Krusta tool call.
///
/// Arguments the model sent that are not a JSON object are passed on as the JSON string
/// the model wrote, so the tool reports them as invalid and the model can retry.
fn from_rig_tool_call(call: ToolCall) -> Result<(ToolCallId, ToolName, Value)> {
    let call_id = ToolCallId::try_from(call.id.wire().as_ref()).map_err(|err| {
        Error::model(format!(
            "the provider returned an unusable tool call id: {err}"
        ))
        .with_source(err)
    })?;
    let name = ToolName::try_from(String::from(call.function.name)).map_err(|err| {
        Error::model(format!(
            "the provider returned an unusable tool name: {err}"
        ))
        .with_source(err)
    })?;
    let arguments = match call.function.invalid_arguments {
        Some(raw) => Value::String(raw),
        None => Value::Object(call.function.arguments),
    };
    Ok((call_id, name, arguments))
}

fn from_rig_image(image: Image) -> Result<ContentPart> {
    let source = match image.data {
        DocumentSourceKind::Url(url) => MediaSource::Url { url },
        DocumentSourceKind::Base64(data) => MediaSource::Base64 { data },
        _ => {
            return Err(Error::unsupported(
                "the provider returned an image as raw bytes or a file id, which Krusta cannot represent",
            ));
        }
    };
    let media_type = image
        .media_type
        .as_ref()
        .map_or(UNKNOWN_MEDIA_TYPE, MimeType::to_mime_type)
        .to_owned();
    Ok(ContentPart::Image { media_type, source })
}

// ---------------------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------------------

/// Maps a Rig failure to a Krusta error, keeping it as the source.
///
/// | Rig | Krusta |
/// |---|---|
/// | rejected credentials, HTTP 401/403 | `unauthorized` |
/// | HTTP 429 | `rate_limited` |
/// | stalled stream, HTTP 408/504 | `timeout` |
/// | option the wire refuses | `unsupported` |
/// | request that cannot be built, bad URL, HTTP 400/404/413/422 | `invalid_input` |
/// | other retryable failures (transport, 5xx, cut-off reply) | `backend` |
/// | anything else | `model` |
///
/// A transport failure that carries a Krusta error (an Entra ID credential that failed
/// inside the HTTP middleware) keeps that error's code and message: a credential's
/// `unauthorized`, `rate_limited` or `timeout` is not turned into `model` or `backend`.
pub(crate) fn from_provider_error(error: ProviderError) -> Error {
    if let Some(inner) = carried_krusta_error(&error) {
        return Error::new(inner.code(), inner.message()).with_source(error);
    }
    let code = match &error {
        ProviderError::InvalidAuthentication(_) => ErrorCode::Unauthorized,
        ProviderError::UnsupportedOption(_) => ErrorCode::Unsupported,
        ProviderError::Request(_) | ProviderError::Url(_) => ErrorCode::InvalidInput,
        ProviderError::Stalled(_) => ErrorCode::Timeout,
        _ => match error
            .provider_response_status()
            .map(|status| status.as_u16())
        {
            Some(401 | 403) => ErrorCode::Unauthorized,
            Some(429) => ErrorCode::RateLimited,
            Some(408 | 504) => ErrorCode::Timeout,
            Some(400 | 404 | 413 | 422) => ErrorCode::InvalidInput,
            _ if error.is_retryable() => ErrorCode::Backend,
            _ => ErrorCode::Model,
        },
    };
    Error::new(code, error.to_string()).with_source(error)
}

/// The Krusta error a transport failure wraps, if any: the first one in the `source()`
/// chain of [`ProviderError::Http`]. (`ProviderError::source` does not expose the
/// transport error, so the walk starts at it.)
fn carried_krusta_error(error: &ProviderError) -> Option<&Error> {
    let ProviderError::Http(http) = error else {
        return None;
    };
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(&**http);
    while let Some(current) = next {
        if let Some(found) = current.downcast_ref::<Error>() {
            return Some(found);
        }
        next = current.source();
    }
    None
}

// ---------------------------------------------------------------------------------------
// Streaming
// ---------------------------------------------------------------------------------------

/// The Krusta event for one Rig stream item, if any.
///
/// Text and reasoning fragments pass through. Rig already buffers a tool call's argument
/// fragments into the call that ends its part, so only that `End` becomes a
/// [`ModelEvent::ToolCall`]: consumers see whole calls. Part starts, other part ends
/// (their text was already streamed) and payloads Rig does not model yield nothing.
pub(crate) fn from_stream_item(item: Item<StreamEvent>) -> Result<Option<ModelEvent>> {
    let Item::Event(event) = item else {
        return Ok(None);
    };
    Ok(match event {
        StreamEvent::Text { text, .. } if !text.is_empty() => Some(ModelEvent::TextDelta { text }),
        StreamEvent::Reasoning { text, .. } if !text.is_empty() => {
            Some(ModelEvent::ReasoningDelta { text })
        }
        StreamEvent::End {
            content: AssistantContent::ToolCall(call),
            ..
        } => {
            let (call_id, name, arguments) = from_rig_tool_call(call)?;
            Some(ModelEvent::ToolCall {
                call_id,
                name,
                arguments,
            })
        }
        _ => None,
    })
}

/// The closing [`ModelEvent::Finish`] for a stream Rig folded into `response`.
pub(crate) fn finish_event(response: &CompletionResponse) -> Result<ModelEvent> {
    Ok(ModelEvent::Finish {
        finish_reason: finish_reason_of(response)?,
        usage: from_rig_usage(&response.usage),
    })
}

#[cfg(test)]
mod tests;
