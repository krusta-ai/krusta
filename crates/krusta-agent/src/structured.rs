//! Helpers for structured output (`Agent::generate_as`).

use krusta_core::connector::{ModelRequest, ModelResponse, ModelSettings};
use krusta_core::message::{ContentPart, Message};
use krusta_core::run::Usage;
use krusta_core::{Error, ErrorCode, Result};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde_json::Value;

use std::sync::Arc;

use crate::input::AgentInput;
use crate::options::{GenerateOptions, StructuringInput, StructuringModel};
use crate::output::{AgentOutput, InvalidAnswer, Structured};
<<<<<<< HEAD
use crate::schema::SchemaPrompt;
=======
>>>>>>> origin/main
use crate::trace::{RunTracer, SpanError};

/// System instructions of a structuring call without its own.
const STRUCTURING_INSTRUCTIONS: &str = "You convert another assistant's answer into a JSON \
     value that matches the requested JSON Schema. Use only information from the answer \
     and the conversation; do not add facts.";

/// Longest raw answer, in bytes, quoted in an invalid-output error.
const MAX_RAW_IN_ERROR: usize = 2048;

/// The JSON Schema of `T`, without the `$schema` meta key (providers reject it).
pub(crate) fn output_schema<T: JsonSchema>() -> Value {
    let mut schema = schemars::schema_for!(T).to_value();
    if let Some(object) = schema.as_object_mut() {
        object.remove("$schema");
    }
    schema
}

/// Parses the model's answer as `T`. Accepts bare JSON or a fenced code block.
pub(crate) fn parse<T: DeserializeOwned>(text: &str) -> Result<T, serde_json::Error> {
    let trimmed = text.trim();
    match serde_json::from_str(trimmed) {
        Ok(value) => Ok(value),
        Err(err) => match fenced(trimmed) {
            Some(inner) => serde_json::from_str(inner),
            None => Err(err),
        },
    }
}

/// The content of the first ```` ``` ```` block in `text`, without its language tag.
fn fenced(text: &str) -> Option<&str> {
    let start = text.find("```")?;
    let after = &text[start + 3..];
    // Skip the language tag (` ```json `) up to the end of the line.
    let body = &after[after.find('\n')? + 1..];
    let end = body.find("```")?;
    Some(body[..end].trim())
}

/// The user message that asks the model to fix an invalid answer.
pub(crate) fn retry_message(err: &serde_json::Error) -> Message {
    Message::user(format!(
        "Your previous answer is not valid for the requested JSON Schema: {err}. Answer \
         again with only a JSON value that matches the schema."
    ))
}

/// The error returned when no attempt produced a valid answer.
pub(crate) fn invalid_output(err: serde_json::Error, raw: &str) -> Error {
    let mut end = raw.len().min(MAX_RAW_IN_ERROR);
    while !raw.is_char_boundary(end) {
        end -= 1;
    }
    let ellipsis = if end < raw.len() { "…" } else { "" };
    Error::model(format!(
        "the model's answer does not match the output schema: {err}; raw answer: {}{ellipsis}",
        &raw[..end]
    ))
    .with_source(err)
}

/// The structured-output half of one `generate_as` run: schema, retries, fallback,
/// structuring model and the trace error to report.
pub(crate) struct OutputJob<T> {
<<<<<<< HEAD
    /// The schema and how it is sent (to the agent's model, or to the structuring model).
    schema: SchemaPrompt,
=======
    schema: Value,
>>>>>>> origin/main
    /// Corrections left.
    pub(crate) retries: u32,
    fallback: Option<T>,
    structuring: Option<StructuringModel>,
    /// The run's input, kept for a structuring model that sees the history.
    history: Option<Vec<Message>>,
    /// The run's tracer, once the run started.
    pub(crate) tracer: Option<Arc<RunTracer>>,
    /// The trace's error when the run's own error quotes the model's answer.
    pub(crate) trace_error: Option<SpanError<'static>>,
}

impl<T: JsonSchema + DeserializeOwned> OutputJob<T> {
    /// Takes the structured-output settings out of `options`.
    pub(crate) fn new(
        options: &mut GenerateOptions,
        input: &AgentInput,
        fallback: Option<T>,
    ) -> Self {
        let structuring = options.structuring.take();
        let history = structuring
            .as_ref()
            .filter(|s| s.input == StructuringInput::Conversation)
            .map(|_| input.messages().to_vec());
        Self {
<<<<<<< HEAD
            schema: SchemaPrompt::new(
                output_schema::<T>(),
                options.schema_injection,
                options.schema_format,
            ),
=======
            schema: output_schema::<T>(),
>>>>>>> origin/main
            retries: options.structured_retries,
            fallback,
            structuring,
            history,
            tracer: None,
            trace_error: None,
        }
    }

<<<<<<< HEAD
    /// The schema of the agent's own requests: none with a structuring model, which
    /// answers in prose and leaves the schema to the structuring call.
    pub(crate) fn agent_schema(&self) -> Option<SchemaPrompt> {
=======
    /// The `output_schema` of the agent's own requests: none with a structuring model,
    /// which answers in prose and leaves the schema to the structuring call.
    pub(crate) fn agent_schema(&self) -> Option<Value> {
>>>>>>> origin/main
        self.structuring.is_none().then(|| self.schema.clone())
    }

    pub(crate) fn has_structuring_model(&self) -> bool {
        self.structuring.is_some()
    }

    pub(crate) fn has_fallback(&self) -> bool {
        self.fallback.is_some()
    }

    /// Asks the structuring model to turn `output`'s answer into `T`, adding its usage to
    /// the run's. Called only when [`has_structuring_model`](Self::has_structuring_model).
    pub(crate) async fn structure(
        &mut self,
        output: &mut AgentOutput,
    ) -> Result<std::result::Result<T, (serde_json::Error, String)>> {
        let Some(structuring) = &self.structuring else {
            return Err(Error::internal(
                "generate_as: structuring without a structuring model",
            ));
        };
        let transcript = self.history.take().map(|mut history| {
            // The final answer is quoted on its own: leave it out of the transcript.
            let new = output.messages.len().saturating_sub(1);
            history.extend(output.messages.iter().take(new).cloned());
            transcript(&history)
        });
        let attempt = structure::<T>(
            structuring,
<<<<<<< HEAD
            self.schema.clone(),
=======
            &self.schema,
>>>>>>> origin/main
            transcript.as_deref(),
            &output.text,
            self.retries,
            self.tracer.as_deref(),
        )
        .await?;
        output.run.usage += attempt.usage;
        Ok(attempt.result)
    }

    /// Ends a completed run whose last answer did not parse: the fallback value when one
    /// is configured, otherwise the invalid-output error.
    pub(crate) fn give_up(
        &mut self,
        err: serde_json::Error,
        text: &str,
        output: AgentOutput,
    ) -> Result<Structured<T>> {
        let Some(value) = self.fallback.take() else {
            return Err(self.invalid(err, text));
        };
        if let Some(tracer) = &self.tracer {
            tracer.record_output_fallback();
        }
        Ok(Structured {
            value,
            output,
            invalid: Some(InvalidAnswer::from_parse_error(&err)),
        })
    }

    /// The invalid-output error, recording its fixed trace error.
    pub(crate) fn invalid(&mut self, err: serde_json::Error, text: &str) -> Error {
        self.trace_error = Some(SpanError::InvalidOutput {
            line: err.line(),
            column: err.column(),
        });
        invalid_output(err, text)
    }
}

/// What a [`structure`] call produced.
pub(crate) struct Attempt<T> {
    /// The value, or the parse error of the last attempt and its raw text.
    pub(crate) result: std::result::Result<T, (serde_json::Error, String)>,
    /// Usage of every structuring call.
    pub(crate) usage: Usage,
}

/// Asks the structuring model to turn `answer` into `T`, retrying up to `retries` times
<<<<<<< HEAD
/// after an answer that does not parse. The schema goes in as `schema` says, with the same
/// `Auto` fallback as the agent's own model. Each call is a `chat` span of the run's trace.
pub(crate) async fn structure<T: DeserializeOwned>(
    structuring: &StructuringModel,
    mut schema: SchemaPrompt,
=======
/// after an answer that does not parse. Falls back to schema-in-instructions once when the
/// provider answers `unsupported` to `output_schema`, like the agent's own model. Each call
/// is a `chat` span of the run's trace.
pub(crate) async fn structure<T: DeserializeOwned>(
    structuring: &StructuringModel,
    schema: &Value,
>>>>>>> origin/main
    transcript: Option<&str>,
    answer: &str,
    mut retries: u32,
    tracer: Option<&RunTracer>,
) -> Result<Attempt<T>> {
    let system = structuring
        .instructions
        .clone()
        .unwrap_or_else(|| STRUCTURING_INSTRUCTIONS.to_owned());
    let prompt = match transcript {
        Some(transcript) => format!(
            "Conversation so far:\n\n{transcript}\n\nConvert this final answer into the JSON \
             value:\n\n{answer}"
        ),
        None => format!("Convert this answer into the JSON value:\n\n{answer}"),
    };
    let mut request = ModelRequest {
<<<<<<< HEAD
        system: None,
        messages: vec![Message::user(prompt)],
        tools: Vec::new(),
        output_schema: None,
=======
        system: Some(system),
        messages: vec![Message::user(prompt)],
        tools: Vec::new(),
        output_schema: Some(schema.clone()),
>>>>>>> origin/main
        settings: ModelSettings::default(),
    };
    let mut usage = Usage::default();
    loop {
<<<<<<< HEAD
        let mut inline = schema.apply(Some(&system), &mut request);
        let mut response = call(structuring, &request, tracer).await;
        if let Err(err) = &response
            && err.code() == ErrorCode::Unsupported
            && schema.fall_back()
        {
            SchemaPrompt::restore(&mut request, inline);
            inline = schema.apply(Some(&system), &mut request);
            response = call(structuring, &request, tracer).await;
        }
        SchemaPrompt::restore(&mut request, inline);
=======
        let mut response = call(structuring, &request, tracer).await;
        if let Err(err) = &response
            && err.code() == ErrorCode::Unsupported
            && request.output_schema.is_some()
        {
            request.output_schema = None;
            let system = request.system.take().unwrap_or_default();
            request.system = Some(format!("{system}\n\n{}", fallback_instructions(schema)));
            response = call(structuring, &request, tracer).await;
        }
>>>>>>> origin/main
        let response = response?;
        usage += response.usage;
        let text = response.message.text();
        match parse::<T>(&text) {
            Ok(value) => {
                return Ok(Attempt {
                    result: Ok(value),
                    usage,
                });
            }
            Err(err) if retries > 0 => {
                retries -= 1;
                request.messages.push(response.message);
                request.messages.push(retry_message(&err));
            }
            Err(err) => {
                return Ok(Attempt {
                    result: Err((err, text)),
                    usage,
                });
            }
        }
    }
}

/// `messages` as a plain-text transcript, one `role: content` block per message. Tool calls
/// and results become text so the structuring request carries no tool parts (providers
/// reject those in a request without tools); reasoning is left out.
fn transcript(messages: &[Message]) -> String {
    let blocks: Vec<String> = messages
        .iter()
        .map(|message| {
            let parts: Vec<String> = message
                .content
                .iter()
                .filter_map(|part| match part {
                    ContentPart::Text { text } => Some(text.clone()),
                    ContentPart::ToolCall {
                        name, arguments, ..
                    } => Some(format!("[call to tool `{name}` with {arguments}]")),
                    ContentPart::ToolResult {
                        output, is_error, ..
                    } => Some(if *is_error {
                        format!("[tool error: {output}]")
                    } else {
                        format!("[tool result: {output}]")
                    }),
                    ContentPart::Image { .. } => Some("[image]".to_owned()),
                    _ => None,
                })
                .collect();
            format!("{}: {}", message.role.as_str(), parts.join("\n"))
        })
        .collect();
    blocks.join("\n\n")
}

/// One structuring call, in a `chat` span when tracing.
async fn call(
    structuring: &StructuringModel,
    request: &ModelRequest,
    tracer: Option<&RunTracer>,
) -> Result<ModelResponse> {
    let span = tracer.map(|tracer| (tracer, tracer.start_chat(&structuring.model.info())));
    let result = structuring.model.generate(request).await;
    if let Some((tracer, span_id)) = span {
        tracer.end_chat(&span_id, result.as_ref().map(|r| r.usage));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transcript_renders_tool_parts_as_text() {
        let call = Message::new(
            krusta_core::message::Role::Assistant,
            vec![
                ContentPart::Reasoning {
                    text: "hidden".into(),
                },
                ContentPart::ToolCall {
                    call_id: krusta_core::id::ToolCallId::try_from("c1").unwrap(),
                    name: krusta_core::id::ToolName::try_from("lookup").unwrap(),
                    arguments: serde_json::json!({"city": "Recife"}),
                },
            ],
        );
        let failed = Message::new(
            krusta_core::message::Role::Tool,
            vec![ContentPart::ToolResult {
                call_id: krusta_core::id::ToolCallId::try_from("c1").unwrap(),
                output: serde_json::json!("down"),
                is_error: true,
            }],
        );
        let text = transcript(&[Message::user("Weather?"), call, failed]);
        assert_eq!(
            text,
            "user: Weather?\n\nassistant: [call to tool `lookup` with {\"city\":\"Recife\"}]\n\n\
             tool: [tool error: \"down\"]"
        );
    }

    #[derive(Debug, PartialEq, serde::Deserialize, JsonSchema)]
    struct Point {
        x: i32,
    }

    #[test]
    fn parses_bare_and_fenced_json() {
        assert_eq!(parse::<Point>(" {\"x\": 1} ").unwrap(), Point { x: 1 });
        let fenced = "Here you go:\n```json\n{\"x\": 2}\n```\n";
        assert_eq!(parse::<Point>(fenced).unwrap(), Point { x: 2 });
        assert_eq!(
            parse::<Point>("```\n{\"x\": 3}\n```").unwrap(),
            Point { x: 3 }
        );
        assert!(parse::<Point>("no json").is_err());
    }

    #[test]
    fn schema_has_no_meta_key() {
        let schema = output_schema::<Point>();
        assert!(schema.get("$schema").is_none());
        assert_eq!(schema["properties"]["x"]["type"], "integer");
    }

    #[test]
    fn error_truncates_raw_text_on_a_char_boundary() {
        let raw = "é".repeat(MAX_RAW_IN_ERROR);
        let err = parse::<Point>(&raw).unwrap_err();
        let err = invalid_output(err, &raw);
        assert_eq!(err.code(), krusta_core::ErrorCode::Model);
        assert!(err.message().len() < MAX_RAW_IN_ERROR + 200);
        assert!(err.message().ends_with('…'));
    }
}
