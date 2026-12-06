//! Helpers for structured output (`Agent::generate_as`).

use krusta_core::message::Message;
use krusta_core::{Error, ErrorCode};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde_json::Value;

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

/// Instructions that replace `output_schema` for providers that do not support it.
pub(crate) fn fallback_instructions(schema: &Value) -> String {
    format!(
        "Answer with only a JSON value that matches this JSON Schema, without any other \
         text:\n{schema}"
    )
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
    Error::new(
        ErrorCode::Model,
        format!(
            "the model's answer does not match the output schema: {err}; raw answer: {}{ellipsis}",
            &raw[..end]
        ),
    )
    .with_source(err)
}

/// The span-safe form of [`invalid_output`], for the run's trace: no raw answer and no
/// serde message (which can quote values of the answer), only where parsing stopped.
pub(crate) fn invalid_output_for_trace(err: &serde_json::Error) -> Error {
    Error::new(
        ErrorCode::Model,
        format!(
            "the model's answer does not match the output schema (line {}, column {})",
            err.line(),
            err.column()
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(err.code(), ErrorCode::Model);
        assert!(err.message().len() < MAX_RAW_IN_ERROR + 200);
        assert!(err.message().ends_with('…'));
    }
}
