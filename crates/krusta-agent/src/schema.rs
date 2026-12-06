//! How `generate_as` gives a model its output schema: as `ModelRequest::output_schema` or
//! as instructions in the system prompt or the last user message.

use krusta_core::connector::ModelRequest;
use krusta_core::message::{ContentPart, Role};
use serde_json::{Map, Value};

use crate::options::{SchemaFormat, SchemaInjection};

/// Deepest nesting the compact sketch follows; deeper (or recursive) types become `any`.
const MAX_SKETCH_DEPTH: usize = 8;

/// The output schema of one run (or one structuring call) and how it is sent.
#[derive(Debug, Clone)]
pub(crate) struct SchemaPrompt {
    schema: Value,
    injection: SchemaInjection,
    format: SchemaFormat,
}

impl SchemaPrompt {
    pub(crate) fn new(schema: Value, injection: SchemaInjection, format: SchemaFormat) -> Self {
        Self {
            schema,
            injection,
            format,
        }
    }

    /// Puts the schema into `request`, whose system instructions are reset to `system`.
    /// Returns the index of the message that got an extra instructions part, for
    /// [`restore`](Self::restore).
    pub(crate) fn apply(&self, system: Option<&str>, request: &mut ModelRequest) -> Option<usize> {
        request.system = system.map(str::to_owned);
        request.output_schema = None;
        match self.injection {
            SchemaInjection::Auto | SchemaInjection::Native => {
                request.output_schema = Some(self.schema.clone());
                None
            }
            SchemaInjection::System => {
                request.system = Some(append(system, &self.instructions()));
                None
            }
            SchemaInjection::LastUserMessage => {
                let Some(index) = request.messages.iter().rposition(|m| m.role == Role::User)
                else {
                    // No user message to carry it: the system instructions do.
                    request.system = Some(append(system, &self.instructions()));
                    return None;
                };
                request.messages[index]
                    .content
                    .push(ContentPart::text(format!("\n\n{}", self.instructions())));
                Some(index)
            }
        }
    }

    /// Removes the part [`apply`](Self::apply) added to a message, so the stored
    /// conversation never holds the schema instructions.
    pub(crate) fn restore(request: &mut ModelRequest, inline: Option<usize>) {
        if let Some(message) = inline.and_then(|index| request.messages.get_mut(index)) {
            message.content.pop();
        }
    }

    /// After an `unsupported` answer to a request: switches `Auto` to `System` and returns
    /// `true` (send again), once. Any other mode returns `false` (the error stands).
    pub(crate) fn fall_back(&mut self) -> bool {
        if self.injection == SchemaInjection::Auto {
            self.injection = SchemaInjection::System;
            true
        } else {
            false
        }
    }

    /// The instructions that carry the schema when it is not sent natively.
    pub(crate) fn instructions(&self) -> String {
        match self.format {
            SchemaFormat::Full => format!(
                "Answer with only a JSON value that matches this JSON Schema, without any \
                 other text:\n{}",
                self.schema
            ),
            SchemaFormat::Compact => format!(
                "Answer with only a JSON value of this shape (`?` marks optional fields), \
                 without any other text:\n{}",
                sketch(&self.schema)
            ),
        }
    }
}

fn append(system: Option<&str>, instructions: &str) -> String {
    match system {
        Some(system) => format!("{system}\n\n{instructions}"),
        None => instructions.to_owned(),
    }
}

/// A short, TypeScript-like sketch of a JSON Schema, such as
/// `{ city: string, celsius?: number, tags: string[] }`.
pub(crate) fn sketch(schema: &Value) -> String {
    let defs = schema
        .get("$defs")
        .or_else(|| schema.get("definitions"))
        .and_then(Value::as_object);
    sketch_at(schema, defs, 0)
}

fn sketch_at(schema: &Value, defs: Option<&Map<String, Value>>, depth: usize) -> String {
    if depth > MAX_SKETCH_DEPTH {
        return "any".to_owned();
    }
    let Some(object) = schema.as_object() else {
        // `true` accepts anything; `false` nothing, which no answer can match anyway.
        return "any".to_owned();
    };
    if let Some(target) = object.get("$ref").and_then(Value::as_str) {
        let name = target.rsplit('/').next().unwrap_or(target);
        return defs
            .and_then(|defs| defs.get(name))
            .map_or_else(|| "any".to_owned(), |def| sketch_at(def, defs, depth + 1));
    }
    if let Some(value) = object.get("const") {
        return value.to_string();
    }
    if let Some(values) = object.get("enum").and_then(Value::as_array) {
        return union(values.iter().map(Value::to_string));
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(variants) = object.get(key).and_then(Value::as_array) {
            let parts = variants.iter().map(|v| sketch_at(v, defs, depth + 1));
            return if key == "allOf" {
                parts.collect::<Vec<_>>().join(" & ")
            } else {
                union(parts)
            };
        }
    }
    match object.get("type") {
        Some(Value::Array(types)) => union(
            types
                .iter()
                .filter_map(Value::as_str)
                .map(|t| sketch_type(t, object, defs, depth)),
        ),
        Some(Value::String(t)) => sketch_type(t, object, defs, depth),
        _ if object.contains_key("properties") => sketch_type("object", object, defs, depth),
        _ => "any".to_owned(),
    }
}

fn sketch_type(
    kind: &str,
    object: &Map<String, Value>,
    defs: Option<&Map<String, Value>>,
    depth: usize,
) -> String {
    match kind {
        "object" => {
            let Some(properties) = object.get("properties").and_then(Value::as_object) else {
                return "object".to_owned();
            };
            let required: Vec<&str> = object
                .get("required")
                .and_then(Value::as_array)
                .map(|r| r.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let fields: Vec<String> = properties
                .iter()
                .map(|(name, field)| {
                    let optional = if required.contains(&name.as_str()) {
                        ""
                    } else {
                        "?"
                    };
                    format!("{name}{optional}: {}", sketch_at(field, defs, depth + 1))
                })
                .collect();
            format!("{{ {} }}", fields.join(", "))
        }
        "array" => {
            let item = object.get("items").map_or_else(
                || "any".to_owned(),
                |items| sketch_at(items, defs, depth + 1),
            );
            if item.contains(' ') && !item.starts_with('{') {
                format!("({item})[]")
            } else {
                format!("{item}[]")
            }
        }
        "integer" | "number" | "string" | "boolean" | "null" => kind.to_owned(),
        _ => "any".to_owned(),
    }
}

fn union(parts: impl Iterator<Item = String>) -> String {
    let parts: Vec<String> = parts.collect();
    if parts.is_empty() {
        "any".to_owned()
    } else {
        parts.join(" | ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::message::Message;
    use schemars::JsonSchema;

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Weather {
        city: String,
        celsius: Option<f64>,
        tags: Vec<String>,
        sky: Sky,
        days: Vec<Day>,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    enum Sky {
        Clear,
        Cloudy,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Day {
        max: i32,
    }

    fn request() -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![Message::user("Weather?"), Message::assistant("...")],
            tools: Vec::new(),
            output_schema: None,
            settings: krusta_core::connector::ModelSettings::default(),
        }
    }

    #[test]
    fn sketch_follows_refs_options_enums_and_arrays() {
        let schema = crate::structured::output_schema::<Weather>();
        assert_eq!(
            sketch(&schema),
            // Fields come in the order of `serde_json::Map`: sorted by name.
            r#"{ celsius?: number | null, city: string, days: { max: integer }[], sky: "Clear" | "Cloudy", tags: string[] }"#
        );
    }

    #[test]
    fn sketch_stops_at_recursive_types() {
        let schema = serde_json::json!({
            "$ref": "#/$defs/Node",
            "$defs": {"Node": {"type": "object", "properties": {"next": {"$ref": "#/$defs/Node"}}}}
        });
        assert!(sketch(&schema).contains("any"));
    }

    #[test]
    fn last_user_message_injection_is_restored() {
        let prompt = SchemaPrompt::new(
            serde_json::json!({"type": "integer"}),
            SchemaInjection::LastUserMessage,
            SchemaFormat::Full,
        );
        let mut request = request();
        let inline = prompt.apply(Some("Be brief."), &mut request);
        assert_eq!(inline, Some(0));
        assert_eq!(request.system.as_deref(), Some("Be brief."));
        assert!(request.output_schema.is_none());
        assert!(
            request.messages[0]
                .text()
                .starts_with("Weather?\n\nAnswer with only")
        );
        SchemaPrompt::restore(&mut request, inline);
        assert_eq!(request.messages[0].text(), "Weather?");
    }

    #[test]
    fn only_auto_falls_back_once() {
        let schema = serde_json::json!({"type": "integer"});
        let mut auto = SchemaPrompt::new(schema.clone(), SchemaInjection::Auto, SchemaFormat::Full);
        assert!(auto.fall_back());
        assert!(!auto.fall_back());
        let mut request = request();
        auto.apply(None, &mut request);
        assert!(request.output_schema.is_none());
        assert!(request.system.unwrap().contains("JSON Schema"));
        let mut native = SchemaPrompt::new(schema, SchemaInjection::Native, SchemaFormat::Full);
        assert!(!native.fall_back());
    }
}
