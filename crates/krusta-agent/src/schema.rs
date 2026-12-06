//! How `generate_as` gives a model its output schema: as `ModelRequest::output_schema`, as
//! instructions in the system prompt or the last user message, or as a `final_answer` tool.

use krusta_core::connector::ModelRequest;
use krusta_core::id::ToolName;
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::tool::ToolSpec;
use serde_json::{Map, Value, json};

use crate::options::{SchemaFormat, SchemaInjection};

/// Deepest nesting the compact sketch follows, a guard for the stack; recursive types are
/// cut at their first repeat instead.
const MAX_SKETCH_DEPTH: usize = 64;

/// The synthetic tool of [`SchemaInjection::FinalAnswerTool`].
pub(crate) const FINAL_ANSWER_TOOL: ToolName = ToolName::from_static("final_answer");

/// What [`SchemaPrompt::apply`] added to a request, for [`SchemaPrompt::restore`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[must_use]
pub(crate) struct Applied {
    /// Index of the message that got an extra instructions part.
    inline: Option<usize>,
    /// Whether the `final_answer` tool spec was pushed onto `request.tools`.
    tool: bool,
}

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
    /// What it added to the messages and tools is taken out by [`restore`](Self::restore).
    pub(crate) fn apply(&self, system: Option<&str>, request: &mut ModelRequest) -> Applied {
        request.system = system.map(str::to_owned);
        request.output_schema = None;
        match self.injection {
            SchemaInjection::Auto | SchemaInjection::Native => {
                // Wrapped as `{ value }` when the root is not an object: strict providers
                // require an object root.
                request.output_schema = Some(self.tool_schema());
                Applied::default()
            }
            SchemaInjection::System => {
                request.system = Some(append(system, &self.instructions()));
                Applied::default()
            }
            SchemaInjection::FinalAnswerTool => {
                request.system = Some(append(
                    system,
                    &format!(
                        "When you have the final answer, give it by calling the \
                         `{FINAL_ANSWER_TOOL}` tool, and give it only that way."
                    ),
                ));
                request.tools.push(ToolSpec {
                    name: FINAL_ANSWER_TOOL,
                    description: "Gives the final answer. Its arguments are the answer.".to_owned(),
                    input_schema: self.tool_schema(),
                    output_schema: None,
                    requires_approval: false,
                });
                Applied {
                    inline: None,
                    tool: true,
                }
            }
            SchemaInjection::LastUserMessage => {
                let Some(index) = request.messages.iter().rposition(|m| m.role == Role::User)
                else {
                    // No user message to carry it: the system instructions do.
                    request.system = Some(append(system, &self.instructions()));
                    return Applied::default();
                };
                request.messages[index]
                    .content
                    .push(ContentPart::text(format!("\n\n{}", self.instructions())));
                Applied {
                    inline: Some(index),
                    tool: false,
                }
            }
        }
    }

    /// Removes what [`apply`](Self::apply) added to the messages and tools, so the stored
    /// conversation and tool list never hold them.
    pub(crate) fn restore(request: &mut ModelRequest, applied: Applied) {
        if let Some(message) = applied
            .inline
            .and_then(|index| request.messages.get_mut(index))
        {
            message.content.pop();
        }
        if applied.tool {
            request.tools.pop();
        }
    }

    /// Whether the request carries a wrapped `{ value }` schema as `output_schema`, so its
    /// answer is unwrapped (see [`unwrap_answer`](Self::unwrap_answer)).
    pub(crate) fn wraps_output_schema(&self) -> bool {
        matches!(
            self.injection,
            SchemaInjection::Auto | SchemaInjection::Native
        ) && self.wraps()
    }

    /// The answer text to parse: with a wrapped `output_schema`, the `value` of an answer
    /// whose JSON (bare or fenced) is an object with the single key `value`; otherwise
    /// `text` as it is (also a model that answered the bare value anyway).
    pub(crate) fn unwrap_answer(&self, text: String) -> String {
        if !self.wraps_output_schema() {
            return text;
        }
        match crate::structured::parse::<Value>(&text) {
            Ok(Value::Object(mut object)) if object.len() == 1 => match object.remove("value") {
                Some(value) => value.to_string(),
                None => text,
            },
            _ => text,
        }
    }

    /// Whether the model answers by calling the `final_answer` tool.
    pub(crate) fn answers_with_tool(&self) -> bool {
        self.injection == SchemaInjection::FinalAnswerTool
    }

    /// The answer `message` gives through the `final_answer` tool, as JSON text; `None`
    /// in other modes or when it does not call the tool.
    pub(crate) fn final_answer(&self, message: &Message) -> Option<String> {
        if !self.answers_with_tool() {
            return None;
        }
        message.content.iter().find_map(|part| match part {
            ContentPart::ToolCall {
                name, arguments, ..
            } if *name == FINAL_ANSWER_TOOL => Some(if self.wraps() {
                arguments.get("value").unwrap_or(&Value::Null).to_string()
            } else {
                arguments.to_string()
            }),
            _ => None,
        })
    }

    /// Whether the schema is not an object and the tool takes it as `{ value: ... }`
    /// (providers require an object for a tool's arguments).
    fn wraps(&self) -> bool {
        self.schema.get("type").and_then(Value::as_str) != Some("object")
    }

    /// The `final_answer` tool's input schema, and the native `output_schema`: the schema,
    /// wrapped as `{ value }` when its root is not an object.
    fn tool_schema(&self) -> Value {
        if !self.wraps() {
            return self.schema.clone();
        }
        let mut value = self.schema.clone();
        // `$ref`s point at the root's `$defs`: keep them at the new root. A `$ref` to the
        // root itself (`#`, a recursive type) now means `value`.
        let mut defs = value.as_object_mut().and_then(|o| o.remove("$defs"));
        retarget_root_refs(&mut value);
        if let Some(defs) = defs.as_mut() {
            retarget_root_refs(defs);
        }
        let mut wrapper = json!({
            "type": "object",
            "properties": {"value": value},
            "required": ["value"],
        });
        if let (Some(defs), Some(object)) = (defs, wrapper.as_object_mut()) {
            object.insert("$defs".to_owned(), defs);
        }
        wrapper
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

/// Rewrites every `{"$ref": "#"}` in `schema` to point at `#/properties/value`, where the
/// wrapped root now lives.
fn retarget_root_refs(schema: &mut Value) {
    match schema {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if key == "$ref" && value.as_str() == Some("#") {
                    *value = Value::String("#/properties/value".to_owned());
                } else {
                    retarget_root_refs(value);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(retarget_root_refs),
        _ => {}
    }
}

/// The `tool` message that closes an assistant message which called `final_answer`, so the
/// transcript stays valid: `final_answer` is acknowledged as received (whether it parses
/// is decided after), any other call in the same message is reported as not run.
pub(crate) fn final_answer_results(message: &Message) -> Message {
    let results = message
        .content
        .iter()
        .filter_map(|part| match part {
            ContentPart::ToolCall { call_id, name, .. } => Some(if *name == FINAL_ANSWER_TOOL {
                ContentPart::ToolResult {
                    call_id: call_id.clone(),
                    output: json!({"status": "received"}),
                    is_error: false,
                }
            } else {
                ContentPart::ToolResult {
                    call_id: call_id.clone(),
                    output: json!({"error": {
                        "code": "cancelled",
                        "message": "not run: the final answer was given",
                    }}),
                    is_error: true,
                }
            }),
            _ => None,
        })
        .collect();
    Message::new(Role::Tool, results)
}

fn append(system: Option<&str>, instructions: &str) -> String {
    match system {
        Some(system) => format!("{system}\n\n{instructions}"),
        None => instructions.to_owned(),
    }
}

/// A short, TypeScript-like sketch of a JSON Schema, such as
/// `{ city: string, celsius?: number, tags: string[] }`. A `$ref` back to a definition that
/// is already being written (a recursive type) is written as its name.
pub(crate) fn sketch(schema: &Value) -> String {
    let defs = schema
        .get("$defs")
        .or_else(|| schema.get("definitions"))
        .and_then(Value::as_object);
    Sketcher {
        root: schema,
        defs,
        path: Vec::new(),
    }
    .sketch(schema, 0)
}

/// State of one [`sketch`]: the definitions and the `$ref` names on the current path.
struct Sketcher<'a> {
    /// The whole schema, which a `$ref` of `#` points back to (a recursive root type).
    root: &'a Value,
    defs: Option<&'a Map<String, Value>>,
    path: Vec<&'a str>,
}

impl<'a> Sketcher<'a> {
    fn sketch(&mut self, schema: &'a Value, depth: usize) -> String {
        if depth > MAX_SKETCH_DEPTH {
            return "any".to_owned();
        }
        let Some(object) = schema.as_object() else {
            // `true` accepts anything; `false` nothing, which no answer can match anyway.
            return "any".to_owned();
        };
        if object.get("$ref").and_then(Value::as_str) == Some("#") {
            // Only the root's own fields can point back to it: it is being written.
            return self
                .root
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("Self")
                .to_owned();
        }
        if let Some(target) = object.get("$ref").and_then(Value::as_str) {
            let name = target.rsplit('/').next().unwrap_or(target);
            if self.path.contains(&name) {
                return name.to_owned();
            }
            let Some(def) = self.defs.and_then(|defs| defs.get(name)) else {
                return "any".to_owned();
            };
            self.path.push(name);
            let sketch = self.sketch(def, depth + 1);
            self.path.pop();
            return sketch;
        }
        if let Some(value) = object.get("const") {
            return value.to_string();
        }
        if let Some(values) = object.get("enum").and_then(Value::as_array) {
            return union(values.iter().map(Value::to_string));
        }
        for key in ["anyOf", "oneOf", "allOf"] {
            if let Some(variants) = object.get(key).and_then(Value::as_array) {
                let parts: Vec<String> =
                    variants.iter().map(|v| self.sketch(v, depth + 1)).collect();
                return if key == "allOf" {
                    parts
                        .iter()
                        .map(|p| {
                            if is_compound(p) {
                                format!("({p})")
                            } else {
                                p.clone()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(" & ")
                } else {
                    union(parts.into_iter())
                };
            }
        }
        match object.get("type") {
            Some(Value::Array(types)) => {
                let parts: Vec<String> = types
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|t| self.sketch_type(t, object, depth))
                    .collect();
                union(parts.into_iter())
            }
            Some(Value::String(t)) => self.sketch_type(t, object, depth),
            _ if object.contains_key("properties") => self.sketch_type("object", object, depth),
            _ => "any".to_owned(),
        }
    }

    fn sketch_type(&mut self, kind: &str, object: &'a Map<String, Value>, depth: usize) -> String {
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
                // Sorted by name, whether or not `serde_json` keeps insertion order (its
                // `preserve_order` feature may be on in the build).
                let mut properties: Vec<(&String, &Value)> = properties.iter().collect();
                properties.sort_unstable_by_key(|(name, _)| *name);
                let fields: Vec<String> = properties
                    .into_iter()
                    .map(|(name, field)| {
                        let optional = if required.contains(&name.as_str()) {
                            ""
                        } else {
                            "?"
                        };
                        format!("{name}{optional}: {}", self.sketch(field, depth + 1))
                    })
                    .collect();
                format!("{{ {} }}", fields.join(", "))
            }
            "array" => {
                let item = object
                    .get("items")
                    .map_or_else(|| "any".to_owned(), |items| self.sketch(items, depth + 1));
                if is_compound(&item) {
                    format!("({item})[]")
                } else {
                    format!("{item}[]")
                }
            }
            "integer" | "number" | "string" | "boolean" | "null" => kind.to_owned(),
            _ => "any".to_owned(),
        }
    }
}

/// Whether `sketch` is a union or intersection outside any braces, which needs parentheses
/// before `[]`.
fn is_compound(sketch: &str) -> bool {
    let mut depth = 0_i32;
    let mut chars = sketch.chars().peekable();
    let mut in_string = false;
    while let Some(c) = chars.next() {
        match c {
            '"' => in_string = !in_string,
            '\\' if in_string => {
                chars.next();
            }
            '{' | '(' if !in_string => depth += 1,
            '}' | ')' if !in_string => depth -= 1,
            '|' | '&' if !in_string && depth == 0 => return true,
            _ => {}
        }
    }
    false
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

    #[test]
    fn unwrap_answer_takes_only_a_single_value_key() {
        let schema = crate::structured::output_schema::<Vec<i64>>();
        let auto = SchemaPrompt::new(schema.clone(), SchemaInjection::Auto, SchemaFormat::Full);
        let unwrap = |text: &str| auto.unwrap_answer(text.to_owned());
        assert_eq!(unwrap(r#"{"value": [1]}"#), "[1]");
        assert_eq!(unwrap("Here:\n```json\n{\"value\": [2]}\n```"), "[2]");
        assert_eq!(
            unwrap(r#"{"value": [1], "x": 2}"#),
            r#"{"value": [1], "x": 2}"#
        );
        assert_eq!(unwrap("[3]"), "[3]");
        let system = SchemaPrompt::new(schema, SchemaInjection::System, SchemaFormat::Full);
        assert_eq!(
            system.unwrap_answer(r#"{"value": [1]}"#.to_owned()),
            r#"{"value": [1]}"#,
            "instructions are not wrapped"
        );
    }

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
            // Fields are sorted by name.
            r#"{ celsius?: number | null, city: string, days: { max: integer }[], sky: "Clear" | "Cloudy", tags: string[] }"#
        );
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Deep {
        a: Option<A>,
        days: Vec<Option<Day>>,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct A {
        b: Option<B>,
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct B {
        c: Option<Day>,
    }

    #[test]
    fn sketch_keeps_deep_types_and_parenthesizes_array_unions() {
        let schema = crate::structured::output_schema::<Deep>();
        assert_eq!(
            sketch(&schema),
            "{ a?: { b?: { c?: { max: integer } | null } | null } | null, \
             days: ({ max: integer } | null)[] }"
        );
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    struct Comment {
        text: String,
        replies: Vec<Comment>,
    }

    #[test]
    fn sketch_names_a_recursive_root_type() {
        let schema = crate::structured::output_schema::<Comment>();
        assert_eq!(sketch(&schema), "{ replies: Comment[], text: string }");
    }

    #[test]
    fn sketch_stops_at_recursive_types() {
        let schema = serde_json::json!({
            "$ref": "#/$defs/Node",
            "$defs": {"Node": {"type": "object", "properties": {"next": {"$ref": "#/$defs/Node"}}}}
        });
        assert_eq!(sketch(&schema), "{ next?: Node }");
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
        assert_eq!(inline.inline, Some(0));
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
    fn last_user_message_injection_without_a_user_message_uses_the_system_prompt() {
        let prompt = SchemaPrompt::new(
            serde_json::json!({"type": "integer"}),
            SchemaInjection::LastUserMessage,
            SchemaFormat::Compact,
        );
        let mut request = request();
        request.messages.remove(0);
        let inline = prompt.apply(Some("Be brief."), &mut request);
        assert_eq!(inline, Applied::default());
        assert_eq!(
            request.system.as_deref(),
            Some(
                "Be brief.\n\nAnswer with only a JSON value of this shape (`?` marks optional \
                 fields), without any other text:\ninteger"
            )
        );
    }

    #[test]
    fn final_answer_tool_wraps_non_objects_and_is_restored() {
        let schema = crate::structured::output_schema::<Vec<Day>>();
        let prompt =
            SchemaPrompt::new(schema, SchemaInjection::FinalAnswerTool, SchemaFormat::Full);
        let mut request = request();
        let applied = prompt.apply(None, &mut request);
        assert!(request.output_schema.is_none());
        assert!(
            request
                .system
                .as_deref()
                .unwrap()
                .contains("`final_answer`")
        );
        let spec = &request.tools[0];
        assert_eq!(spec.name, FINAL_ANSWER_TOOL);
        assert_eq!(spec.input_schema["type"], "object");
        assert_eq!(spec.input_schema["required"], serde_json::json!(["value"]));
        assert!(
            spec.input_schema["$defs"]["Day"].is_object(),
            "$defs stay at the root"
        );
        SchemaPrompt::restore(&mut request, applied);
        assert_eq!(request.tools.len(), 0);

        let call = Message::new(
            Role::Assistant,
            vec![
                ContentPart::ToolCall {
                    call_id: krusta_core::id::ToolCallId::try_from("c1").unwrap(),
                    name: FINAL_ANSWER_TOOL,
                    arguments: serde_json::json!({"value": [{"max": 30}]}),
                },
                ContentPart::ToolCall {
                    call_id: krusta_core::id::ToolCallId::try_from("c2").unwrap(),
                    name: ToolName::from_static("lookup"),
                    arguments: serde_json::json!({}),
                },
            ],
        );
        assert_eq!(
            prompt.final_answer(&call).as_deref(),
            Some(r#"[{"max":30}]"#)
        );
        let results = final_answer_results(&call);
        assert_eq!(results.role, Role::Tool);
        assert!(matches!(
            &results.content[..],
            [
                ContentPart::ToolResult {
                    is_error: false,
                    ..
                },
                ContentPart::ToolResult { is_error: true, .. }
            ]
        ));
    }

    #[derive(JsonSchema)]
    #[expect(dead_code, reason = "only its schema is used")]
    enum Tree {
        Leaf(i32),
        Node(Vec<Tree>),
    }

    #[test]
    fn a_wrapped_recursive_root_points_back_at_value() {
        let schema = crate::structured::output_schema::<Tree>();
        assert!(schema.to_string().contains(r##""$ref":"#""##), "{schema}");
        let prompt =
            SchemaPrompt::new(schema, SchemaInjection::FinalAnswerTool, SchemaFormat::Full);
        let wrapped = prompt.tool_schema().to_string();
        assert!(!wrapped.contains(r##""$ref":"#""##), "{wrapped}");
        assert!(
            wrapped.contains(r##""$ref":"#/properties/value""##),
            "{wrapped}"
        );
    }

    #[test]
    fn only_auto_falls_back_once() {
        let schema = serde_json::json!({"type": "integer"});
        let mut auto = SchemaPrompt::new(schema.clone(), SchemaInjection::Auto, SchemaFormat::Full);
        assert!(auto.fall_back());
        assert!(!auto.fall_back());
        let mut request = request();
        let _applied = auto.apply(None, &mut request);
        assert!(request.output_schema.is_none());
        assert!(request.system.unwrap().contains("JSON Schema"));
        let mut native = SchemaPrompt::new(schema, SchemaInjection::Native, SchemaFormat::Full);
        assert!(!native.fall_back());
    }
}
