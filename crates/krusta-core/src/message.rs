//! Messages exchanged with models and stored in threads.

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::id::{MessageId, ToolCallId, ToolName};
use crate::time::Timestamp;

/// Who wrote a message. A closed set: `match` on it is exhaustive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Instructions from the application.
    System,
    /// The end user.
    User,
    /// The model.
    Assistant,
    /// Results of tool calls, sent back to the model.
    Tool,
}

impl Role {
    /// The wire name of the role, as in JSON.
    ///
    /// ```
    /// use krusta_core::message::Role;
    /// assert_eq!(Role::Assistant.as_str(), "assistant");
    /// ```
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

impl fmt::Display for Role {
    /// Writes the wire name, as [`Role::as_str`].
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Where the bytes of a media part come from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MediaSource {
    /// A URL the model provider can fetch.
    Url {
        /// The URL.
        url: String,
    },
    /// Inline data, base64-encoded.
    Base64 {
        /// The base64 data, without a `data:` prefix.
        data: String,
    },
}

/// One piece of a message. Messages are lists of parts, so text, images and tool calls can
/// be mixed in one turn.
///
/// On the wire the variant is the `type` field: `{"type": "text", "text": "Hi"}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ContentPart {
    /// Plain text.
    Text {
        /// The text.
        text: String,
    },
    /// Reasoning text the model chose to expose.
    Reasoning {
        /// The reasoning text.
        text: String,
    },
    /// An image.
    Image {
        /// MIME type, for example `image/png`.
        media_type: String,
        /// Where the image is.
        source: MediaSource,
    },
    /// The model asks to call a tool.
    ToolCall {
        /// Id used to match the result.
        call_id: ToolCallId,
        /// Tool to call.
        name: ToolName,
        /// Arguments, as JSON matching the tool's input schema.
        arguments: Value,
    },
    /// The result of a tool call.
    ToolResult {
        /// Id of the call this answers.
        call_id: ToolCallId,
        /// Output, as JSON. On failure, an error description.
        output: Value,
        /// `true` when the tool failed. The model sees the failure and may retry.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_error: bool,
    },
    /// A part type added by a newer version of the protocol, read by an older reader.
    ///
    /// Its content is lost, so it must never be stored or forwarded, and servers reject it
    /// in input. It exists only so old clients do not fail on new servers.
    #[serde(other)]
    Unknown,
}

impl ContentPart {
    /// A text part.
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    /// The text of a `Text` part, `None` for other parts.
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text { text } => Some(text),
            _ => None,
        }
    }
}

/// A message in a thread.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Message {
    /// Unique id.
    pub id: MessageId,
    /// Author.
    pub role: Role,
    /// Ordered parts.
    pub content: Vec<ContentPart>,
    /// When the message was created.
    pub created_at: Timestamp,
    /// Free-form application data. Not sent to the model.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl Message {
    /// A new message with a generated id and the current time.
    pub fn new(role: Role, content: Vec<ContentPart>) -> Self {
        Self {
            id: MessageId::generate(),
            role,
            content,
            created_at: Timestamp::now(),
            metadata: Map::new(),
        }
    }

    /// A user message with one text part.
    ///
    /// ```
    /// use krusta_core::message::{Message, Role};
    ///
    /// let msg = Message::user("Olá!");
    /// assert_eq!(msg.role, Role::User);
    /// assert_eq!(msg.text(), "Olá!");
    /// ```
    pub fn user(text: impl Into<String>) -> Self {
        Self::new(Role::User, vec![ContentPart::text(text)])
    }

    /// An assistant message with one text part.
    pub fn assistant(text: impl Into<String>) -> Self {
        Self::new(Role::Assistant, vec![ContentPart::text(text)])
    }

    /// A system message with one text part.
    pub fn system(text: impl Into<String>) -> Self {
        Self::new(Role::System, vec![ContentPart::text(text)])
    }

    /// All `Text` parts joined, in order. Other parts are skipped.
    pub fn text(&self) -> String {
        self.content
            .iter()
            .filter_map(ContentPart::as_text)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn role_as_str_matches_serde() {
        for role in [Role::System, Role::User, Role::Assistant, Role::Tool] {
            assert_eq!(serde_json::to_value(role).unwrap(), json!(role.as_str()));
            assert_eq!(role.to_string(), role.as_str());
        }
    }

    #[test]
    fn content_part_wire_format() {
        let part = ContentPart::ToolCall {
            call_id: ToolCallId::try_from("c1").unwrap(),
            name: ToolName::from_static("get_weather"),
            arguments: json!({"city": "Recife"}),
        };
        assert_eq!(
            serde_json::to_value(&part).unwrap(),
            json!({
                "type": "tool_call",
                "call_id": "c1",
                "name": "get_weather",
                "arguments": {"city": "Recife"}
            })
        );
    }

    #[test]
    fn is_error_defaults_to_false() {
        let part: ContentPart =
            serde_json::from_value(json!({"type": "tool_result", "call_id": "c1", "output": 1}))
                .unwrap();
        assert!(matches!(
            part,
            ContentPart::ToolResult {
                is_error: false,
                ..
            }
        ));
    }

    #[test]
    fn text_joins_text_parts_only() {
        let msg = Message::new(
            Role::Assistant,
            vec![
                ContentPart::text("a"),
                ContentPart::Reasoning {
                    text: "hidden".into(),
                },
                ContentPart::text("b"),
            ],
        );
        assert_eq!(msg.text(), "ab");
    }
}
