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
///
/// Only the server writes [`Blob`](Self::Blob) references: client input that contains one,
/// or a source this version does not know, is rejected (RFC 0012, "Content by reference").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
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
    /// Bytes stored in the tenant's `BlobStore`. The model provider adapter resolves the
    /// reference when it builds a request, so providers never see it.
    Blob {
        /// The stored blob.
        blob: BlobRef,
    },
    /// A source added by a newer version. Its content was lost when this version parsed
    /// it, so it is never sent to a model or accepted as input.
    #[serde(other)]
    Unknown,
}

/// Maximum length of a [`BlobKey`], in bytes.
pub const MAX_BLOB_KEY_LEN: usize = 1024;

/// The key of a blob, relative to its tenant: the `BlobStore` adds the tenant's prefix
/// itself (RFC 0011), so a key never names or reaches another tenant's blobs.
///
/// 1 to 1,024 bytes (UTF-8), no control characters, no `\`, no leading `/`, and no `.`
/// or `..` segment between the `/` separators. Checked on construction and on deserialization; a store
/// that reads back a bad key reports it as `backend`.
///
/// ```
/// use krusta_core::message::BlobKey;
///
/// assert!(BlobKey::try_from("runs/run_1/steps/3").is_ok());
/// assert!(BlobKey::try_from("/etc/passwd").is_err());
/// assert!(BlobKey::try_from("runs/../other").is_err());
/// assert!(BlobKey::try_from("runs\\..\\other").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BlobKey(String);

impl BlobKey {
    /// The key as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for BlobKey {
    type Error = crate::error::Error;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        use crate::error::Error;
        if value.is_empty() || value.len() > MAX_BLOB_KEY_LEN {
            return Err(Error::invalid_input(format!(
                "a blob key must have 1 to {MAX_BLOB_KEY_LEN} bytes, got {}",
                value.len()
            )));
        }
        if value.chars().any(char::is_control) {
            return Err(Error::invalid_input(
                "a blob key must not contain control characters",
            ));
        }
        if value.contains('\\') {
            // A local-disk store on Windows would read it as a separator.
            return Err(Error::invalid_input("a blob key must not contain `\\`"));
        }
        if value.starts_with('/') {
            return Err(Error::invalid_input("a blob key must not start with `/`"));
        }
        if value
            .split('/')
            .any(|segment| segment == "." || segment == "..")
        {
            return Err(Error::invalid_input(
                "a blob key must not contain a `.` or `..` segment",
            ));
        }
        Ok(Self(value))
    }
}

impl TryFrom<&str> for BlobKey {
    type Error = crate::error::Error;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for BlobKey {
    type Err = crate::error::Error;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(value)
    }
}

impl AsRef<str> for BlobKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<BlobKey> for String {
    fn from(key: BlobKey) -> String {
        key.0
    }
}

impl fmt::Display for BlobKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Pattern of one non-empty [`BlobKey`] segment in the JSON Schema: no `/`, `\` or control
/// character, and not `.` or `..` (either a character other than `.`, or three dots or
/// more). No look-around, so it works in ECMAScript and in Go (RE2).
const BLOB_KEY_SEGMENT: &str =
    r"([^/\\\x00-\x1f\x7f-\x9f]*[^/\\.\x00-\x1f\x7f-\x9f][^/\\\x00-\x1f\x7f-\x9f]*|\.\.\.+)";

/// The JSON Schema pattern of a [`BlobKey`]: a non-empty first segment (so no leading `/`),
/// then segments that may be empty.
fn blob_key_pattern() -> String {
    format!("^{BLOB_KEY_SEGMENT}(/{BLOB_KEY_SEGMENT}?)*$")
}

impl JsonSchema for BlobKey {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "BlobKey".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_BLOB_KEY_LEN,
            "pattern": blob_key_pattern(),
            "description": "Key of a blob, relative to its tenant: 1 to 1,024 UTF-8 bytes (`maxLength` counts characters, so a key with multi-byte characters can pass it and still be rejected), no control character, no backslash, no leading `/`, no `.` or `..` segment."
        })
    }
}

/// A blob in the tenant's `BlobStore`, referenced instead of stored inline: large journal
/// payloads and media in messages (RFC 0012, "Content by reference").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct BlobRef {
    /// Key, relative to the tenant.
    pub key: BlobKey,
    /// Size in bytes.
    pub size: u64,
    /// MIME type, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

impl BlobRef {
    /// A reference to `size` bytes at `key`, without a content type.
    #[must_use]
    pub const fn new(key: BlobKey, size: u64) -> Self {
        Self {
            key,
            size,
            content_type: None,
        }
    }

    /// Sets the MIME type.
    #[must_use]
    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }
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

    /// Whether this part lost its content when this version parsed it: a part of unknown
    /// type ([`ContentPart::Unknown`]) or an image whose source is
    /// [`MediaSource::Unknown`]. Such a part is never stored or sent to a model.
    ///
    /// ```
    /// use krusta_core::message::{ContentPart, MediaSource};
    ///
    /// assert!(ContentPart::Unknown.is_lost());
    /// let image = ContentPart::Image {
    ///     media_type: "image/png".into(),
    ///     source: MediaSource::Unknown,
    /// };
    /// assert!(image.is_lost());
    /// assert!(!ContentPart::text("hi").is_lost());
    /// ```
    pub const fn is_lost(&self) -> bool {
        matches!(
            self,
            Self::Unknown
                | Self::Image {
                    source: MediaSource::Unknown,
                    ..
                }
        )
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

    /// Fails with `invalid_input` when a part lost its content ([`ContentPart::is_lost`]),
    /// so the message is never stored or sent to a model.
    ///
    /// ```
    /// use krusta_core::message::{ContentPart, Message, Role};
    ///
    /// assert!(Message::user("hi").check_not_lost().is_ok());
    /// let lost = Message::new(Role::User, vec![ContentPart::Unknown]);
    /// assert!(lost.check_not_lost().is_err());
    /// ```
    pub fn check_not_lost(&self) -> crate::Result<()> {
        if self.content.iter().any(ContentPart::is_lost) {
            return Err(crate::Error::invalid_input(format!(
                "message `{}` has a content part or image source of unknown type, whose \
                 content was lost; it cannot be stored or sent to a model",
                self.id
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn blob_key_schema_has_a_segment_pattern() {
        let schema = schemars::schema_for!(super::BlobKey);
        let pattern = schema.get("pattern").unwrap().as_str().unwrap();
        assert_eq!(pattern, super::blob_key_pattern());
        // No look-around or other group syntax that Go's RE2 lacks.
        assert!(!pattern.contains("(?"), "{pattern}");
        // A non-empty first segment: no leading `/`.
        assert!(pattern.starts_with("^([^/"), "{pattern}");
        // A segment needs a character other than `.` (or three dots), so `.` and `..` fail.
        assert!(
            super::BLOB_KEY_SEGMENT.contains(r"[^/\\.\x00-\x1f\x7f-\x9f]"),
            "{pattern}"
        );
        assert!(super::BLOB_KEY_SEGMENT.ends_with(r"|\.\.\.+)"), "{pattern}");
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn media_sources_round_trip_and_keep_unknown_kinds() {
        let blob = MediaSource::Blob {
            blob: BlobRef::new(BlobKey::try_from("runs/run_1/media/0").unwrap(), 3),
        };
        let wire = serde_json::to_value(&blob).unwrap();
        assert_eq!(
            wire,
            json!({"type": "blob", "blob": {"key": "runs/run_1/media/0", "size": 3}})
        );
        assert_eq!(serde_json::from_value::<MediaSource>(wire).unwrap(), blob);
        let unknown: MediaSource =
            serde_json::from_value(json!({"type": "from_the_future", "id": "x"})).unwrap();
        assert_eq!(unknown, MediaSource::Unknown);
        let bad_key = json!({"type": "blob", "blob": {"key": "/etc/passwd", "size": 3}});
        assert!(serde_json::from_value::<MediaSource>(bad_key).is_err());
    }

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
