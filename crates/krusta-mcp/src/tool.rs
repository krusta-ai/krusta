//! One MCP server tool as a Krusta [`Tool`].

use std::sync::Arc;
use std::time::Duration;

use krusta_core::id::ToolName;
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use krusta_core::{Error, ErrorCode, Result};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, Tool as RemoteTool};
use rmcp::{Peer, RoleClient};
use serde_json::Value;

use crate::client::{UrlRedaction, service_error};

/// What every tool of one client shares.
#[derive(Debug)]
pub(crate) struct Shared {
    /// Client name, for messages.
    pub(crate) server: String,
    /// Hides the secrets of the server URL in messages.
    pub(crate) redaction: Option<UrlRedaction>,
    pub(crate) peer: Peer<RoleClient>,
    pub(crate) call_timeout: Duration,
}

/// A server tool, called through the client's session.
#[derive(Debug)]
pub(crate) struct McpTool {
    shared: Arc<Shared>,
    remote_name: String,
    spec: ToolSpec,
}

impl McpTool {
    /// Builds the tool, or returns its server name and why its model-facing name is
    /// invalid.
    pub(crate) fn new(
        shared: Arc<Shared>,
        prefix: Option<&str>,
        remote: RemoteTool,
    ) -> std::result::Result<Self, (String, Error)> {
        let remote_name = remote.name.into_owned();
        let model_name = match prefix {
            Some(prefix) => format!("{prefix}_{remote_name}"),
            None => remote_name.clone(),
        };
        let name = match ToolName::try_from(model_name) {
            Ok(name) => name,
            Err(err) => return Err((remote_name, err)),
        };
        let description = remote
            .description
            .map(std::borrow::Cow::into_owned)
            .or(remote.title)
            .unwrap_or_default();
        // An agent asks for approval with `AgentBuilder::require_approval`. The effect
        // stays `non_idempotent`: the server's `readOnlyHint` and `idempotentHint` are
        // not trusted.
        let mut spec = ToolSpec::new(
            name,
            description,
            Value::Object((*remote.input_schema).clone()),
        );
        spec.output_schema = remote
            .output_schema
            .map(|schema| Value::Object((*schema).clone()));
        Ok(Self {
            shared,
            remote_name,
            spec,
        })
    }

    pub(crate) fn model_name(&self) -> &ToolName {
        &self.spec.name
    }

    pub(crate) fn remote_name(&self) -> &str {
        &self.remote_name
    }

    /// The error for arguments that are neither a JSON object nor `null`.
    fn not_an_object(&self, input: &Value) -> Error {
        Error::invalid_input(format!(
            "arguments of `{}` must be a JSON object, got {input}",
            self.spec.name
        ))
    }
}

#[async_trait::async_trait]
impl Tool for McpTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn check_input(&self, input: &Value) -> Result<()> {
        match input {
            Value::Object(_) | Value::Null => Ok(()),
            other => Err(self.not_an_object(other)),
        }
    }

    async fn call(&self, _ctx: &ToolContext, input: Value) -> Result<Value> {
        let mut params = CallToolRequestParams::new(self.remote_name.clone());
        match input {
            Value::Object(arguments) => params = params.with_arguments(arguments),
            Value::Null => {}
            other => return Err(self.not_an_object(&other)),
        }
        let timeout = self.shared.call_timeout;
        // Dropping the request on timeout sends `notifications/cancelled` to the server.
        let result = tokio::time::timeout(timeout, self.shared.peer.call_tool(params))
            .await
            .map_err(|_| {
                Error::timeout(format!(
                    "MCP tool `{}` did not answer within {timeout:?}",
                    self.spec.name
                ))
            })?
            .map_err(|err| {
                service_error(
                    &self.shared.server,
                    self.shared.redaction.as_ref(),
                    &format!("calling `{}`", self.remote_name),
                    err,
                    ErrorCode::Tool,
                )
            })?;
        result_to_value(&self.spec.name, result)
    }
}

/// `isError` becomes [`ErrorCode::Tool`]; otherwise `structuredContent` wins, then the
/// text blocks joined with newlines, then (when there are non-text blocks) the content
/// blocks as JSON.
fn result_to_value(name: &ToolName, result: CallToolResult) -> Result<Value> {
    let text = || {
        result
            .content
            .iter()
            .filter_map(ContentBlock::as_text)
            .map(|block| block.text.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    if result.is_error == Some(true) {
        let text = text();
        let detail = if text.is_empty() {
            "the tool reported an error".to_owned()
        } else {
            text
        };
        return Err(Error::tool(format!("MCP tool `{name}` failed: {detail}")));
    }
    if let Some(structured) = result.structured_content {
        return Ok(structured);
    }
    if result.content.iter().all(|block| block.as_text().is_some()) {
        return Ok(Value::String(text()));
    }
    serde_json::to_value(&result.content).map_err(|err| {
        Error::tool(format!("MCP tool `{name}` returned unserializable content")).with_source(err)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NAME: ToolName = ToolName::from_static("srv_t");

    #[test]
    fn structured_content_wins_over_text() {
        let mut result = CallToolResult::success(vec![ContentBlock::text("5")]);
        result.structured_content = Some(json!({"sum": 5}));
        assert_eq!(result_to_value(&NAME, result).unwrap(), json!({"sum": 5}));
    }

    #[test]
    fn text_blocks_are_joined() {
        let result =
            CallToolResult::success(vec![ContentBlock::text("a"), ContentBlock::text("b")]);
        assert_eq!(result_to_value(&NAME, result).unwrap(), json!("a\nb"));
    }

    #[test]
    fn is_error_is_a_tool_error_with_the_text() {
        let result = CallToolResult::error(vec![ContentBlock::text("disk full")]);
        let err = result_to_value(&NAME, result).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Tool);
        assert!(err.message().contains("disk full"), "{err}");
    }
}
