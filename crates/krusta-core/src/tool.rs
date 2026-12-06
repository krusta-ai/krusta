//! Tools: functions a model can ask the agent to call.
//!
//! There are two ways to write a tool:
//!
//! - Implement [`TypedTool`] (recommended): input and output are your own Rust types, and
//!   the JSON Schema the model sees is generated from them with `schemars`.
//! - Implement [`Tool`] directly when the schema is only known at runtime (MCP servers,
//!   tools loaded from configuration).
//!
//! Every `TypedTool` is automatically a `Tool` (a *blanket implementation*), so the agent
//! only ever deals with `Tool`. The `#[tool]` attribute (`krusta::tool`, feature `macros`)
//! turns an `async fn` into a unit struct plus a `TypedTool` impl: anything it does can be
//! written by hand.

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use std::sync::Arc;

use crate::cancel::CancellationToken;
use crate::error::{Error, Result};
use crate::id::{AgentId, ResourceId, RunId, ThreadId, ToolCallId, ToolName};
use crate::runner::RequestContext;

/// What the model is told about a tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolSpec {
    /// Name the model uses to call the tool.
    pub name: ToolName,
    /// When and how to use the tool. Models rely heavily on this text.
    pub description: String,
    /// JSON Schema of the arguments.
    pub input_schema: Value,
    /// JSON Schema of the output, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    /// Whether a person must approve each call before it runs. The agent then suspends
    /// the run with a [`ToolApprovalRequest`] and continues when it is resumed with a
    /// [`ToolApprovalResponse`]. Model providers ignore it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub requires_approval: bool,
}

/// Information about the call, passed to every tool.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ToolContext {
    /// Run that triggered the call.
    pub run_id: RunId,
    /// Id of this call.
    pub call_id: ToolCallId,
    /// Thread of the run, if any.
    pub thread_id: Option<ThreadId>,
    /// Resource of the thread (whose memory the conversation feeds), if any. A resource id
    /// is scoped by its owner, so data a tool keeps per resource is keyed by the owner in
    /// [`request`](Self::request) and the resource together. Authorize with `request`.
    pub resource_id: Option<ResourceId>,
    /// Agent that runs the tool, when an agent runs it.
    pub agent_id: Option<AgentId>,
    /// The caller's context (user, tenant, values, typed extensions), shared by every call
    /// of the run. Use it for authorization and per-tenant behaviour.
    pub request: Arc<RequestContext>,
    /// Cancelled when the run's state is dropped: when it completes (also on success),
    /// fails, is cancelled or its stream is dropped, or when a run suspended for approval is
    /// discarded or found expired. A tool that starts work outside its own future (a
    /// spawned task, a remote job) stops it when this fires; work meant to outlive the run
    /// must not wait on it.
    pub cancellation: CancellationToken,
}

impl ToolContext {
    /// A context for `call_id` inside `run_id`, without thread, resource, agent or caller,
    /// and with a token that is never cancelled.
    pub fn new(run_id: RunId, call_id: ToolCallId) -> Self {
        Self {
            run_id,
            call_id,
            thread_id: None,
            resource_id: None,
            agent_id: None,
            request: Arc::default(),
            cancellation: CancellationToken::new(),
        }
    }

    /// The caller's free-form [`values`](RequestContext::values) parsed as `T`, for tools
    /// that need application values (`{"plan": "pro"}`) with a known shape.
    ///
    /// Fails with `invalid_input` when they do not match `T`; returned from the tool, the
    /// model receives that error. Its message never quotes the values (they may hold
    /// secrets the model must not see); the parse error is only its source.
    ///
    /// ```
    /// use krusta_core::id::{RunId, ToolCallId};
    /// use krusta_core::runner::RequestContext;
    /// use krusta_core::tool::ToolContext;
    /// use serde_json::json;
    ///
    /// #[derive(serde::Deserialize)]
    /// struct Values {
    ///     plan: String,
    /// }
    ///
    /// let mut request = RequestContext::default();
    /// request.values.insert("plan".into(), json!("pro"));
    /// let mut ctx = ToolContext::new(RunId::generate(), ToolCallId::generate());
    /// ctx.request = request.into();
    /// assert_eq!(ctx.values_as::<Values>()?.plan, "pro");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn values_as<T: DeserializeOwned>(&self) -> Result<T> {
        self.request.values_as()
    }
}

/// A tool with a schema known at runtime. Object-safe: agents hold `Arc<dyn Tool>`.
#[async_trait]
pub trait Tool: Send + Sync {
    /// Name, description and schemas.
    fn spec(&self) -> ToolSpec;

    /// Runs the tool. `input` has not been validated against the schema yet.
    async fn call(&self, ctx: &ToolContext, input: Value) -> Result<Value>;
}

/// A tool with typed input and output. See the [module docs](self).
///
/// ```
/// use krusta_core::id::ToolName;
/// use krusta_core::tool::{Tool, ToolContext, TypedTool};
/// use krusta_core::Result;
/// use schemars::JsonSchema;
/// use serde::{Deserialize, Serialize};
///
/// /// Arguments the model must send.
/// #[derive(Deserialize, JsonSchema)]
/// struct WeatherInput {
///     /// City name, for example "Recife".
///     city: String,
/// }
///
/// #[derive(Serialize, JsonSchema)]
/// struct WeatherOutput {
///     celsius: f64,
/// }
///
/// struct Weather;
///
/// #[krusta_core::async_trait]
/// impl TypedTool for Weather {
///     type Input = WeatherInput;
///     type Output = WeatherOutput;
///     const NAME: ToolName = ToolName::from_static("get_weather");
///     const DESCRIPTION: &'static str = "Current temperature in a city.";
///
///     async fn run(&self, _ctx: &ToolContext, input: WeatherInput) -> Result<WeatherOutput> {
///         let celsius = if input.city == "Recife" { 29.0 } else { 20.0 };
///         Ok(WeatherOutput { celsius })
///     }
/// }
///
/// // Every TypedTool is also a Tool:
/// let spec = Weather.spec();
/// assert_eq!(spec.name.as_str(), "get_weather");
/// assert_eq!(spec.input_schema["properties"]["city"]["type"], "string");
/// ```
#[async_trait]
pub trait TypedTool: Send + Sync {
    /// Arguments. Deserialized from the model's JSON.
    type Input: DeserializeOwned + JsonSchema + Send;
    /// Result. Serialized to JSON for the model.
    type Output: Serialize + JsonSchema;

    /// Name the model uses.
    const NAME: ToolName;
    /// When and how to use the tool.
    const DESCRIPTION: &'static str;

    /// Whether a person must approve each call (see [`ToolSpec::requires_approval`]).
    /// Default `false`.
    const REQUIRES_APPROVAL: bool = false;

    /// Runs the tool.
    async fn run(&self, ctx: &ToolContext, input: Self::Input) -> Result<Self::Output>;
}

#[async_trait]
impl<T: TypedTool> Tool for T {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: T::NAME,
            description: T::DESCRIPTION.to_owned(),
            input_schema: schemars::schema_for!(T::Input).to_value(),
            output_schema: Some(schemars::schema_for!(T::Output).to_value()),
            requires_approval: T::REQUIRES_APPROVAL,
        }
    }

    async fn call(&self, ctx: &ToolContext, input: Value) -> Result<Value> {
        let input: T::Input = serde_json::from_value(input).map_err(|err| {
            Error::invalid_input(format!("invalid arguments for `{}`: {err}", T::NAME))
                .with_source(err)
        })?;
        let output = self.run(ctx, input).await?;
        serde_json::to_value(output).map_err(|err| {
            Error::tool(format!("`{}` returned unserializable output", T::NAME)).with_source(err)
        })
    }
}

/// The `reason` of a [`RunEvent::Suspended`](crate::event::RunEvent::Suspended) event
/// whose payload is a [`ToolApprovalRequest`].
pub const TOOL_APPROVAL_REASON: &str = "tool_approval";

/// The payload of a run suspended because tool calls wait for a person's approval.
///
/// Sent as the `payload` of the `suspended` event (reason [`TOOL_APPROVAL_REASON`]) and of
/// the run's [`Suspension`](crate::api::Suspension). The run continues when it is resumed
/// with a [`ToolApprovalResponse`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolApprovalRequest {
    /// The calls that wait for a decision, in call order. Other calls of the same step
    /// (tools that need no approval) run together with them after the resume.
    pub calls: Vec<PendingToolCall>,
}

/// A tool call that waits for approval: exactly what will run if it is approved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PendingToolCall {
    /// Id of the call.
    pub call_id: ToolCallId,
    /// Tool the model wants to call.
    pub name: ToolName,
    /// Arguments the model sent.
    pub arguments: Value,
}

/// The resume payload that approves or declines the calls of a [`ToolApprovalRequest`].
///
/// `approved` (and `reason`) apply to every pending call not listed in `calls`; an entry
/// of `calls` decides one call. A declined call does not run: the model receives an error
/// result with the reason instead and can answer without it.
///
/// ```
/// use krusta_core::tool::ToolApprovalResponse;
/// use serde_json::json;
///
/// // Approve every pending call.
/// let all: ToolApprovalResponse = serde_json::from_value(json!({"approved": true}))?;
/// assert!(all.approved);
///
/// // Decline everything except one call.
/// let one: ToolApprovalResponse = serde_json::from_value(json!({
///     "approved": false,
///     "reason": "too expensive",
///     "calls": [{"call_id": "call_1", "approved": true}],
/// }))?;
/// assert_eq!(one.calls.len(), 1);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolApprovalResponse {
    /// Decision for every pending call not listed in `calls`.
    pub approved: bool,
    /// Why the calls were declined, shown to the model. Ignored when approved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Decisions for single calls. Each `call_id` must be a pending call and appear once.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub calls: Vec<ToolCallApproval>,
}

impl ToolApprovalResponse {
    /// Approves every pending call.
    #[must_use]
    pub fn approve_all() -> Self {
        Self {
            approved: true,
            reason: None,
            calls: Vec::new(),
        }
    }

    /// Declines every pending call, with an optional reason for the model.
    #[must_use]
    pub fn decline_all(reason: Option<String>) -> Self {
        Self {
            approved: false,
            reason,
            calls: Vec::new(),
        }
    }
}

/// The decision for one pending call, inside a [`ToolApprovalResponse`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolCallApproval {
    /// The pending call.
    pub call_id: ToolCallId,
    /// Whether it may run.
    pub approved: bool,
    /// Why it was declined, shown to the model. Ignored when approved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The call's result, provided by the client: with `approved: true` the tool does not
    /// run and the model receives this value as a successful result (for example the
    /// answer a person gave to an `ask_user` question). Not allowed with `approved: false`.
    /// JSON `null` counts as absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;
    use serde_json::json;

    #[derive(Deserialize, JsonSchema)]
    struct AddInput {
        a: i64,
        b: i64,
    }

    struct Add;

    #[async_trait]
    impl TypedTool for Add {
        type Input = AddInput;
        type Output = i64;
        const NAME: ToolName = ToolName::from_static("add");
        const DESCRIPTION: &'static str = "Adds two integers.";

        async fn run(&self, _ctx: &ToolContext, input: AddInput) -> Result<i64> {
            input
                .a
                .checked_add(input.b)
                .ok_or_else(|| Error::invalid_input("overflow"))
        }
    }

    fn ctx() -> ToolContext {
        ToolContext::new(RunId::generate(), ToolCallId::generate())
    }

    #[tokio::test]
    async fn typed_tool_works_through_dyn_tool() {
        let tool: std::sync::Arc<dyn Tool> = std::sync::Arc::new(Add);
        let out = tool.call(&ctx(), json!({"a": 2, "b": 3})).await.unwrap();
        assert_eq!(out, json!(5));
    }

    #[tokio::test]
    async fn bad_arguments_are_invalid_input() {
        let err = Add.call(&ctx(), json!({"a": "x"})).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
}
