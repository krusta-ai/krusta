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

use crate::error::{Error, ErrorCode, Result};
use crate::id::{ResourceId, RunId, ThreadId, ToolCallId, ToolName};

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
    /// Owner of the thread, if any. Use it for authorization inside the tool.
    pub resource_id: Option<ResourceId>,
}

impl ToolContext {
    /// A context for `call_id` inside `run_id`, without thread or resource.
    pub fn new(run_id: RunId, call_id: ToolCallId) -> Self {
        Self {
            run_id,
            call_id,
            thread_id: None,
            resource_id: None,
        }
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
        }
    }

    async fn call(&self, ctx: &ToolContext, input: Value) -> Result<Value> {
        let input: T::Input = serde_json::from_value(input).map_err(|err| {
            Error::new(
                ErrorCode::InvalidInput,
                format!("invalid arguments for `{}`: {err}", T::NAME),
            )
            .with_source(err)
        })?;
        let output = self.run(ctx, input).await?;
        serde_json::to_value(output).map_err(|err| {
            Error::new(
                ErrorCode::Tool,
                format!("`{}` returned unserializable output", T::NAME),
            )
            .with_source(err)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
