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
use crate::id::{AgentId, ResourceId, RunId, TenantId, ThreadId, ToolCallId, ToolName};
use crate::runner::RequestContext;

/// What the model is told about a tool.
///
/// Built with [`ToolSpec::new`] and the `with_*` methods; new fields are added over time,
/// so it cannot be built with a struct literal outside this crate.
///
/// ```
/// use krusta_core::id::ToolName;
/// use krusta_core::tool::{ToolEffect, ToolSpec};
/// use serde_json::json;
///
/// let spec = ToolSpec::new(
///     ToolName::try_from("search")?,
///     "Searches the catalog.",
///     json!({"type": "object", "properties": {"query": {"type": "string"}}}),
/// )
/// .with_effect(ToolEffect::ReadOnly);
/// assert_eq!(spec.effect, ToolEffect::ReadOnly);
/// assert!(!spec.requires_approval);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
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
    /// Whether a call may run again with the same arguments, for example when a run
    /// resumes after a crash. Default [`ToolEffect::NonIdempotent`], left out of the JSON.
    /// Model providers ignore it.
    #[serde(default, skip_serializing_if = "ToolEffect::is_non_idempotent")]
    pub effect: ToolEffect,
}

impl ToolSpec {
    /// A spec with no output schema, no approval and the default effect
    /// ([`ToolEffect::NonIdempotent`]).
    #[must_use]
    pub fn new(name: ToolName, description: impl Into<String>, input_schema: Value) -> Self {
        Self {
            name,
            description: description.into(),
            input_schema,
            output_schema: None,
            requires_approval: false,
            effect: ToolEffect::default(),
        }
    }

    /// Sets the JSON Schema of the output.
    #[must_use]
    pub fn with_output_schema(mut self, output_schema: Value) -> Self {
        self.output_schema = Some(output_schema);
        self
    }

    /// Sets whether a person must approve each call.
    #[must_use]
    pub fn with_requires_approval(mut self, requires_approval: bool) -> Self {
        self.requires_approval = requires_approval;
        self
    }

    /// Sets whether a call may run again with the same arguments.
    #[must_use]
    pub fn with_effect(mut self, effect: ToolEffect) -> Self {
        self.effect = effect;
        self
    }
}

/// Whether a tool call may run again with the same arguments. Declared in
/// [`ToolSpec::effect`].
///
/// When a run resumes after its worker stopped in the middle of a call, the engine runs a
/// `read_only` or `idempotent` call again, and asks a person whether a `non_idempotent`
/// call happened instead of repeating it (RFC 0012). Effects are declared now and acted
/// on once runs resume from their journal (Phase 4). Declare the weakest effect that is
/// true: a wrong `read_only` can repeat a payment.
///
/// It answers a different question than approval: approval decides whether a call may
/// run at all; the effect decides whether it may run twice. Posting a comment needs no
/// approval and is `non_idempotent`; a search is `read_only`.
///
/// ```
/// use krusta_core::tool::ToolEffect;
///
/// let effect: ToolEffect = serde_json::from_str("\"read_only\"")?;
/// assert_eq!(effect, ToolEffect::ReadOnly);
/// // A value written by a newer version is treated as `non_idempotent`.
/// let newer: ToolEffect = serde_json::from_str("\"reversible\"")?;
/// assert!(newer.is_non_idempotent());
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolEffect {
    /// Reads only. Safe to run any number of times.
    ReadOnly,
    /// Changes something, and running it again with the same effect key (a key per call
    /// that the engine gives the tool, RFC 0012) changes nothing more: the tool passes the
    /// key to an API that deduplicates, or checks it itself.
    Idempotent,
    /// Changes something, and running it again may change it again. The default.
    #[default]
    NonIdempotent,
    /// An effect this version does not know, written by a newer one. Treated as
    /// `non_idempotent`.
    #[serde(other)]
    Unknown,
}

impl ToolEffect {
    /// Whether the effect counts as [`NonIdempotent`](Self::NonIdempotent): it is that
    /// variant or one this version does not know.
    #[must_use]
    pub const fn is_non_idempotent(&self) -> bool {
        matches!(self, Self::NonIdempotent | Self::Unknown)
    }
}

/// A stable, opaque key for one effect of a run: the same on every attempt of one tool
/// call, different for every other call. Give it to an API that accepts an idempotency
/// key, so a call that runs again after a crash changes nothing more (RFC 0012).
///
/// It is `ek_` and the hex SHA-256 of a fixed tag (`krusta/effect_key/v1` and a NUL byte),
/// then the tenant id and the run id, each after its length as a big-endian `u64`, then
/// the journal position as a big-endian `u64`, so it reveals none of them. It has no parser: only
/// [`EffectKey::new`] builds one.
///
/// ```
/// use krusta_core::id::{RunId, TenantId};
/// use krusta_core::tool::EffectKey;
///
/// let run = RunId::generate();
/// let key = EffectKey::new(&TenantId::local(), &run, 4);
/// assert_eq!(key, EffectKey::new(&TenantId::local(), &run, 4));
/// assert_ne!(key, EffectKey::new(&TenantId::local(), &run, 5));
/// assert!(key.as_str().starts_with("ek_"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EffectKey(String);

impl EffectKey {
    /// The key of the effect at position `seq` of `run` in `tenant`'s journal.
    #[must_use]
    pub fn new(tenant: &TenantId, run: &RunId, seq: u64) -> Self {
        const TAG: &[u8] = b"krusta/effect_key/v1\0";
        let mut bytes =
            Vec::with_capacity(TAG.len() + 16 + tenant.as_str().len() + run.as_str().len() + 8);
        bytes.extend_from_slice(TAG);
        for part in [tenant.as_str(), run.as_str()] {
            // Ids are at most 128 bytes, so the length always fits.
            let len = u64::try_from(part.len()).unwrap_or(u64::MAX);
            bytes.extend_from_slice(&len.to_be_bytes());
            bytes.extend_from_slice(part.as_bytes());
        }
        bytes.extend_from_slice(&seq.to_be_bytes());
        Self(format!("ek_{}", crate::journal::sha256_hex(&bytes)))
    }

    /// The key as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for EffectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A person's answer about a `non_idempotent` tool call whose worker stopped before it
/// recorded an outcome ([`RunPause::UncertainEffect`](crate::run::RunPause)): did the
/// effect happen? Needs the same permission as approving a tool call, and is written to
/// the audit log.
///
/// ```
/// use krusta_core::tool::UncertainEffectResolution;
/// use serde_json::json;
///
/// let answer: UncertainEffectResolution =
///     serde_json::from_value(json!({"type": "happened", "output": {"refund_id": "r_1"}}))?;
/// assert!(matches!(answer, UncertainEffectResolution::Happened { .. }));
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum UncertainEffectResolution {
    /// It happened: the call is recorded as completed with this output, which the model
    /// sees.
    Happened {
        /// The call's result, as the tool would have returned it.
        output: Value,
    },
    /// It did not happen: the call runs again with the same effect key.
    NotHappened,
    /// Fail the run with `tool`.
    FailRun,
    /// An answer added by a newer version. Rejected with `invalid_input`.
    #[serde(other)]
    Unknown,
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

    /// Checks `input` without running the tool, with the same error `call` would return
    /// (normally `invalid_input`). The agent calls it before it asks a person to approve a
    /// call, so a call the tool would refuse is sent back to the model instead (RFC 0004).
    ///
    /// Must be pure and cheap: the same input always gives the same answer, with no I/O
    /// and no state. The default accepts everything, for tools whose input is only known
    /// at runtime; a tool that wraps another forwards it.
    fn check_input(&self, _input: &Value) -> Result<()> {
        Ok(())
    }

    /// Runs the tool. `input` comes from the model: `check_input` may not have run on it,
    /// so `call` checks it again.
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

    /// Whether a call may run again with the same arguments (see [`ToolEffect`]).
    /// Default [`ToolEffect::NonIdempotent`].
    const EFFECT: ToolEffect = ToolEffect::NonIdempotent;

    /// Checks parsed arguments beyond their type (an empty question, a duplicate label),
    /// with `invalid_input`. Runs in [`Tool::check_input`] and in [`Tool::call`], before
    /// [`run`](Self::run), so it must be pure: no I/O, no state. Default `Ok(())`.
    fn validate(&self, _input: &Self::Input) -> Result<()> {
        Ok(())
    }

    /// Runs the tool.
    async fn run(&self, ctx: &ToolContext, input: Self::Input) -> Result<Self::Output>;
}

/// Parses and validates the arguments of a typed tool: the shared part of `check_input`
/// and `call`.
fn parse_input<T: TypedTool>(tool: &T, input: &Value) -> Result<T::Input> {
    let input = T::Input::deserialize(input).map_err(|err| {
        Error::invalid_input(format!("invalid arguments for `{}`: {err}", T::NAME)).with_source(err)
    })?;
    tool.validate(&input)?;
    Ok(input)
}

#[async_trait]
impl<T: TypedTool> Tool for T {
    fn spec(&self) -> ToolSpec {
        ToolSpec::new(
            T::NAME,
            T::DESCRIPTION,
            schemars::schema_for!(T::Input).to_value(),
        )
        .with_output_schema(schemars::schema_for!(T::Output).to_value())
        .with_requires_approval(T::REQUIRES_APPROVAL)
        .with_effect(T::EFFECT)
    }

    fn check_input(&self, input: &Value) -> Result<()> {
        parse_input(self, input).map(drop)
    }

    async fn call(&self, ctx: &ToolContext, input: Value) -> Result<Value> {
        let input = parse_input(self, &input)?;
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
    /// Why approval is needed, from the [`ToolDecision::Ask`](crate::policy::ToolDecision)
    /// of a policy, shown to the approver. `None` when the tool simply requires approval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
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
    /// Checks that this response decides the calls of `request`, without deciding
    /// anything: `invalid_input` when an entry of `calls` names a call that does not wait
    /// for approval, names a call twice, declines a call and gives its output, or gives
    /// edited arguments with an output or a decline; `unsupported` for edited arguments
    /// (RFC 0012, Phase 4). Agents run it before acting on a response, and servers before
    /// recording one, so both agree on which responses take effect.
    ///
    /// ```
    /// use krusta_core::tool::{ToolApprovalRequest, ToolApprovalResponse};
    ///
    /// let request: ToolApprovalRequest = serde_json::from_value(serde_json::json!({
    ///     "calls": [{"call_id": "c1", "name": "refund", "arguments": {}}],
    /// }))?;
    /// assert!(ToolApprovalResponse::approve_all().check(&request).is_ok());
    /// let unknown: ToolApprovalResponse = serde_json::from_value(serde_json::json!({
    ///     "approved": true, "calls": [{"call_id": "c9", "approved": false}],
    /// }))?;
    /// assert!(unknown.check(&request).is_err());
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// `invalid_input` or `unsupported` as above.
    pub fn check(&self, request: &ToolApprovalRequest) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        let mut edited = None;
        for entry in &self.calls {
            if !request
                .calls
                .iter()
                .any(|call| call.call_id == entry.call_id)
            {
                return Err(Error::invalid_input(format!(
                    "no call `{}` waits for approval",
                    entry.call_id
                )));
            }
            if !seen.insert(&entry.call_id) {
                return Err(Error::invalid_input(format!(
                    "call `{}` is decided twice",
                    entry.call_id
                )));
            }
            if !entry.approved && entry.output.is_some() {
                return Err(Error::invalid_input(format!(
                    "call `{}` is declined, so it cannot have an output",
                    entry.call_id
                )));
            }
            if entry.arguments.is_some() {
                if !entry.approved || entry.output.is_some() {
                    return Err(Error::invalid_input(format!(
                        "call `{}` has edited arguments, so it must be approved and have no \
                         output",
                        entry.call_id
                    )));
                }
                edited.get_or_insert(&entry.call_id);
            }
        }
        // Refused, never ignored: running the model's arguments after a person approved
        // others would run what nobody approved (RFC 0004). Checked after every entry, so
        // an invalid response is reported as such first.
        if let Some(call_id) = edited {
            return Err(Error::unsupported(format!(
                "call `{call_id}`: approving with edited arguments is not supported yet"
            )));
        }
        Ok(())
    }

    /// Whether the call `call_id` is approved: its entry in `calls`, or else
    /// [`approved`](Self::approved).
    ///
    /// ```
    /// use krusta_core::id::ToolCallId;
    /// use krusta_core::tool::ToolApprovalResponse;
    ///
    /// let response: ToolApprovalResponse = serde_json::from_value(serde_json::json!({
    ///     "approved": false, "calls": [{"call_id": "c1", "approved": true}],
    /// }))?;
    /// assert!(response.approves(&ToolCallId::try_from("c1")?));
    /// assert!(!response.approves(&ToolCallId::try_from("c2")?));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn approves(&self, call_id: &ToolCallId) -> bool {
        self.calls
            .iter()
            .find(|entry| entry.call_id == *call_id)
            .map_or(self.approved, |entry| entry.approved)
    }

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
    /// Run the call with these arguments instead of the model's: a person edited them
    /// before approving. Not allowed with `output` or with `approved: false`; JSON `null`
    /// counts as absent. They are
    /// validated and checked by the policies again, like the model's (RFC 0012).
    ///
    /// Not supported yet: an entry with `arguments` is refused with `unsupported` and the
    /// run stays suspended, until runs resume from their journal (Phase 4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;
    use serde_json::json;

    /// The encoding of [`EffectKey`] never changes: an API that saw a key before a deploy
    /// must see the same key after it. The expected value was computed apart from this
    /// code, from the documented layout.
    #[test]
    fn effect_keys_keep_their_encoding_and_keep_ids_apart() {
        let id = |tenant: &str, run: &str| {
            (
                TenantId::try_from(tenant).unwrap(),
                RunId::try_from(run).unwrap(),
            )
        };
        let (tenant, run) = id("default", "run_1");
        assert_eq!(
            EffectKey::new(&tenant, &run, 7).as_str(),
            "ek_e299b6e7dd672260daa29ea687c3e2348a753dad2362851d5a7372c7302bd397"
        );
        // The length before each id keeps a byte from moving between tenant and run.
        let (ab, c) = id("ab", "c");
        let (a, bc) = id("a", "bc");
        assert_ne!(EffectKey::new(&ab, &c, 0), EffectKey::new(&a, &bc, 0));
        let (other, _) = id("acme", "run_1");
        assert_ne!(
            EffectKey::new(&tenant, &run, 7),
            EffectKey::new(&other, &run, 7)
        );
    }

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

    /// Refuses `a == b`, to test `validate`.
    struct Distinct;

    #[async_trait]
    impl TypedTool for Distinct {
        type Input = AddInput;
        type Output = i64;
        const NAME: ToolName = ToolName::from_static("distinct");
        const DESCRIPTION: &'static str = "Adds two different integers.";

        fn validate(&self, input: &AddInput) -> Result<()> {
            if input.a == input.b {
                return Err(Error::invalid_input("`a` and `b` must differ"));
            }
            Ok(())
        }

        async fn run(&self, _ctx: &ToolContext, input: AddInput) -> Result<i64> {
            Ok(input.a + input.b)
        }
    }

    #[tokio::test]
    async fn check_input_parses_and_validates_like_call() {
        let tool: std::sync::Arc<dyn Tool> = std::sync::Arc::new(Distinct);
        assert!(tool.check_input(&json!({"a": 1, "b": 2})).is_ok());
        for bad in [json!({"a": "x"}), json!(null), json!({"a": 1, "b": 1})] {
            let checked = tool.check_input(&bad).unwrap_err();
            let called = tool.call(&ctx(), bad.clone()).await.unwrap_err();
            assert_eq!(checked.code(), ErrorCode::InvalidInput, "{bad}");
            assert_eq!(checked.message(), called.message(), "{bad}");
        }
    }

    #[tokio::test]
    async fn typed_tool_works_through_dyn_tool() {
        let tool: std::sync::Arc<dyn Tool> = std::sync::Arc::new(Add);
        let out = tool.call(&ctx(), json!({"a": 2, "b": 3})).await.unwrap();
        assert_eq!(out, json!(5));
    }

    #[test]
    fn effect_defaults_to_non_idempotent_and_is_left_out_of_the_json() {
        let spec = Add.spec();
        assert_eq!(spec.effect, ToolEffect::NonIdempotent);
        let json = serde_json::to_value(&spec).unwrap();
        assert!(json.get("effect").is_none());
        let back: ToolSpec = serde_json::from_value(json).unwrap();
        assert_eq!(back.effect, ToolEffect::NonIdempotent);
    }

    #[test]
    fn declared_effect_round_trips() {
        struct Lookup;
        #[async_trait]
        impl TypedTool for Lookup {
            type Input = AddInput;
            type Output = i64;
            const NAME: ToolName = ToolName::from_static("lookup");
            const DESCRIPTION: &'static str = "Looks up a number.";
            const EFFECT: ToolEffect = ToolEffect::ReadOnly;

            async fn run(&self, _ctx: &ToolContext, input: AddInput) -> Result<i64> {
                Ok(input.a)
            }
        }
        let json = serde_json::to_value(Lookup.spec()).unwrap();
        assert_eq!(json["effect"], "read_only");
        let back: ToolSpec = serde_json::from_value(json).unwrap();
        assert_eq!(back.effect, ToolEffect::ReadOnly);
    }

    #[test]
    fn unknown_effect_counts_as_non_idempotent() {
        let effect: ToolEffect = serde_json::from_value(json!("compensable")).unwrap();
        assert_eq!(effect, ToolEffect::Unknown);
        assert!(effect.is_non_idempotent());
        assert!(!ToolEffect::Idempotent.is_non_idempotent());
        assert!(!ToolEffect::ReadOnly.is_non_idempotent());
    }

    #[test]
    fn uncertain_effect_resolutions_round_trip() {
        for answer in [
            UncertainEffectResolution::Happened {
                output: json!({"id": 1}),
            },
            UncertainEffectResolution::NotHappened,
            UncertainEffectResolution::FailRun,
        ] {
            let value = serde_json::to_value(&answer).unwrap();
            assert_eq!(
                serde_json::from_value::<UncertainEffectResolution>(value).unwrap(),
                answer
            );
        }
        assert_eq!(
            serde_json::to_value(UncertainEffectResolution::NotHappened).unwrap(),
            json!({"type": "not_happened"})
        );
        let newer: UncertainEffectResolution =
            serde_json::from_value(json!({"type": "partially"})).unwrap();
        assert_eq!(newer, UncertainEffectResolution::Unknown);
    }

    #[tokio::test]
    async fn bad_arguments_are_invalid_input() {
        let err = Add.call(&ctx(), json!({"a": "x"})).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
}
