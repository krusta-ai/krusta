//! Tool policies: code that decides whether a tool call may run (RFC 0012).
//!
//! Every tool call the model asks for goes through one pipeline before it runs: its
//! arguments are parsed and validated, then a chain of [`ToolPolicy`] values decides, then
//! a person approves it when a policy asked for that. A policy is checked by code, never by
//! the model, so a model cannot talk its way past one.
//!
//! The chain:
//!
//! - Policies run in order. [`ToolDecision::Deny`] stops the chain; the model gets an
//!   error result with code [`policy_denied`](crate::ErrorCode::PolicyDenied) and the
//!   reason.
//! - [`ToolDecision::Rewrite`] replaces the arguments, which are validated again, and the
//!   whole chain starts again from the first policy, so every policy sees the arguments
//!   that will run.
//! - [`ToolDecision::Ask`] from any policy means the call needs approval, unless another
//!   policy denies it.
//! - A policy that returns an error fails the run with that error: a policy backend that
//!   is down is not the model's fault.
//!
//! These are the types only. The agent runs the chain from Phase 4; until then the tool
//! loop decides approval from [`ToolSpec::requires_approval`] alone, as the default chain
//! will.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::error::Result;
use crate::id::{AgentId, RunId, ThreadId, ToolCallId};
use crate::runner::RequestContext;
use crate::tool::ToolSpec;

/// Decides whether a tool call may run. Checked by code, never by the model.
///
/// ```
/// use krusta_core::policy::{PolicyContext, ProposedCall, ToolDecision, ToolPolicy};
/// use krusta_core::Result;
///
/// /// Asks a person before any refund above 500.
/// struct LargeRefunds;
///
/// #[krusta_core::async_trait]
/// impl ToolPolicy for LargeRefunds {
///     async fn check(&self, call: &ProposedCall<'_>, _ctx: &PolicyContext)
///         -> Result<ToolDecision>
///     {
///         let amount = call.arguments["amount"].as_f64().unwrap_or(0.0);
///         if call.spec.name.as_str() == "refund" && amount > 500.0 {
///             return Ok(ToolDecision::Ask { reason: Some("refund above 500".into()) });
///         }
///         Ok(ToolDecision::Allow)
///     }
/// }
/// ```
#[async_trait]
pub trait ToolPolicy: Send + Sync {
    /// Decides on one call. Called after its arguments were parsed and validated against
    /// the tool's input schema, and again after every rewrite and after a person edited
    /// the arguments ([`PolicyContext::approved`]).
    async fn check(&self, call: &ProposedCall<'_>, ctx: &PolicyContext) -> Result<ToolDecision>;
}

/// A tool call the model asked for, before it is allowed.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct ProposedCall<'a> {
    /// The tool's spec: name, schemas, approval and effect.
    pub spec: &'a ToolSpec,
    /// Id of the call.
    pub call_id: &'a ToolCallId,
    /// The arguments, already validated against the tool's input schema.
    pub arguments: &'a Value,
}

impl<'a> ProposedCall<'a> {
    /// A call of the tool `spec` with `arguments`.
    #[must_use]
    pub const fn new(spec: &'a ToolSpec, call_id: &'a ToolCallId, arguments: &'a Value) -> Self {
        Self {
            spec,
            call_id,
            arguments,
        }
    }
}

/// What a policy may know about a call: who runs it and where.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PolicyContext {
    /// Run the call belongs to.
    pub run_id: RunId,
    /// Agent that runs the call, when an agent runs it.
    pub agent_id: Option<AgentId>,
    /// Thread of the run, if any.
    pub thread_id: Option<ThreadId>,
    /// The caller's context (user, tenant, values), shared by every call of the run.
    pub request: Arc<RequestContext>,
    /// True on the pass after a person approved the call with edited arguments. `Ask`
    /// then allows the call, since a person just approved these arguments; `Deny` still
    /// wins.
    pub approved: bool,
}

impl PolicyContext {
    /// A context for a call in `run_id`, without agent or thread, before any approval.
    #[must_use]
    pub const fn new(run_id: RunId, request: Arc<RequestContext>) -> Self {
        Self {
            run_id,
            agent_id: None,
            thread_id: None,
            request,
            approved: false,
        }
    }
}

/// What a [`ToolPolicy`] decided about a call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ToolDecision {
    /// The call may run, as far as this policy is concerned.
    Allow,
    /// A person must approve the call. The reason is shown to the approver.
    Ask {
        /// Why approval is needed.
        reason: Option<String>,
    },
    /// The call does not run. The reason is shown to the model, with code
    /// [`policy_denied`](crate::ErrorCode::PolicyDenied).
    Deny {
        /// Why the call was denied.
        reason: String,
    },
    /// Run the call with these arguments instead. They are validated again and the chain
    /// starts again from the first policy. More than 3 rewrites of one call deny it.
    Rewrite {
        /// The new arguments.
        arguments: Value,
    },
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync + ?Sized>() {}
    assert_send_sync::<dyn ToolPolicy>();
    assert_send_sync::<Arc<dyn ToolPolicy>>();
    assert_send_sync::<ProposedCall<'static>>();
    assert_send_sync::<PolicyContext>();
    assert_send_sync::<ToolDecision>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{Error, ErrorCode};
    use crate::id::ToolName;
    use serde_json::json;

    /// Denies every call of one tool, and fails for another to test error passing.
    struct Rules;

    #[async_trait]
    impl ToolPolicy for Rules {
        async fn check(
            &self,
            call: &ProposedCall<'_>,
            ctx: &PolicyContext,
        ) -> Result<ToolDecision> {
            match call.spec.name.as_str() {
                "delete" => Ok(ToolDecision::Deny {
                    reason: "deleting is not allowed".into(),
                }),
                "broken" => Err(Error::backend(std::io::Error::other("policy store down"))),
                _ if ctx.approved => Ok(ToolDecision::Allow),
                _ => Ok(ToolDecision::Ask { reason: None }),
            }
        }
    }

    fn spec(name: &'static str) -> ToolSpec {
        ToolSpec::new(
            ToolName::from_static(name),
            "A tool.",
            json!({"type": "object"}),
        )
    }

    #[tokio::test]
    async fn a_policy_works_through_dyn_tool_policy() {
        let policy: Arc<dyn ToolPolicy> = Arc::new(Rules);
        let call_id = ToolCallId::generate();
        let arguments = json!({});
        let mut ctx = PolicyContext::new(RunId::generate(), Arc::default());

        let delete = spec("delete");
        let decision = policy
            .check(&ProposedCall::new(&delete, &call_id, &arguments), &ctx)
            .await
            .unwrap();
        assert_eq!(
            decision,
            ToolDecision::Deny {
                reason: "deleting is not allowed".into()
            }
        );

        let search = spec("search");
        let call = ProposedCall::new(&search, &call_id, &arguments);
        assert_eq!(
            policy.check(&call, &ctx).await.unwrap(),
            ToolDecision::Ask { reason: None }
        );
        ctx.approved = true;
        assert_eq!(
            policy.check(&call, &ctx).await.unwrap(),
            ToolDecision::Allow
        );

        let broken = spec("broken");
        let err = policy
            .check(&ProposedCall::new(&broken, &call_id, &arguments), &ctx)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }
}
