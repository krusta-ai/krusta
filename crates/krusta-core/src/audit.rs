//! Audit events: a durable record of who decided what (RFC 0011).
//!
//! An [`AuditEvent`] records an approval, a knowledge promotion, a project move, a policy
//! change or a denied access. Events are written through an
//! [`AuditSink`](crate::connector::AuditSink), which only appends: an event is never
//! changed or deleted once recorded.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::id::{ProjectId, ResourceId, RunId, TenantId, ThreadId, ToolCallId};
use crate::principal::Principal;
use crate::time::Timestamp;

/// One audited action: who did what to which target, in which tenant, with what outcome.
///
/// ```
/// use krusta_core::audit::{AuditAction, AuditDecision, AuditEvent, AuditTarget};
/// use krusta_core::id::{RunId, TenantId, ToolCallId, UserId};
/// use krusta_core::principal::Principal;
///
/// // Ana approved a tool call that needed approval.
/// let event = AuditEvent::new(
///     TenantId::try_from("acme")?,
///     Principal::User { user_id: UserId::try_from("ana")? },
///     AuditAction::ToolApproval,
///     AuditTarget::ToolCall { run_id: RunId::generate(), tool_call_id: ToolCallId::try_from("call_1")? },
///     AuditDecision::Allowed,
/// );
/// let json = serde_json::to_value(&event)?;
/// assert_eq!(json["action"], "tool_approval");
/// assert_eq!(json["target"]["type"], "tool_call");
/// assert_eq!(json["decision"], "allowed");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct AuditEvent {
    /// The tenant the action happened in. Events are listed per tenant.
    pub tenant_id: TenantId,
    /// Who acted. For an agent, the whole `on_behalf_of` chain is kept.
    pub principal: Principal,
    /// What was done.
    pub action: AuditAction,
    /// What it was done to.
    pub target: AuditTarget,
    /// Whether it was allowed.
    pub decision: AuditDecision,
    /// When it happened.
    pub at: Timestamp,
}

impl AuditEvent {
    /// An event that happens now.
    pub fn new(
        tenant_id: TenantId,
        principal: Principal,
        action: AuditAction,
        target: AuditTarget,
        decision: AuditDecision,
    ) -> Self {
        Self {
            tenant_id,
            principal,
            action,
            target,
            decision,
            at: Timestamp::now(),
        }
    }

    /// The same event, at another time (an event recorded after the fact, or a test).
    #[must_use]
    pub fn at(self, at: Timestamp) -> Self {
        Self { at, ..self }
    }
}

/// An audited kind of action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AuditAction {
    /// Approving or rejecting a tool call that needed approval (RFC 0010).
    ToolApproval,
    /// Promoting knowledge to a wider scope (RFC 0011, Phase 5).
    KnowledgePromotion,
    /// Moving a thread or resource to another project.
    ProjectMove,
    /// Changing a policy, a role, a limit or a key.
    PolicyChange,
    /// Reaching a target: audited when it is denied.
    Access,
    /// An action this version does not know.
    #[serde(other)]
    Unknown,
}

/// What an audited action was done to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AuditTarget {
    /// The tenant itself (its policies, roles, limits or keys).
    Tenant,
    /// A project.
    Project {
        /// The project.
        project_id: ProjectId,
    },
    /// A thread.
    Thread {
        /// The thread.
        thread_id: ThreadId,
    },
    /// A run.
    Run {
        /// The run.
        run_id: RunId,
    },
    /// A tool call of a run.
    ToolCall {
        /// The run the call belongs to.
        run_id: RunId,
        /// The call.
        tool_call_id: ToolCallId,
    },
    /// A resource (whose long-term memory a conversation feeds).
    Resource {
        /// The resource.
        resource_id: ResourceId,
    },
    /// A kind of target this version does not know.
    #[serde(other)]
    Unknown,
}

/// The outcome of an audited action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AuditDecision {
    /// The action was allowed (an approval granted, a change made).
    Allowed,
    /// The action was denied (an approval rejected, an access refused).
    Denied,
    /// A decision this version does not know.
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::UserId;
    use serde_json::json;

    fn event() -> AuditEvent {
        AuditEvent::new(
            TenantId::try_from("acme").unwrap(),
            Principal::User {
                user_id: UserId::try_from("ana").unwrap(),
            },
            AuditAction::Access,
            AuditTarget::Thread {
                thread_id: ThreadId::try_from("thr_1").unwrap(),
            },
            AuditDecision::Denied,
        )
        .at(Timestamp(1_700_000_000_000))
    }

    #[test]
    fn events_have_the_wire_shape_of_rfc_0011() {
        let json = serde_json::to_value(event()).unwrap();
        assert_eq!(
            json,
            json!({
                "tenant_id": "acme",
                "principal": { "type": "user", "user_id": "ana" },
                "action": "access",
                "target": { "type": "thread", "thread_id": "thr_1" },
                "decision": "denied",
                "at": 1_700_000_000_000_i64,
            })
        );
        let back: AuditEvent = serde_json::from_value(json).unwrap();
        assert_eq!(back, event());
    }

    #[test]
    fn unknown_kinds_read_back_as_unknown() {
        let mut json = serde_json::to_value(event()).unwrap();
        json["action"] = json!("export");
        json["target"] = json!({ "type": "dataset", "dataset_id": "d1" });
        json["decision"] = json!("deferred");
        let back: AuditEvent = serde_json::from_value(json).unwrap();
        assert_eq!(back.action, AuditAction::Unknown);
        assert_eq!(back.target, AuditTarget::Unknown);
        assert_eq!(back.decision, AuditDecision::Unknown);
    }

    #[test]
    fn the_tenant_target_has_only_its_type() {
        let json = serde_json::to_value(AuditTarget::Tenant).unwrap();
        assert_eq!(json, json!({ "type": "tenant" }));
    }
}
