//! Audit events: a durable record of who decided what (RFC 0011).
//!
//! An [`AuditEvent`] records an approval, a knowledge promotion, a project move, a policy
//! change or a denied access. Events are written through an
//! [`AuditSink`](crate::connector::AuditSink), which only appends: an event is never
//! changed or deleted once recorded.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::id::{ProjectId, ResourceId, RunId, SourceId, TenantId, ThreadId, ToolCallId};
use crate::principal::Principal;
use crate::time::Timestamp;

/// One audited action: who did what to which target, in which tenant, with what outcome.
///
/// ```
/// use krusta_core::audit::{AuditAction, AccessDecision, AuditEvent, AuditTarget};
/// use krusta_core::id::{RunId, TenantId, ToolCallId, UserId};
/// use krusta_core::principal::Principal;
///
/// // Ana approved a tool call that needed approval, and was allowed to.
/// let event = AuditEvent::new(
///     TenantId::try_from("acme")?,
///     Principal::User { user_id: UserId::try_from("ana")? },
///     AuditAction::Approve,
///     AuditTarget::ToolCall {
///         run_id: RunId::generate(),
///         tool_call_id: ToolCallId::try_from("call_1")?,
///     },
///     AccessDecision::Allow,
/// );
/// let json = serde_json::to_value(&event)?;
/// assert_eq!(json["action"], "approve");
/// assert_eq!(json["target"]["type"], "tool_call");
/// assert_eq!(json["decision"], "allow");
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
    /// Whether it was allowed. An event is recorded when the decision is made, whatever
    /// happens to the action afterwards.
    pub decision: AccessDecision,
    /// When it happened, by the clock of whoever built the event. Sinks list events in
    /// the order they were recorded, not by `at`.
    pub at: Timestamp,
}

impl AuditEvent {
    /// An event that happens now.
    pub fn new(
        tenant_id: TenantId,
        principal: Principal,
        action: AuditAction,
        target: AuditTarget,
        decision: AccessDecision,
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

    /// Whether every closed value is one this version knows: `action`, `target`,
    /// `decision` and the principal's subject are not `Unknown`. A sink records only known
    /// events, because an `Unknown` value has already lost what it held.
    ///
    /// # Errors
    ///
    /// `invalid_input` naming the first unknown value.
    pub fn validate(&self) -> Result<()> {
        let unknown = |field: &str| {
            Err(Error::invalid_input(format!(
                "an audit event needs a known {field}"
            )))
        };
        if self.action == AuditAction::Unknown {
            return unknown("action");
        }
        if self.target == AuditTarget::Unknown {
            return unknown("target");
        }
        if self.decision == AccessDecision::Unknown {
            return unknown("decision");
        }
        if self.principal.subject() == &Principal::Unknown {
            return unknown("principal");
        }
        Ok(())
    }

    /// The same event, at another time (an event recorded after the fact, or a test).
    #[must_use]
    pub fn at(self, at: Timestamp) -> Self {
        Self { at, ..self }
    }
}

/// An audited kind of action. The names are those of RFC 0011's authorization `Action`,
/// plus `reject` and `change_policy`, so a denied access records the action that was tried
/// (`delete` with `deny`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AuditAction {
    /// Reading the target.
    Read,
    /// Creating the target.
    Create,
    /// Changing the target.
    Update,
    /// Deleting the target.
    Delete,
    /// Starting a run.
    Run,
    /// Resuming a paused run.
    Resume,
    /// Cancelling a run.
    Cancel,
    /// Approving a tool call that needed approval (RFC 0010). With `deny`, the principal
    /// was not allowed to approve it.
    Approve,
    /// Rejecting a tool call that needed approval (RFC 0010). With `deny`, the principal
    /// was not allowed to reject it.
    Reject,
    /// Promoting knowledge to a wider scope. The target is where the knowledge came from
    /// (its thread, run or source).
    Promote,
    /// Moving a thread or resource to another project.
    MoveProject,
    /// Changing a policy, a role, a limit or a key.
    ChangePolicy,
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
    /// A knowledge source.
    Source {
        /// The source.
        source_id: SourceId,
    },
    /// A kind of target this version does not know.
    #[serde(other)]
    Unknown,
}

/// Whether an action was allowed. The same type answers authorization checks
/// (RFC 0011's `AccessDecision`), so an audited denial and the check that denied it agree.
/// A check that answers `Unknown` counts as `Deny` (fail closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AccessDecision {
    /// The action is allowed.
    Allow,
    /// The action is refused: the principal may not do it.
    Deny,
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
            AuditAction::Read,
            AuditTarget::Thread {
                thread_id: ThreadId::try_from("thr_1").unwrap(),
            },
            AccessDecision::Deny,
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
                "action": "read",
                "target": { "type": "thread", "thread_id": "thr_1" },
                "decision": "deny",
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
        assert_eq!(back.decision, AccessDecision::Unknown);
    }

    #[test]
    fn the_tenant_target_has_only_its_type() {
        let json = serde_json::to_value(AuditTarget::Tenant).unwrap();
        assert_eq!(json, json!({ "type": "tenant" }));
    }

    #[test]
    fn events_with_unknown_values_do_not_validate() {
        assert!(event().validate().is_ok());
        let mut bad = event();
        bad.target = AuditTarget::Unknown;
        let err = bad.validate().unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(err.message().contains("target"), "{}", err.message());
        let mut bad = event();
        bad.principal = Principal::Unknown;
        assert!(bad.validate().is_err());
        let mut bad = event();
        bad.decision = AccessDecision::Unknown;
        assert!(bad.validate().is_err());
        let mut bad = event();
        bad.action = AuditAction::Unknown;
        assert!(bad.validate().is_err());
    }
}
