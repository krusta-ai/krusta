//! Who acts: principals and callers (RFC 0011).
//!
//! A [`Principal`] is a user, a service account, or an agent acting for one of them. A
//! [`Caller`] is what the server knows about the principal of a request: who it is, the
//! [`Scope`] it acts in and its roles there. Authenticators build callers from the
//! credential (a token claim, an API key), never from a request body or a header the
//! client chooses.

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::id::{AgentId, RunId, ServiceAccountId, UserId};
use crate::scope::Scope;

/// The deepest `on_behalf_of` chain a [`Principal`] may have: an agent acting for an agent
/// acting for ... a user, at most this many agents deep.
pub const MAX_DELEGATION_DEPTH: usize = 8;

/// Who acts. `Unknown` (a kind this version does not know) never matches an owner and is
/// never allowed anything.
///
/// Build an agent principal with [`Principal::agent`], which checks the chain depth;
/// deserializing checks it too.
///
/// ```
/// use krusta_core::id::{AgentId, RunId, UserId};
/// use krusta_core::principal::Principal;
///
/// let ana = Principal::User { user_id: UserId::try_from("ana")? };
/// let agent = Principal::agent(AgentId::try_from("support")?, RunId::generate(), ana.clone())?;
/// // A record the agent creates belongs to the user it acts for.
/// assert_eq!(agent.subject(), &ana);
/// assert_eq!(agent.key().map(String::from).as_deref(), Some("user:ana"));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", try_from = "PrincipalRepr")]
#[non_exhaustive]
pub enum Principal {
    /// A user of the application.
    User {
        /// The user.
        user_id: UserId,
    },
    /// A service account: the identity behind an API key.
    ServiceAccount {
        /// The service account.
        service_account_id: ServiceAccountId,
    },
    /// An agent during a run. It may do at most what `on_behalf_of` may do.
    Agent {
        /// The agent.
        agent_id: AgentId,
        /// The run the agent acts in.
        run_id: RunId,
        /// Who the agent acts for.
        on_behalf_of: Box<Principal>,
    },
    /// A kind of principal this version does not know.
    Unknown,
}

impl Principal {
    /// An agent acting for `on_behalf_of` in `run_id`.
    ///
    /// # Errors
    ///
    /// `invalid_input` when the chain would be deeper than [`MAX_DELEGATION_DEPTH`] agents.
    pub fn agent(agent_id: AgentId, run_id: RunId, on_behalf_of: Principal) -> Result<Self> {
        let principal = Self::Agent {
            agent_id,
            run_id,
            on_behalf_of: Box::new(on_behalf_of),
        };
        check_depth(&principal)?;
        Ok(principal)
    }

    /// The user or service account (or `Unknown`) at the end of the `on_behalf_of` chain.
    pub fn subject(&self) -> &Principal {
        let mut principal = self;
        while let Self::Agent { on_behalf_of, .. } = principal {
            principal = on_behalf_of;
        }
        principal
    }

    /// The canonical key of [`subject`](Self::subject), used in storage keys. `None` when
    /// the subject is `Unknown`.
    pub fn key(&self) -> Option<PrincipalKey> {
        match self.subject() {
            Self::User { user_id } => Some(PrincipalKey(format!("user:{user_id}"))),
            Self::ServiceAccount { service_account_id } => Some(PrincipalKey(format!(
                "service_account:{service_account_id}"
            ))),
            Self::Agent { .. } | Self::Unknown => None,
        }
    }

    /// How many agents deep the `on_behalf_of` chain is: 0 for a user.
    fn depth(&self) -> usize {
        let mut depth = 0;
        let mut principal = self;
        while let Self::Agent { on_behalf_of, .. } = principal {
            depth += 1;
            principal = on_behalf_of;
        }
        depth
    }
}

fn check_depth(principal: &Principal) -> Result<()> {
    let depth = principal.depth();
    if depth > MAX_DELEGATION_DEPTH {
        return Err(Error::invalid_input(format!(
            "an agent may act on behalf of at most {MAX_DELEGATION_DEPTH} levels, got {depth}"
        )));
    }
    Ok(())
}

/// Who acts: a user, a service account, or an agent acting for one of them (at most 8
/// agents deep). A `type` this version does not know reads as `unknown`, which is never
/// allowed anything.
///
/// The wire shape of [`Principal`], read before the depth check (its schema is
/// `Principal`'s).
#[derive(Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[schemars(rename = "Principal")]
enum PrincipalRepr {
    /// A user of the application.
    User {
        /// The user.
        user_id: UserId,
    },
    /// A service account: the identity behind an API key.
    ServiceAccount {
        /// The service account.
        service_account_id: ServiceAccountId,
    },
    /// An agent during a run. It may do at most what `on_behalf_of` may do.
    Agent {
        /// The agent.
        agent_id: AgentId,
        /// The run the agent acts in.
        run_id: RunId,
        /// Who the agent acts for.
        on_behalf_of: Box<Principal>,
    },
    /// A kind of principal this version does not know.
    #[serde(other)]
    Unknown,
}

impl TryFrom<PrincipalRepr> for Principal {
    type Error = Error;
    fn try_from(repr: PrincipalRepr) -> Result<Self> {
        let principal = match repr {
            PrincipalRepr::User { user_id } => Self::User { user_id },
            PrincipalRepr::ServiceAccount { service_account_id } => {
                Self::ServiceAccount { service_account_id }
            }
            PrincipalRepr::Agent {
                agent_id,
                run_id,
                on_behalf_of,
            } => Self::Agent {
                agent_id,
                run_id,
                on_behalf_of,
            },
            PrincipalRepr::Unknown => Self::Unknown,
        };
        check_depth(&principal)?;
        Ok(principal)
    }
}

/// The subject of a principal as one string, `user:<id>` or `service_account:<id>`, for
/// storage keys and indexes. Built only by [`Principal::key`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PrincipalKey(String);

impl PrincipalKey {
    /// The key as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<PrincipalKey> for String {
    fn from(key: PrincipalKey) -> String {
        key.0
    }
}

impl AsRef<str> for PrincipalKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PrincipalKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What the server knows about the caller of a request: who it is, where it acts and its
/// roles there. Stored with queued runs, so a queued run keeps its caller.
///
/// ```
/// use krusta_core::id::UserId;
/// use krusta_core::principal::{Caller, Principal, ProjectRole};
/// use krusta_core::scope::Scope;
///
/// // Authentication off: no principal, the local scope.
/// assert_eq!(Caller::default(), Caller::new(None, Scope::local()));
///
/// let ana = Principal::User { user_id: UserId::try_from("ana")? };
/// let caller = Caller::new(Some(ana), Scope::local()).with_roles(vec![ProjectRole::Member]);
/// assert_eq!(caller.roles, [ProjectRole::Member]);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Caller {
    /// Who calls; `None` only when authentication is off.
    pub principal: Option<Principal>,
    /// Where the caller acts. Default: [`Scope::local`].
    pub scope: Scope,
    /// Roles in `scope.project_id`, or in the tenant when there is no project.
    pub roles: Vec<ProjectRole>,
}

impl Caller {
    /// A caller in `scope`, with no roles. Authenticators build callers with this.
    pub fn new(principal: Option<Principal>, scope: Scope) -> Self {
        Self {
            principal,
            scope,
            roles: Vec::new(),
        }
    }

    /// The same caller with `roles`.
    #[must_use]
    pub fn with_roles(self, roles: Vec<ProjectRole>) -> Self {
        Self { roles, ..self }
    }
}

/// A built-in role in a project or tenant. `Unknown` (a role this version does not know)
/// grants nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProjectRole {
    /// Manages the project: members, keys, budget.
    Owner,
    /// Runs agents and reads the project's threads.
    Member,
    /// Approves tool calls that need approval.
    Approver,
    /// Reads only.
    Viewer,
    /// A role this version does not know.
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ana() -> Principal {
        Principal::User {
            user_id: UserId::try_from("ana").unwrap(),
        }
    }

    fn chain(depth: usize) -> Principal {
        (0..depth).fold(ana(), |inner, _| Principal::Agent {
            agent_id: AgentId::try_from("a").unwrap(),
            run_id: RunId::try_from("r").unwrap(),
            on_behalf_of: Box::new(inner),
        })
    }

    #[test]
    fn principals_are_tagged_on_the_wire() {
        let agent = chain(1);
        let json = serde_json::to_value(&agent).unwrap();
        assert_eq!(
            json,
            json!({
                "type": "agent",
                "agent_id": "a",
                "run_id": "r",
                "on_behalf_of": { "type": "user", "user_id": "ana" }
            })
        );
        assert_eq!(serde_json::from_value::<Principal>(json).unwrap(), agent);
    }

    #[test]
    fn unknown_kinds_read_as_unknown_and_have_no_key() {
        let principal: Principal =
            serde_json::from_value(json!({ "type": "robot", "id": "x" })).unwrap();
        assert_eq!(principal, Principal::Unknown);
        assert_eq!(principal.key(), None);
        let agent = AgentId::try_from("a").unwrap();
        let acting_for_unknown = Principal::agent(agent, RunId::generate(), principal).unwrap();
        assert_eq!(acting_for_unknown.key(), None);
    }

    #[test]
    fn service_accounts_have_their_own_key() {
        let svc = Principal::ServiceAccount {
            service_account_id: ServiceAccountId::try_from("ci").unwrap(),
        };
        assert_eq!(svc.key().unwrap().as_str(), "service_account:ci");
    }

    #[test]
    fn delegation_deeper_than_the_limit_is_rejected() {
        let deepest = chain(MAX_DELEGATION_DEPTH);
        let json = serde_json::to_value(&deepest).unwrap();
        assert!(serde_json::from_value::<Principal>(json).is_ok());

        let agent = AgentId::try_from("a").unwrap();
        let err = Principal::agent(agent, RunId::generate(), deepest.clone()).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);

        let too_deep = serde_json::to_value(chain(MAX_DELEGATION_DEPTH + 1)).unwrap();
        assert!(serde_json::from_value::<Principal>(too_deep).is_err());
    }

    #[test]
    fn unknown_roles_read_as_unknown() {
        let role: ProjectRole = serde_json::from_value(json!("auditor")).unwrap();
        assert_eq!(role, ProjectRole::Unknown);
    }

    #[test]
    fn callers_default_to_the_local_scope() {
        let caller: Caller = serde_json::from_value(json!({})).unwrap();
        assert_eq!(caller, Caller::default());
        assert_eq!(caller.scope, Scope::local());
    }
}
