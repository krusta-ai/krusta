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
use crate::id::{
    AgentId, ID_PATTERN, MAX_ID_LEN, MAX_USER_ID_LEN, RunId, ServiceAccountId, TenantId,
    USER_ID_PATTERN, UserId,
};
use crate::scope::Scope;

/// The deepest `on_behalf_of` chain a [`Principal`] may have: an agent acting for an agent
/// acting for ... a user, at most this many agents deep.
pub const MAX_DELEGATION_DEPTH: usize = 8;

/// Who acts: a user, a service account, or an agent acting for one of them. `Unknown` (a
/// kind this version does not know) never matches an owner and is never allowed anything.
/// An agent principal is built with [`Principal::agent`], which checks the chain depth;
/// deserializing checks it too.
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
    /// An agent during a run. It may do at most what `on_behalf_of` may do. Built with
    /// [`Principal::agent`], which checks the chain depth.
    #[non_exhaustive]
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

    /// The user at the end of the `on_behalf_of` chain, if the subject is a user.
    ///
    /// ```
    /// use krusta_core::id::UserId;
    /// use krusta_core::principal::Principal;
    ///
    /// let ana = UserId::try_from("ana")?;
    /// let principal = Principal::User { user_id: ana.clone() };
    /// assert_eq!(principal.user_id(), Some(&ana));
    /// assert_eq!(Principal::Unknown.user_id(), None);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn user_id(&self) -> Option<&UserId> {
        match self.subject() {
            Self::User { user_id } => Some(user_id),
            _ => None,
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

// The deserialize shape of `Principal`, read before the depth check. Its variant docs feed
// `Principal`'s JSON Schema, so keep the variants and their docs the same as `Principal`'s.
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
/// storage keys, indexes and the records that name an author (RFC 0017). Built by
/// [`Principal::key`], or read with `TryFrom<String>`, which checks the id.
///
/// ```
/// use krusta_core::id::UserId;
/// use krusta_core::principal::{Principal, PrincipalKey};
///
/// let ana = Principal::User { user_id: UserId::try_from("ana")? };
/// let key: PrincipalKey = "user:ana".parse()?;
/// assert_eq!(ana.key(), Some(key));
/// assert!(PrincipalKey::try_from("agent:x").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PrincipalKey(String);

const USER_PREFIX: &str = "user:";
const SERVICE_ACCOUNT_PREFIX: &str = "service_account:";

/// `pattern` (an anchored id pattern) with `prefix` after its `^`, so the key's schema
/// follows the id's.
fn with_prefix(prefix: &str, pattern: &str) -> String {
    format!("^{prefix}{}", pattern.trim_start_matches('^'))
}

impl TryFrom<&str> for PrincipalKey {
    type Error = Error;

    /// See `TryFrom<String>`.
    fn try_from(key: &str) -> Result<Self> {
        Self::try_from(key.to_owned())
    }
}

impl std::str::FromStr for PrincipalKey {
    type Err = Error;

    fn from_str(key: &str) -> Result<Self> {
        Self::try_from(key)
    }
}

impl TryFrom<String> for PrincipalKey {
    type Error = Error;

    /// `invalid_input` unless the key is `user:<id>` with a valid [`UserId`] or
    /// `service_account:<id>` with a valid [`ServiceAccountId`].
    fn try_from(key: String) -> Result<Self> {
        let valid = match key.split_once(':') {
            Some(("user", id)) => UserId::try_from(id).is_ok(),
            Some(("service_account", id)) => ServiceAccountId::try_from(id).is_ok(),
            _ => false,
        };
        if valid {
            Ok(Self(key))
        } else {
            Err(Error::invalid_input(
                "a principal key is `user:<id>` or `service_account:<id>`",
            ))
        }
    }
}

impl JsonSchema for PrincipalKey {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PrincipalKey".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "The subject of a principal: `user:<id>` or `service_account:<id>`.",
            "type": "string",
            "anyOf": [
                {
                    "maxLength": USER_PREFIX.len() + MAX_USER_ID_LEN,
                    "pattern": with_prefix(USER_PREFIX, USER_ID_PATTERN),
                },
                {
                    "maxLength": SERVICE_ACCOUNT_PREFIX.len() + MAX_ID_LEN,
                    "pattern": with_prefix(SERVICE_ACCOUNT_PREFIX, ID_PATTERN),
                },
            ],
        })
    }
}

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

    /// The owner of what this caller creates: the [`subject`](Principal::subject) of its
    /// principal, so a record an agent creates belongs to the user or service account it
    /// acts for. `None` when authentication is off.
    pub fn owner(&self) -> Option<Principal> {
        self.principal.as_ref().map(|p| p.subject().clone())
    }

    /// Whether this caller owns a record of `tenant` whose owner is `owner`: the caller's
    /// tenant and the same subject. A caller without a principal (authentication off)
    /// owns exactly the records without an owner; a principal whose subject is `Unknown`
    /// owns nothing.
    ///
    /// ```
    /// use krusta_core::id::{TenantId, UserId};
    /// use krusta_core::principal::{Caller, Principal};
    /// use krusta_core::scope::Scope;
    ///
    /// let user = |id: &str| -> krusta_core::Result<Caller> {
    ///     let user_id = UserId::try_from(id)?;
    ///     Ok(Caller::new(Some(Principal::User { user_id }), Scope::local()))
    /// };
    /// let ana = user("ana")?;
    /// let local = TenantId::local();
    /// assert!(ana.owns(&local, ana.owner().as_ref()));
    /// assert!(!ana.owns(&TenantId::try_from("acme")?, ana.owner().as_ref()));
    /// assert!(!user("bia")?.owns(&local, ana.owner().as_ref()));
    /// assert!(!ana.owns(&local, None));
    /// assert!(Caller::default().owns(&local, None));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn owns(&self, tenant: &TenantId, owner: Option<&Principal>) -> bool {
        if *tenant != self.scope.tenant_id {
            return false;
        }
        match (&self.principal, owner) {
            (None, None) => true,
            (Some(principal), Some(owner)) => {
                principal.key().is_some() && principal.subject() == owner
            }
            _ => false,
        }
    }
}

/// An owner read back from a backend's own column: a [`Principal`], or the owner object
/// of earlier releases (see [`Thread::owner`](crate::connector::Thread::owner)). Backends
/// that keep the owner apart from the record deserialize this and store the `Principal`.
///
/// ```
/// use krusta_core::principal::StoredOwner;
///
/// let earlier: StoredOwner = serde_json::from_str(r#"{"user_id": "ana"}"#)?;
/// let current: StoredOwner = serde_json::from_str(r#"{"type": "user", "user_id": "ana"}"#)?;
/// assert_eq!(earlier, current);
/// assert!(earlier.0.is_some());
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct StoredOwner(
    #[serde(deserialize_with = "deserialize_stored_owner")] pub Option<Principal>,
);

/// The owner object of earlier releases: untagged, with optional user and tenant.
#[derive(Deserialize)]
struct EarlierOwner {
    #[serde(default)]
    user_id: Option<String>,
    #[serde(default)]
    tenant_id: Option<String>,
}

/// Reads a stored owner: a [`Principal`], or the owner object of earlier releases
/// (`{"user_id": ...}`, untagged), which reads as [`Principal::User`]. An earlier owner
/// with a `tenant_id` fails: which tenant its record belongs to is the operator's call
/// (RFC 0011, "Breaking changes"), never a silent guess.
pub(crate) fn deserialize_stored_owner<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Principal>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;

    let Some(value) = Option::<serde_json::Value>::deserialize(deserializer)? else {
        return Ok(None);
    };
    if value.get("type").is_some() {
        return Principal::deserialize(value)
            .map(Some)
            .map_err(D::Error::custom);
    }
    let earlier = EarlierOwner::deserialize(value).map_err(D::Error::custom)?;
    if earlier.tenant_id.is_some() {
        return Err(D::Error::custom(
            "an owner with a tenant from an earlier release needs a migration to a tenant (RFC 0011)",
        ));
    }
    earlier
        .user_id
        .map(|id| UserId::try_from(id).map(|user_id| Principal::User { user_id }))
        .transpose()
        .map_err(D::Error::custom)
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

    /// The wire form is the key string, read back through the same check.
    #[test]
    fn principal_keys_go_on_the_wire_checked() {
        let key: PrincipalKey = "service_account:svc:x".parse().unwrap();
        let wire = serde_json::to_value(&key).unwrap();
        assert_eq!(wire, json!("service_account:svc:x"));
        assert_eq!(serde_json::from_value::<PrincipalKey>(wire).unwrap(), key);
        for bad in [
            "agent:x",
            "user:",
            "service_account:a b",
            "user:a\u{1}",
            "ana",
        ] {
            assert!(
                serde_json::from_value::<PrincipalKey>(json!(bad)).is_err(),
                "{bad}"
            );
        }
        let longest = format!("user:{}", "a".repeat(MAX_USER_ID_LEN));
        assert!(PrincipalKey::try_from(longest).is_ok());
        let too_long = format!("service_account:{}", "a".repeat(MAX_ID_LEN + 1));
        assert!(PrincipalKey::try_from(too_long).is_err());
        let schema = serde_json::to_value(schemars::schema_for!(PrincipalKey)).unwrap();
        assert_eq!(
            schema["anyOf"][0]["pattern"],
            json!(format!("^user:{}", &USER_ID_PATTERN[1..]))
        );
        assert_eq!(schema["anyOf"][0]["maxLength"], json!(5 + MAX_USER_ID_LEN));
        assert_eq!(
            schema["anyOf"][1]["pattern"],
            json!(format!("^service_account:{}", &ID_PATTERN[1..]))
        );
        assert_eq!(schema["anyOf"][1]["maxLength"], json!(16 + MAX_ID_LEN));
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

    #[derive(Debug, Deserialize)]
    struct Stored {
        #[serde(default, deserialize_with = "deserialize_stored_owner")]
        owner: Option<Principal>,
    }

    #[test]
    fn stored_owners_of_earlier_releases_still_read() {
        let read = |owner: serde_json::Value| {
            serde_json::from_value::<Stored>(json!({ "owner": owner })).map(|s| s.owner)
        };
        assert_eq!(read(json!({ "user_id": "ana" })).unwrap(), Some(ana()));
        assert_eq!(
            read(json!({ "type": "user", "user_id": "ana" })).unwrap(),
            Some(ana())
        );
        assert_eq!(read(json!(null)).unwrap(), None);
        assert_eq!(read(json!({})).unwrap(), None);
        assert!(read(json!({ "user_id": "ana", "tenant_id": "acme" })).is_err());
        assert!(read(json!({ "tenant_id": "acme" })).is_err());
        assert!(read(json!({ "user_id": "" })).is_err());
        let missing: Stored = serde_json::from_value(json!({})).unwrap();
        assert_eq!(missing.owner, None);
    }

    #[test]
    fn unknown_subjects_own_nothing() {
        let unknown = Caller::new(Some(Principal::Unknown), Scope::local());
        let tenant = TenantId::local();
        assert!(!unknown.owns(&tenant, None));
        assert!(!unknown.owns(&tenant, Some(&Principal::Unknown)));
    }

    #[test]
    fn an_agent_owns_what_its_user_owns() {
        let agent = Principal::agent(AgentId::try_from("a").unwrap(), RunId::generate(), ana());
        let caller = Caller::new(Some(agent.unwrap()), Scope::local());
        assert_eq!(caller.owner(), Some(ana()));
        assert!(caller.owns(&TenantId::local(), Some(&ana())));
    }

    #[test]
    fn callers_default_to_the_local_scope() {
        let caller: Caller = serde_json::from_value(json!({})).unwrap();
        assert_eq!(caller, Caller::default());
        assert_eq!(caller.scope, Scope::local());
    }
}
