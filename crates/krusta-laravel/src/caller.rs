//! The caller of a Laravel request, as Krusta sees it.

use krusta_core::id::{TenantId, UserId};
use krusta_core::principal::{Caller, Principal};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::{Error, Result};
use laravel::auth::{Auth, Authenticatable};
use serde::Serialize;
use serde_json::Value;

/// A Laravel user type that can call Krusta.
///
/// [`KIND`](Self::KIND) namespaces the user's ids, so a `User` with id 5 and an `ApiClient`
/// with id 5 are different callers: their Krusta user ids are `user:5` and `api_client:5`.
///
/// [`tenant`](Self::tenant) names the user's tenant (RFC 0011), such as their current team,
/// for an app that serves several:
///
/// ```ignore
/// impl krusta_laravel::KrustaUser for User {
///     const KIND: &'static str = "user";
///     fn tenant(&self) -> Option<String> {
///         self.current_team_id.map(|team| format!("team:{team}"))
///     }
/// }
/// ```
pub trait KrustaUser: Authenticatable {
    /// Short, stable, lowercase name matching `[a-z][a-z0-9_]*`.
    ///
    /// Changing it orphans the threads and runs of every user of this type.
    const KIND: &'static str;

    /// The user's tenant (RFC 0011), or `None` for the `default` tenant (the default).
    ///
    /// A plain read of the loaded user, such as a `current_team_id` field, never a query:
    /// an app whose tenant needs one loads it into the user (its own `UserProvider`, or a
    /// `RequestGuard` whose lookup joins the team). [`caller`] checks it once as a
    /// [`TenantId`] (1 to 128 characters among `A-Z a-z 0-9 _ - . :`).
    ///
    /// Krusta trusts the value as given, so it must name a tenant the user belongs to: the
    /// app checks membership when the user switches teams, leaves one or is removed from
    /// one. `Some` needs the server in `TenancyMode::Multi` (`.tenancy(..)` on the builder
    /// passed to [`Krusta::new`](crate::Krusta::new)); in `Single` that user is answered
    /// `401`, and in `Multi` a user whose tenant is `None` is.
    fn tenant(&self) -> Option<String> {
        None
    }
}

/// The caller of the current request as a Krusta [`RequestContext`], or `None` for a guest.
///
/// The user id is `<KIND>:<id>`, where `id` is the user's id: a number as written, a string
/// without quotes. The scope is the user's [`tenant`](KrustaUser::tenant). Both come from
/// the user `Auth<U>` loaded once for the request. Use it for runs started from app code,
/// so the API shows them to the same user.
///
/// # Errors
///
/// - `invalid_input` when `U::KIND` is not `[a-z][a-z0-9_]*`, the id is neither a
///   string nor a number, `<KIND>:<id>` is not a valid `UserId` (for example longer
///   than 256 characters), or the user's tenant is not a valid `TenantId`.
/// - `backend` when Laravel fails to resolve the user (for example, the database is down).
pub async fn caller<U: KrustaUser>(auth: &Auth<U>) -> Result<Option<RequestContext>> {
    let user = auth.user().await.map_err(Error::backend)?;
    user.as_ref().map(context_of).transpose()
}

/// The [`RequestContext`] of `user`: its id as the principal, its tenant as the scope.
fn context_of<U: KrustaUser>(user: &U) -> Result<RequestContext> {
    let user_id = UserId::try_from(caller_id(U::KIND, &user.auth_id())?)?;
    let scope = match user.tenant() {
        None => Scope::local(),
        Some(tenant) => Scope::tenant(TenantId::try_from(tenant.as_str())?),
    };
    Ok(RequestContext::new(Caller::new(
        Some(Principal::User { user_id }),
        scope,
    )))
}

/// Builds `<kind>:<id>` from a user type's kind and its id.
fn caller_id(kind: &str, id: &impl Serialize) -> Result<String> {
    if !is_valid_kind(kind) {
        return Err(Error::invalid_input(format!(
            "KrustaUser::KIND `{kind}` must match [a-z][a-z0-9_]*"
        )));
    }
    let id = match serde_json::to_value(id).map_err(Error::backend)? {
        Value::String(id) => id,
        Value::Number(id) => id.to_string(),
        other => {
            return Err(Error::invalid_input(format!(
                "a user id must be a string or a number, not `{other}`"
            )));
        }
    };
    Ok(format!("{kind}:{id}"))
}

fn is_valid_kind(kind: &str) -> bool {
    let mut chars = kind.chars();
    chars.next().is_some_and(|first| first.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::ErrorCode;
    use laravel::hash::PasswordHash;

    /// A user of team `team`, if any.
    #[derive(Debug, Clone)]
    struct Member {
        id: u64,
        team: Option<&'static str>,
    }

    impl Authenticatable for Member {
        type Id = u64;

        fn auth_id(&self) -> u64 {
            self.id
        }

        fn auth_password(&self) -> Option<&PasswordHash> {
            None
        }

        fn remember_token(&self) -> Option<&str> {
            None
        }
    }

    impl KrustaUser for Member {
        const KIND: &'static str = "member";

        fn tenant(&self) -> Option<String> {
            self.team.map(|team| format!("team:{team}"))
        }
    }

    #[test]
    fn the_tenant_of_the_user_is_the_scope() {
        let context = context_of(&Member {
            id: 5,
            team: Some("7"),
        })
        .unwrap();
        assert_eq!(
            context.caller.principal,
            Some(Principal::User {
                user_id: UserId::try_from("member:5").unwrap()
            })
        );
        assert_eq!(
            context.caller.scope,
            Scope::tenant(TenantId::try_from("team:7").unwrap())
        );
    }

    #[test]
    fn a_user_without_a_tenant_is_in_the_default_tenant() {
        let context = context_of(&Member { id: 5, team: None }).unwrap();
        assert_eq!(context.caller.scope, Scope::local());
    }

    #[test]
    fn a_tenant_that_is_not_valid_is_invalid_input() {
        let error = context_of(&Member {
            id: 5,
            team: Some("a b"),
        })
        .unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidInput);
    }

    #[test]
    fn numeric_ids_are_written_as_numbers() {
        assert_eq!(caller_id("user", &5_i64).ok().as_deref(), Some("user:5"));
    }

    #[test]
    fn string_ids_lose_their_quotes() {
        let id = caller_id("api_client", &"0199f3c2").ok();
        assert_eq!(id.as_deref(), Some("api_client:0199f3c2"));
    }

    #[test]
    fn kinds_keep_equal_ids_apart() {
        assert_ne!(caller_id("user", &5).ok(), caller_id("api_client", &5).ok());
    }

    #[test]
    fn invalid_kinds_are_rejected() {
        for kind in ["", "User", "1user", "user:admin", "api-client"] {
            let error = caller_id(kind, &5).err().map(|e| e.code());
            assert_eq!(error, Some(ErrorCode::InvalidInput), "kind `{kind}`");
        }
    }

    #[test]
    fn ids_that_are_not_strings_or_numbers_are_rejected() {
        let error = caller_id("user", &vec![1, 2]).err().map(|e| e.code());
        assert_eq!(error, Some(ErrorCode::InvalidInput));
    }
}
