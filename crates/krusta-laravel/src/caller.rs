//! The caller of a Laravel request, as Krusta sees it.

use krusta_core::id::UserId;
use krusta_core::runner::RequestContext;
use krusta_core::{Error, Result};
use laravel::auth::{Auth, Authenticatable};
use serde::Serialize;
use serde_json::Value;

/// A Laravel user type that can call Krusta.
///
/// [`KIND`](Self::KIND) namespaces the user's ids, so a `User` with id 5 and an `ApiClient`
/// with id 5 are different callers: their Krusta user ids are `user:5` and `api_client:5`.
///
/// ```ignore
/// impl krusta_laravel::KrustaUser for User {
///     const KIND: &'static str = "user";
/// }
/// ```
pub trait KrustaUser: Authenticatable {
    /// Short, stable, lowercase name matching `[a-z][a-z0-9_]*`.
    ///
    /// Changing it orphans the threads and runs of every user of this type.
    const KIND: &'static str;
}

/// The caller of the current request as a Krusta [`RequestContext`], or `None` for a guest.
///
/// The user id is `<KIND>:<id>`, where `id` is the user's `Auth<U>::id()`: a number as
/// written, a string without quotes. Use it for runs started from app code, so the API shows
/// them to the same user.
///
/// # Errors
///
/// - `invalid_input` when `U::KIND` is not `[a-z][a-z0-9_]*`, the id is neither a
///   string nor a number, or `<KIND>:<id>` is not a valid `UserId` (for example longer
///   than 256 characters).
/// - `backend` when Laravel fails to resolve the user (for example, the database is down).
pub async fn caller<U: KrustaUser>(auth: &Auth<U>) -> Result<Option<RequestContext>> {
    let id = auth.id().await.map_err(Error::backend)?;
    id.map(|id| {
        let user_id = UserId::try_from(caller_id(U::KIND, &id)?)?;
        Ok(RequestContext::for_user(user_id))
    })
    .transpose()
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
