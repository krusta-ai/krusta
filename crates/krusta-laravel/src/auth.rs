//! The auth bridge: Laravel authenticates, Krusta trusts the result through a request
//! extension, which clients cannot set.

use async_trait::async_trait;
use axum::http::HeaderMap;
use axum::http::request::Parts;
use krusta_core::runner::RequestContext;
use krusta_core::{Error, Result};
use krusta_server::Authenticator;

/// The Laravel user of a forwarded request. Only [`forward`](crate::forward) creates one
/// (the field is private), so a client cannot pick its own caller.
#[derive(Debug, Clone)]
pub struct LaravelCaller {
    context: RequestContext,
}

impl LaravelCaller {
    pub(crate) fn new(context: RequestContext) -> Self {
        Self { context }
    }
}

/// Authenticator installed by [`Krusta::new`](crate::Krusta::new): lets in requests that
/// carry a [`LaravelCaller`], as that user, and rejects the rest with `unauthorized`.
///
/// ```
/// use axum::http::Request;
/// use krusta_core::ErrorCode;
/// use krusta_laravel::LaravelAuth;
/// use krusta_server::Authenticator;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// // A bearer token alone never identifies a Laravel user.
/// let (parts, ()) = Request::builder()
///     .header("authorization", "Bearer anything")
///     .body(())?
///     .into_parts();
/// let err = LaravelAuth.authenticate_parts(&parts).await.unwrap_err();
/// assert_eq!(err.code(), ErrorCode::Unauthorized);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct LaravelAuth;

#[async_trait]
impl Authenticator for LaravelAuth {
    /// Always `unauthorized`: headers alone never identify a Laravel user.
    async fn authenticate(&self, _headers: &HeaderMap) -> Result<RequestContext> {
        Err(unauthorized())
    }

    /// The [`LaravelCaller`] extension's context when present, `unauthorized` otherwise.
    async fn authenticate_parts(&self, parts: &Parts) -> Result<RequestContext> {
        parts
            .extensions
            .get::<LaravelCaller>()
            .map(|caller| caller.context.clone())
            .ok_or_else(unauthorized)
    }
}

fn unauthorized() -> Error {
    Error::unauthorized("sign in to the app to use Krusta")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Request;
    use krusta_core::ErrorCode;

    fn parts(caller: Option<LaravelCaller>) -> Parts {
        let mut request = Request::new(());
        if let Some(caller) = caller {
            request.extensions_mut().insert(caller);
        }
        request.into_parts().0
    }

    #[tokio::test]
    async fn the_extension_is_the_caller() {
        let caller = LaravelCaller::new(RequestContext::for_user(
            "user:5".try_into().expect("a valid id"),
        ));
        let context = LaravelAuth.authenticate_parts(&parts(Some(caller))).await;
        assert_eq!(
            context
                .ok()
                .and_then(|c| c.caller.principal)
                .and_then(|p| p.user_id().map(ToString::to_string))
                .as_deref(),
            Some("user:5")
        );
    }

    #[tokio::test]
    async fn without_the_extension_the_request_is_unauthorized() {
        let error = LaravelAuth.authenticate_parts(&parts(None)).await.err();
        assert_eq!(error.map(|e| e.code()), Some(ErrorCode::Unauthorized));
    }

    #[tokio::test]
    async fn headers_never_authenticate() {
        let error = LaravelAuth.authenticate(&HeaderMap::new()).await.err();
        assert_eq!(error.map(|e| e.code()), Some(ErrorCode::Unauthorized));
    }
}
