//! Authentication: the [`Authenticator`] trait and [`SimpleAuth`] bearer tokens.

use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use krusta_core::id::{TenantId, UserId};
use krusta_core::runner::RequestContext;
use krusta_core::{Error, Result};
use sha2::{Digest, Sha256};

use crate::error::ApiError;

/// Decides who a request comes from.
///
/// Return `Ok(context)` to let the request in, or an error with code `unauthorized` to
/// answer `401`. A context without a principal (`context.caller.principal` is `None`) is
/// also answered `401`, and so is one whose tenant does not fit the server's
/// [`TenancyMode`]: under [`TenancyMode::Single`] (the default) any tenant but `default`,
/// under [`TenancyMode::Multi`] the tenant `default`. Any other error code is answered with
/// its own status.
///
/// The server calls [`authenticate_parts`](Self::authenticate_parts), which by default
/// calls [`authenticate`](Self::authenticate) with the headers. Override it to read
/// something other than headers, such as a request extension set by an outer layer (an
/// extension cannot be set by clients).
///
/// The context's [`caller`](RequestContext::caller) comes from the credential (a token
/// claim, an API key, an extension set by trusted code), never from a request body or a
/// header the client chooses: everything the server shows or changes is decided by it.
///
/// ```
/// use axum::http::{HeaderMap, request::Parts};
/// use krusta_core::id::UserId;
/// use krusta_core::runner::RequestContext;
/// use krusta_core::{Error, Result};
/// use krusta_server::Authenticator;
///
/// /// Trusts the user that an outer layer stored as a request extension.
/// #[derive(Debug, Clone)]
/// struct ForwardedUser(UserId);
///
/// struct ForwardedAuth;
///
/// #[async_trait::async_trait]
/// impl Authenticator for ForwardedAuth {
///     async fn authenticate(&self, _headers: &HeaderMap) -> Result<RequestContext> {
///         Err(Error::unauthorized("headers alone never identify a user"))
///     }
///
///     async fn authenticate_parts(&self, parts: &Parts) -> Result<RequestContext> {
///         match parts.extensions.get::<ForwardedUser>() {
///             Some(ForwardedUser(user)) => Ok(RequestContext::for_user(user.clone())),
///             None => self.authenticate(&parts.headers).await,
///         }
///     }
/// }
/// ```
#[async_trait]
pub trait Authenticator: Send + Sync {
    /// Authenticates a request from its headers.
    async fn authenticate(&self, headers: &HeaderMap) -> Result<RequestContext>;

    /// Authenticates a request from its parts (method, URI, headers and extensions). This
    /// is what the server calls. The default calls [`authenticate`](Self::authenticate)
    /// with `parts.headers`.
    async fn authenticate_parts(&self, parts: &Parts) -> Result<RequestContext> {
        self.authenticate(&parts.headers).await
    }
}

/// Static bearer tokens (`Authorization: Bearer <token>`).
///
/// Tokens are kept as SHA-256 digests and compared in constant time: neither a token's
/// content nor its length leaks through response timing, and with several tokens every
/// digest is compared, so timing does not reveal which one matched.
///
/// ```
/// use krusta_server::SimpleAuth;
///
/// let auth = SimpleAuth::new().token("s3cret-token", "ana")?;
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone, Default)]
pub struct SimpleAuth {
    tokens: Vec<([u8; 32], UserId)>,
}

impl std::fmt::Debug for SimpleAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimpleAuth")
            .field("tokens", &self.tokens.len())
            .finish()
    }
}

/// Name of the environment variable read by [`SimpleAuth::from_env`].
pub const API_KEY_ENV: &str = "KRUSTA_API_KEY";

impl SimpleAuth {
    /// No tokens: every request is rejected until [`SimpleAuth::token`] adds one.
    pub fn new() -> Self {
        Self::default()
    }

    /// Accepts `token` as user `user_id`.
    ///
    /// Surrounding whitespace is trimmed (as it is from the `Authorization` header), so a
    /// token read from a file with a trailing newline still matches. After trimming, the
    /// token must be non-empty visible ASCII without spaces, or `invalid_input` is
    /// returned: anything else could never be sent in an HTTP header. `user_id` must be a
    /// valid [`UserId`], or `invalid_input` is returned.
    pub fn token(mut self, token: impl Into<String>, user_id: impl Into<String>) -> Result<Self> {
        let token = token.into();
        let token = token.trim();
        if token.is_empty() {
            return Err(Error::invalid_input("API token must not be empty"));
        }
        if !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::invalid_input(
                "API token must be visible ASCII, without spaces",
            ));
        }
        let user_id = UserId::try_from(user_id.into())?;
        self.tokens.push((digest(token.as_bytes()), user_id));
        Ok(self)
    }

    /// Reads one token from `KRUSTA_API_KEY`, as user `default`. `Ok(None)` when unset.
    pub fn from_env() -> Result<Option<Self>> {
        match std::env::var(API_KEY_ENV) {
            Ok(token) => Self::new().token(token, "default").map(Some),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Constant-time equality of two digests: no early exit on the first difference.
fn digests_equal(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

/// The bearer token of a request, if any.
fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| token.trim())
        .filter(|t| !t.is_empty())
}

#[async_trait]
impl Authenticator for SimpleAuth {
    async fn authenticate(&self, headers: &HeaderMap) -> Result<RequestContext> {
        let presented = bearer(headers).map(|t| digest(t.as_bytes()));
        let mut user = None;
        if let Some(presented) = presented {
            for (expected, user_id) in &self.tokens {
                // No `break`: compare every token so timing does not tell which matched.
                if digests_equal(&presented, expected) && user.is_none() {
                    user = Some(user_id);
                }
            }
        }
        user.cloned()
            .map(RequestContext::for_user)
            .ok_or_else(|| Error::unauthorized("missing or invalid API token"))
    }
}

/// The authenticated caller. Use it as an extractor in custom routes.
///
/// Without an authenticator configured, it holds an empty context.
#[derive(Debug, Clone, Default)]
pub struct CallerContext(pub RequestContext);

impl<S: Send + Sync> FromRequestParts<S> for CallerContext {
    type Rejection = std::convert::Infallible;

    // Not `async fn`: there is nothing to await, and clippy (`unused_async_trait_impl`)
    // asks for a ready future instead.
    fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> impl Future<Output = std::result::Result<Self, Self::Rejection>> + Send {
        std::future::ready(Ok(parts
            .extensions
            .get::<Self>()
            .cloned()
            .unwrap_or_default()))
    }
}

/// How a server maps callers to tenants (RFC 0006, "Ownership"; RFC 0011). Set it with
/// [`ServerBuilder::tenancy`](crate::ServerBuilder::tenancy). The `/v1` routes are the
/// same in both modes: the tenant comes from the [`Authenticator`], never from the URL or
/// the body.
///
/// ```
/// use std::sync::Arc;
/// use krusta_server::{Server, SimpleAuth, TenancyMode};
///
/// let server = Server::builder()
///     .auth(Arc::new(SimpleAuth::new().token("change-me", "admin")?))
///     .tenancy(TenancyMode::Multi)
///     .build()?;
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum TenancyMode {
    /// Every caller is in the tenant `default` ([`TenantId::local`]). A caller whose
    /// authenticator set another tenant is answered `401`, so a misconfigured server fails
    /// loudly instead of mixing tenants.
    #[default]
    Single,
    /// The authenticator sets the tenant of each caller. A caller left in `default` is
    /// answered `401` (unless authentication is off), so an authenticator that forgets the
    /// tenant fails loudly; an app that wants a real tenant named `default` picks another
    /// name.
    Multi,
}

impl TenancyMode {
    /// Checks the tenant of an authenticated caller: `Ok` when the mode accepts it, else
    /// the `unauthorized` error the server answers.
    fn admit(self, tenant: &TenantId) -> Result<()> {
        let local = *tenant == TenantId::local();
        match self {
            Self::Single if !local => Err(Error::unauthorized(
                "this server serves the `default` tenant only",
            )),
            Self::Multi if local => Err(Error::unauthorized(
                "the authenticator named no tenant, and this server is multi-tenant",
            )),
            Self::Single | Self::Multi => Ok(()),
        }
    }
}

/// What the authentication middleware needs: the authenticator, if any, and the mode.
#[derive(Clone)]
pub(crate) struct AuthState {
    pub(crate) auth: Option<Arc<dyn Authenticator>>,
    pub(crate) tenancy: TenancyMode,
}

/// Middleware: authenticates the request and stores the [`CallerContext`] in its extensions.
pub(crate) async fn require_auth(
    State(state): State<AuthState>,
    request: Request,
    next: Next,
) -> Response {
    let (mut parts, body) = request.into_parts();
    let context = match &state.auth {
        Some(auth) => match authenticate(auth.as_ref(), state.tenancy, &parts).await {
            Ok(context) => context,
            Err(err) => return ApiError(err).into_response(),
        },
        // Authentication off: every caller is anonymous, in `default`, in both modes.
        None => RequestContext::default(),
    };
    parts.extensions.insert(CallerContext(context));
    next.run(Request::from_parts(parts, body)).await
}

/// Runs `auth` and checks what it returned against `tenancy`.
async fn authenticate(
    auth: &dyn Authenticator,
    tenancy: TenancyMode,
    parts: &Parts,
) -> Result<RequestContext> {
    let context = auth.authenticate_parts(parts).await?;
    // A context without a principal would share the ownerless data of callers with
    // authentication off (RFC 0006, "Ownership"): fail loudly instead.
    if context.caller.principal.is_none() {
        return Err(Error::unauthorized("the authenticator named no caller"));
    }
    tenancy.admit(&context.caller.scope.tenant_id)?;
    Ok(context)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use krusta_core::ErrorCode;

    fn headers(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
        h
    }

    #[tokio::test]
    async fn valid_and_invalid_tokens() {
        let auth = SimpleAuth::new()
            .token("alpha", "ana")
            .unwrap()
            .token("beta", "bia")
            .unwrap();
        let ctx = auth.authenticate(&headers("Bearer beta")).await.unwrap();
        assert_eq!(user_of(&ctx), Some("bia"));
        let ctx = auth.authenticate(&headers("bearer alpha")).await.unwrap();
        assert_eq!(user_of(&ctx), Some("ana"));
        for bad in [
            "Bearer gamma",
            "Bearer alph",
            "Basic alpha",
            "alpha",
            "Bearer ",
        ] {
            let err = auth.authenticate(&headers(bad)).await.unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unauthorized, "{bad}");
        }
        let err = auth.authenticate(&HeaderMap::new()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unauthorized);
    }

    fn user_of(ctx: &RequestContext) -> Option<&str> {
        ctx.caller
            .principal
            .as_ref()
            .and_then(|p| p.user_id())
            .map(UserId::as_str)
    }

    #[test]
    fn empty_tokens_are_rejected() {
        assert!(SimpleAuth::new().token("  ", "x").is_err());
    }

    #[test]
    fn invalid_user_ids_are_rejected() {
        let err = SimpleAuth::new().token("alpha", "").unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }

    #[tokio::test]
    async fn configured_tokens_are_trimmed() {
        let auth = SimpleAuth::new().token(" alpha\n", "ana").unwrap();
        let ctx = auth.authenticate(&headers("Bearer alpha")).await.unwrap();
        assert_eq!(user_of(&ctx), Some("ana"));
    }

    #[test]
    fn tokens_that_cannot_be_sent_in_a_header_are_rejected() {
        for bad in ["al pha", "alpha\nbeta", "tok\u{e9}n", "a\tb", "nul\0"] {
            let err = SimpleAuth::new().token(bad, "x").unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad:?}");
        }
    }

    #[test]
    fn each_mode_admits_only_its_tenants() {
        let local = TenantId::local();
        let acme = TenantId::try_from("acme").unwrap();
        assert!(TenancyMode::Single.admit(&local).is_ok());
        assert!(TenancyMode::Multi.admit(&acme).is_ok());
        for (mode, tenant) in [(TenancyMode::Single, &acme), (TenancyMode::Multi, &local)] {
            let err = mode.admit(tenant).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unauthorized, "{mode:?} {tenant}");
        }
        assert_eq!(TenancyMode::default(), TenancyMode::Single);
    }

    #[test]
    fn debug_does_not_print_tokens() {
        let auth = SimpleAuth::new().token("alpha", "ana").unwrap();
        assert!(!format!("{auth:?}").contains("alpha"));
    }
}
