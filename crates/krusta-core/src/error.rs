//! The single error type of Krusta.
//!
//! Every fallible function in the SDK returns [`Result<T>`]. Errors carry a stable
//! [`ErrorCode`] so that callers (and the HTTP API) can branch on the *kind* of failure
//! without parsing messages.

use std::fmt;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Boxed error from a backend or third-party library, kept as the error `source`.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Shorthand for `std::result::Result<T, krusta_core::Error>`.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Stable, machine-readable error code.
///
/// Serialized in `snake_case` (for example `"not_found"`) and part of the wire contract:
/// adding a variant is a minor change, renaming or removing one is breaking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorCode {
    /// Input failed validation. Nothing was changed.
    InvalidInput,
    /// The referenced entity does not exist.
    NotFound,
    /// The request path matches no route of the HTTP API. Unlike `not_found`, it says nothing
    /// about whether a resource exists: the URL is wrong. Only sent by the HTTP API.
    RouteNotFound,
    /// The operation conflicts with the current state (for example an invalid run transition).
    Conflict,
    /// The caller is not authenticated or not allowed to do this.
    Unauthorized,
    /// The operation did not finish in time.
    Timeout,
    /// The operation was cancelled by the caller.
    Cancelled,
    /// A rate limit or quota was hit. Retrying later may succeed.
    RateLimited,
    /// A policy does not allow this action, and a person cannot approve it either
    /// (RFC 0010). Unlike `unauthorized`, the caller is known and allowed in general.
    PolicyDenied,
    /// A run or task reached a budget limit (RFC 0010). Retrying does not help; raise the
    /// budget.
    BudgetExceeded,
    /// A run that serves tool calls from recorded mocks (an experiment item, RFC 0017)
    /// made a call no mock covers, used up a tool's mocks, or called a tool without mocks
    /// while unmocked tools are denied. Running it again gives the same answer.
    MockFailed,
    /// The model provider failed or returned something unusable.
    Model,
    /// A tool failed while running.
    Tool,
    /// A connector backend (store, cache, queue, ...) failed.
    Backend,
    /// The backend or provider does not support this operation.
    Unsupported,
    /// A bug in Krusta. Please report it.
    Internal,
    /// A code added by a newer version of the protocol. Never sent by this version;
    /// readers keep it so old clients do not fail on new servers.
    #[serde(other)]
    Unknown,
}

impl ErrorCode {
    /// Whether retrying the same operation later can succeed.
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Timeout | Self::RateLimited | Self::Backend)
    }

    /// HTTP status the API answers with for this code (see `spec/openapi/v1.yaml`).
    pub const fn http_status(self) -> u16 {
        match self {
            Self::InvalidInput => 400,
            Self::Unauthorized => 401,
            Self::BudgetExceeded => 402,
            Self::PolicyDenied => 403,
            Self::NotFound | Self::RouteNotFound => 404,
            Self::Conflict => 409,
            Self::MockFailed => 422,
            Self::RateLimited => 429,
            Self::Cancelled => 499,
            Self::Unsupported => 501,
            Self::Model | Self::Tool | Self::Backend => 502,
            Self::Timeout => 504,
            Self::Internal | Self::Unknown => 500,
        }
    }

    /// The `snake_case` name used on the wire.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::NotFound => "not_found",
            Self::RouteNotFound => "route_not_found",
            Self::Conflict => "conflict",
            Self::Unauthorized => "unauthorized",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::RateLimited => "rate_limited",
            Self::PolicyDenied => "policy_denied",
            Self::BudgetExceeded => "budget_exceeded",
            Self::MockFailed => "mock_failed",
            Self::Model => "model",
            Self::Tool => "tool",
            Self::Backend => "backend",
            Self::Unsupported => "unsupported",
            Self::Internal => "internal",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The error type of Krusta.
///
/// Build one with the constructors ([`Error::not_found`], [`Error::invalid_input`], ...)
/// and inspect it with [`Error::code`]. Every [`ErrorCode`] that Krusta sends has a
/// constructor. Wrapped errors are reachable through [`std::error::Error::source`].
///
/// Keep the underlying cause with [`Error::with_source`]. [`Error::backend`] takes only
/// the cause and uses its text as the message; when you want your own message as well,
/// write `Error::new(ErrorCode::Backend, message).with_source(err)`:
///
/// ```
/// use krusta_core::{Error, ErrorCode};
///
/// let io = std::io::Error::other("connection reset");
/// let err = Error::new(ErrorCode::Backend, "cannot read thread `t_1`").with_source(io);
/// assert_eq!(err.code(), ErrorCode::Backend);
/// assert_eq!(err.message(), "cannot read thread `t_1`");
/// assert!(std::error::Error::source(&err).is_some());
/// ```
#[derive(Debug, thiserror::Error)]
#[error("{code}: {message}")]
pub struct Error {
    code: ErrorCode,
    message: String,
    #[source]
    source: Option<BoxError>,
    /// Set by [`Error::never_retry`]: retrying cannot help, whatever the code says.
    final_attempt: bool,
    /// Set by [`Error::with_retry_after`].
    retry_after: Option<Duration>,
}

impl Error {
    /// Creates an error with a code and a human-readable message.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            source: None,
            final_attempt: false,
            retry_after: None,
        }
    }

    /// Attaches the underlying cause.
    #[must_use]
    pub fn with_source(mut self, source: impl Into<BoxError>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// Input failed validation.
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidInput, message)
    }

    /// An entity of `kind` with `id` does not exist.
    pub fn not_found(kind: &str, id: impl fmt::Display) -> Self {
        Self::new(ErrorCode::NotFound, format!("{kind} `{id}` not found"))
    }

    /// The request path matches no route of the HTTP API.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::route_not_found("no such route");
    /// assert_eq!(err.code(), ErrorCode::RouteNotFound);
    /// ```
    pub fn route_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RouteNotFound, message)
    }

    /// The operation conflicts with the current state.
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    /// A connector backend failed.
    pub fn backend(source: impl Into<BoxError>) -> Self {
        let source = source.into();
        Self::new(ErrorCode::Backend, source.to_string()).with_source(source)
    }

    /// The operation is not supported by this backend or provider.
    pub fn unsupported(what: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unsupported, what)
    }

    /// The caller is not authenticated or not allowed to do this.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::unauthorized("missing bearer token");
    /// assert_eq!(err.code(), ErrorCode::Unauthorized);
    /// assert_eq!(err.message(), "missing bearer token");
    /// ```
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unauthorized, message)
    }

    /// The operation did not finish in time.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::timeout("model call timed out after 30s");
    /// assert_eq!(err.code(), ErrorCode::Timeout);
    /// assert_eq!(err.message(), "model call timed out after 30s");
    /// ```
    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Timeout, message)
    }

    /// The operation was cancelled by the caller.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::cancelled("run cancelled");
    /// assert_eq!(err.code(), ErrorCode::Cancelled);
    /// assert_eq!(err.message(), "run cancelled");
    /// ```
    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    /// A rate limit or quota was hit. Retrying later may succeed.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::rate_limited("too many requests");
    /// assert_eq!(err.code(), ErrorCode::RateLimited);
    /// assert_eq!(err.message(), "too many requests");
    /// ```
    pub fn rate_limited(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RateLimited, message)
    }

    /// A policy does not allow this action.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::policy_denied("refunds above 500 need the finance team");
    /// assert_eq!(err.code(), ErrorCode::PolicyDenied);
    /// assert_eq!(err.code().http_status(), 403);
    /// ```
    pub fn policy_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::PolicyDenied, message)
    }

    /// A run or task reached a budget limit.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::budget_exceeded("the run used its 100,000 tokens");
    /// assert_eq!(err.code(), ErrorCode::BudgetExceeded);
    /// assert!(!err.code().is_retryable());
    /// assert_eq!(err.code().http_status(), 402);
    /// ```
    pub fn budget_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::BudgetExceeded, message)
    }

    /// A tool call of a run served from mocks matched no mock (RFC 0017).
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::mock_failed("`search` has no unused mock for these arguments");
    /// assert_eq!(err.code(), ErrorCode::MockFailed);
    /// assert!(!err.code().is_retryable());
    /// assert_eq!(err.code().http_status(), 422);
    /// ```
    pub fn mock_failed(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MockFailed, message)
    }

    /// The model provider failed or returned something unusable.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::model("provider returned an empty response");
    /// assert_eq!(err.code(), ErrorCode::Model);
    /// assert_eq!(err.message(), "provider returned an empty response");
    /// ```
    pub fn model(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Model, message)
    }

    /// A tool failed while running.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::tool("`search` returned unserializable output");
    /// assert_eq!(err.code(), ErrorCode::Tool);
    /// assert_eq!(err.message(), "`search` returned unserializable output");
    /// ```
    pub fn tool(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Tool, message)
    }

    /// A bug in Krusta: an invariant was broken.
    ///
    /// ```
    /// use krusta_core::{Error, ErrorCode};
    ///
    /// let err = Error::internal("memory backend lock poisoned");
    /// assert_eq!(err.code(), ErrorCode::Internal);
    /// assert_eq!(err.message(), "memory backend lock poisoned");
    /// ```
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    /// The stable error code.
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// The human-readable message, without the code.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Whether retrying later can succeed: `false` after [`Error::never_retry`], else
    /// what the code says ([`ErrorCode::is_retryable`]).
    ///
    /// ```
    /// use krusta_core::Error;
    ///
    /// let err = Error::backend(std::io::Error::other("collector answered 503"));
    /// assert!(err.is_retryable());
    /// let err = Error::backend(std::io::Error::other("collector answered 400")).never_retry();
    /// assert!(!err.is_retryable());
    /// ```
    pub const fn is_retryable(&self) -> bool {
        !self.final_attempt && self.code.is_retryable()
    }

    /// Marks the error as final: [`Error::is_retryable`] answers `false` whatever the code
    /// says. For an answer the code alone misjudges, such as an OTLP collector refusing a
    /// request with 400: a `backend` error, but sending it again is refused again.
    ///
    /// The mark is not sent on the wire, and neither is [`Error::retry_after`]:
    /// [`ErrorBody`] keeps only the code and message.
    #[must_use]
    pub const fn never_retry(mut self) -> Self {
        self.final_attempt = true;
        self
    }

    /// Records how long the other side asked to wait before a retry (an HTTP
    /// `Retry-After`). Retry loops wait this long instead of their own backoff,
    /// and may give up when it is longer than their maximum wait.
    ///
    /// ```
    /// use std::time::Duration;
    /// use krusta_core::Error;
    ///
    /// let err = Error::rate_limited("slow down").with_retry_after(Duration::from_secs(2));
    /// assert_eq!(err.retry_after(), Some(Duration::from_secs(2)));
    /// assert_eq!(Error::rate_limited("slow down").retry_after(), None);
    /// ```
    #[must_use]
    pub const fn with_retry_after(mut self, after: Duration) -> Self {
        self.retry_after = Some(after);
        self
    }

    /// How long the other side asked to wait before a retry, if it said.
    pub const fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// The wire representation, as sent by the HTTP API.
    pub fn to_body(&self) -> ErrorBody {
        ErrorBody {
            code: self.code,
            message: self.message.clone(),
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Self::invalid_input(format!("invalid JSON: {err}")).with_source(err)
    }
}

impl From<std::env::VarError> for Error {
    fn from(err: std::env::VarError) -> Self {
        Self::invalid_input(format!("environment variable: {err}")).with_source(err)
    }
}

/// A conversion that cannot fail never produces an [`Error`].
///
/// Lets an API take `impl TryInto<T, Error: Into<Error>>` and accept both raw values
/// (whose `TryFrom` fails with [`Error`]) and values that are already validated: the
/// standard library's blanket `TryFrom<T> for T` fails with [`Infallible`].
///
/// ```
/// use krusta_core::Error;
/// use krusta_core::id::AgentId;
///
/// fn id(value: impl TryInto<AgentId, Error: Into<Error>>) -> krusta_core::Result<AgentId> {
///     value.try_into().map_err(Into::into)
/// }
///
/// let validated = AgentId::try_from("support")?;
/// assert_eq!(id(validated.clone())?, validated);
/// assert_eq!(id("support")?, validated);
/// # Ok::<(), krusta_core::Error>(())
/// ```
///
/// [`Infallible`]: std::convert::Infallible
impl From<std::convert::Infallible> for Error {
    fn from(never: std::convert::Infallible) -> Self {
        match never {}
    }
}

/// Error as it travels on the wire (HTTP response bodies, `error` events).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ErrorBody {
    /// Stable error code.
    pub code: ErrorCode,
    /// Human-readable message. Not stable: do not parse it.
    pub message: String,
}

impl From<ErrorBody> for Error {
    fn from(body: ErrorBody) -> Self {
        Self::new(body.code, body.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_serializes_as_snake_case() {
        let json = serde_json::to_string(&ErrorCode::InvalidInput).unwrap();
        assert_eq!(json, "\"invalid_input\"");
        assert_eq!(ErrorCode::InvalidInput.as_str(), "invalid_input");
    }

    #[test]
    fn as_str_matches_serde_for_every_code() {
        use ErrorCode::*;
        for code in [
            InvalidInput,
            NotFound,
            RouteNotFound,
            Conflict,
            Unauthorized,
            Timeout,
            Cancelled,
            RateLimited,
            PolicyDenied,
            BudgetExceeded,
            MockFailed,
            Model,
            Tool,
            Backend,
            Unsupported,
            Internal,
            Unknown,
        ] {
            let json = serde_json::to_value(code).unwrap();
            assert_eq!(json, code.as_str());
        }
    }

    #[test]
    fn unknown_codes_do_not_fail() {
        let code: ErrorCode = serde_json::from_str("\"payment_required\"").unwrap();
        assert_eq!(code, ErrorCode::Unknown);
    }

    #[test]
    fn every_constructor_sets_its_code_and_message() {
        let cases = [
            (Error::invalid_input("m"), ErrorCode::InvalidInput),
            (Error::route_not_found("m"), ErrorCode::RouteNotFound),
            (Error::conflict("m"), ErrorCode::Conflict),
            (Error::unauthorized("m"), ErrorCode::Unauthorized),
            (Error::timeout("m"), ErrorCode::Timeout),
            (Error::cancelled("m"), ErrorCode::Cancelled),
            (Error::rate_limited("m"), ErrorCode::RateLimited),
            (Error::policy_denied("m"), ErrorCode::PolicyDenied),
            (Error::budget_exceeded("m"), ErrorCode::BudgetExceeded),
            (Error::mock_failed("m"), ErrorCode::MockFailed),
            (Error::model("m"), ErrorCode::Model),
            (Error::tool("m"), ErrorCode::Tool),
            (Error::unsupported("m"), ErrorCode::Unsupported),
            (Error::internal("m"), ErrorCode::Internal),
        ];
        for (err, code) in cases {
            assert_eq!(err.code(), code);
            assert_eq!(err.message(), "m");
            assert!(std::error::Error::source(&err).is_none());
        }
        assert_eq!(
            Error::not_found("thread", "t_1").code(),
            ErrorCode::NotFound
        );
        assert_eq!(Error::backend("down").code(), ErrorCode::Backend);
    }

    #[test]
    fn backend_with_message_keeps_message_and_source() {
        let err = Error::new(ErrorCode::Backend, "cannot read").with_source("disk full");
        assert_eq!(err.message(), "cannot read");
        let source = std::error::Error::source(&err).map(ToString::to_string);
        assert_eq!(source.as_deref(), Some("disk full"));
    }

    #[test]
    fn body_round_trip_keeps_code() {
        let err = Error::not_found("thread", "t_1");
        let back: Error = err.to_body().into();
        assert_eq!(back.code(), ErrorCode::NotFound);
        assert_eq!(back.to_string(), "not_found: thread `t_1` not found");
    }
}
