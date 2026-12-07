//! Turning [`krusta_core::Error`] into HTTP responses.

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use krusta_core::{Error, ErrorBody, ErrorCode};
use serde::Serialize;

/// An error answered as `{"error": ErrorBody}` with the status of its code.
///
/// Handlers return `Result<T, ApiError>`; any [`krusta_core::Error`] converts with `?`.
/// Messages of `internal`, `backend`, `model` and `tool` errors are logged and replaced by
/// a generic text, so connection strings, provider responses and URLs never reach clients.
#[derive(Debug)]
pub struct ApiError(pub Error);

impl From<Error> for ApiError {
    fn from(err: Error) -> Self {
        Self(err)
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ApiError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

#[derive(Serialize)]
struct Envelope {
    error: ErrorBody,
}

/// The body a client may see for `error`: the message is hidden for codes whose message can
/// carry secrets or third-party content.
pub(crate) fn public_body(error: &Error) -> ErrorBody {
    let code = error.code();
    let message = match code {
        ErrorCode::Internal | ErrorCode::Unknown => "internal error".to_owned(),
        ErrorCode::Backend => "a backend failed".to_owned(),
        ErrorCode::Model => "the model provider failed".to_owned(),
        ErrorCode::Tool => "a tool failed".to_owned(),
        ErrorCode::InvalidInput
        | ErrorCode::NotFound
        | ErrorCode::RouteNotFound
        | ErrorCode::Conflict
        | ErrorCode::Unauthorized
        | ErrorCode::Timeout
        | ErrorCode::Cancelled
        | ErrorCode::RateLimited
        | ErrorCode::PolicyDenied
        | ErrorCode::BudgetExceeded
        | ErrorCode::MockFailed
        | ErrorCode::Unsupported => return error.to_body(),
        // `ErrorCode` is non-exhaustive: hide anything added later until it is reviewed.
        _ => "error".to_owned(),
    };
    ErrorBody { code, message }
}

/// Same rule as [`public_body`], for an [`ErrorBody`] that already left an agent (for
/// example `RunFinished.error`).
pub(crate) fn public_error_body(body: &ErrorBody) -> ErrorBody {
    public_body(&Error::new(body.code, body.message.clone()))
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = public_body(&self.0);
        if body.message != self.0.message() {
            tracing::error!(code = %self.0.code(), error = %self.0, "request failed");
        }
        let status = StatusCode::from_u16(self.0.code().http_status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = (status, axum::Json(Envelope { error: body })).into_response();
        if self.0.code() == ErrorCode::Unauthorized {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_messages_are_hidden() {
        let err = Error::backend("postgres://user:secret@db/app refused");
        let body = public_body(&err);
        assert_eq!(body.code, ErrorCode::Backend);
        assert!(!body.message.contains("secret"));
    }

    #[test]
    fn client_errors_keep_their_message() {
        let err = Error::not_found("thread", "t_1");
        assert_eq!(public_body(&err).message, err.message());
    }

    #[test]
    fn mock_failures_keep_their_message() {
        let err = Error::mock_failed("`search` has no unused mock for these arguments");
        let body = public_body(&err);
        assert_eq!(body.code, ErrorCode::MockFailed);
        assert_eq!(body.message, err.message());
    }

    #[test]
    fn api_error_displays_and_chains_the_core_error() {
        let api = ApiError(Error::not_found("thread", "t_1"));
        assert_eq!(api.to_string(), api.0.to_string());
        let source = std::error::Error::source(&api).map(ToString::to_string);
        assert_eq!(source, Some(api.0.to_string()));
    }
}
