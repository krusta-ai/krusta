//! The shared HTTP client for Cloudflare's REST API (`api.cloudflare.com/client/v4`).

use std::fmt;
use std::time::Duration;

use krusta_core::{Error, ErrorCode, Result};
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;

/// Default base URL of the Cloudflare REST API.
pub const DEFAULT_API_BASE: &str = "https://api.cloudflare.com/client/v4";

/// Default limit for a whole request (connect, send, response body). A stalled D1, R2 or
/// Vectorize call fails with `timeout` instead of hanging the caller.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Default limit for opening a connection.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Largest response body read from Cloudflare (API envelopes, R2 listings), in bytes.
/// A larger body fails with `backend` without being buffered past this size. Object bodies
/// returned by [`R2BlobStore::get`](krusta_core::connector::BlobStore::get) have their own
/// limit: [`DEFAULT_MAX_OBJECT_BYTES`](crate::DEFAULT_MAX_OBJECT_BYTES), changed with
/// [`R2BlobStore::with_max_object_bytes`](crate::R2BlobStore::with_max_object_bytes).
pub const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

/// Bytes of an error body read to build an error message; the rest is ignored.
pub(crate) const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Length of a Cloudflare account id: 32 hexadecimal characters.
const ACCOUNT_ID_LEN: usize = 32;

/// Environment variable holding the Cloudflare account id.
pub const ENV_ACCOUNT_ID: &str = "CLOUDFLARE_ACCOUNT_ID";
/// Environment variable holding the Cloudflare API token.
pub const ENV_API_TOKEN: &str = "CLOUDFLARE_API_TOKEN";

/// Credentials and connection pool shared by [`D1Store`](crate::D1Store),
/// [`VectorizeStore`](crate::VectorizeStore) and [`R2BlobStore`](crate::R2BlobStore).
///
/// Cheap to clone: clones share one connection pool. The API token is never printed by
/// `Debug`.
///
/// ```no_run
/// use krusta_cloudflare::CloudflareClient;
///
/// # fn main() -> krusta_core::Result<()> {
/// // Reads CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN.
/// let client = CloudflareClient::from_env()?;
/// assert!(!client.account_id().is_empty());
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct CloudflareClient {
    account_id: String,
    api_token: String,
    api_base: String,
    http: reqwest::Client,
}

impl fmt::Debug for CloudflareClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudflareClient")
            .field("account_id", &self.account_id)
            .field("api_token", &"<redacted>")
            .field("api_base", &self.api_base)
            .finish_non_exhaustive()
    }
}

impl CloudflareClient {
    /// A client for `account_id`, authenticated with an API token.
    ///
    /// Fails with `invalid_input` when the API token is empty or the account id is not
    /// 32 hexadecimal characters (the id goes into URL paths and the R2 host name).
    pub fn new(account_id: impl Into<String>, api_token: impl Into<String>) -> Result<Self> {
        let account_id = account_id.into();
        let api_token = api_token.into();
        check_account_id(&account_id)?;
        if api_token.trim().is_empty() {
            return Err(Error::invalid_input("Cloudflare API token is empty"));
        }
        Ok(Self {
            account_id,
            api_token,
            api_base: DEFAULT_API_BASE.to_owned(),
            http: http_client(DEFAULT_REQUEST_TIMEOUT)?,
        })
    }

    /// Replaces the limit for a whole request (default [`DEFAULT_REQUEST_TIMEOUT`]). A
    /// request past it fails with `timeout`. Clones, and stores built from this client
    /// before the call, keep the old limit and connection pool.
    ///
    /// Fails with `invalid_input` when `timeout` is zero.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.http = http_client(timeout)?;
        Ok(self)
    }

    /// A client from the `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` environment
    /// variables.
    pub fn from_env() -> Result<Self> {
        Self::new(env_var(ENV_ACCOUNT_ID)?, env_var(ENV_API_TOKEN)?)
    }

    /// Replaces the API base URL (default [`DEFAULT_API_BASE`]), for example to go through
    /// a proxy or to point tests at a fake server. A trailing `/` is ignored.
    #[must_use]
    pub fn with_api_base(mut self, api_base: impl Into<String>) -> Self {
        api_base
            .into()
            .trim_end_matches('/')
            .clone_into(&mut self.api_base);
        self
    }

    /// The Cloudflare account id.
    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    /// The shared HTTP connection pool, for a store that needs nothing else from the client.
    pub(crate) fn into_http(self) -> reqwest::Client {
        self.http
    }

    /// A request to `{api_base}/accounts/{account_id}/{path}`, with the bearer token.
    pub(crate) fn account_request(&self, method: Method, path: &str) -> RequestBuilder {
        let url = format!("{}/accounts/{}/{path}", self.api_base, self.account_id);
        self.http.request(method, url).bearer_auth(&self.api_token)
    }

    /// Sends a request and unwraps Cloudflare's `{success, errors, result}` envelope,
    /// mapping API failures with `on_failure` (each service has its own quirks; the
    /// default is [`ApiFailure::into_error`]).
    pub(crate) async fn send_with<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
        on_failure: impl FnOnce(ApiFailure) -> Error,
    ) -> Result<T> {
        let response = request.send().await.map_err(network_error)?;
        let status = response.status();
        let body = if status.is_success() {
            read_body(response).await?
        } else {
            read_error_body(response).await
        };
        let envelope: Envelope<T> = match serde_json::from_slice(&body) {
            Ok(envelope) => envelope,
            Err(err) if status.is_success() => {
                return Err(Error::new(
                    ErrorCode::Backend,
                    format!("unexpected Cloudflare response ({status}): {err}"),
                )
                .with_source(err));
            }
            // Error pages (gateways, proxies) are not always JSON.
            Err(_) => {
                let text = String::from_utf8_lossy(&body);
                return Err(status_error(status, &truncate(&text)));
            }
        };
        if !status.is_success() || !envelope.success {
            return Err(on_failure(ApiFailure {
                status,
                errors: envelope.errors,
            }));
        }
        envelope
            .result
            .ok_or_else(|| Error::new(ErrorCode::Backend, "Cloudflare response without `result`"))
    }
}

/// Checks that `account_id` is a Cloudflare account id: 32 hexadecimal characters.
pub(crate) fn check_account_id(account_id: &str) -> Result<()> {
    if account_id.len() != ACCOUNT_ID_LEN || !account_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::invalid_input(format!(
            "Cloudflare account id must be {ACCOUNT_ID_LEN} hexadecimal characters"
        )));
    }
    Ok(())
}

/// Reads a whole response body, failing with `backend` past [`MAX_RESPONSE_BYTES`]
/// without buffering more than that.
pub(crate) async fn read_body(response: Response) -> Result<Vec<u8>> {
    read_limited(response, MAX_RESPONSE_BYTES, false).await
}

/// Reads a whole response body, failing with `backend` past `limit` bytes without
/// buffering more than that.
pub(crate) async fn read_body_capped(response: Response, limit: usize) -> Result<Vec<u8>> {
    read_limited(response, limit, false).await
}

/// Reads the first [`MAX_ERROR_BODY_BYTES`] of an error body; a body that cannot be read
/// gives an empty message rather than hiding the HTTP status.
pub(crate) async fn read_error_body(response: Response) -> Vec<u8> {
    read_limited(response, MAX_ERROR_BODY_BYTES, true)
        .await
        .unwrap_or_default()
}

/// Reads at most `limit` bytes of `response`. With `truncate`, a longer body is cut;
/// without it, a longer body fails with `backend`.
async fn read_limited(mut response: Response, limit: usize, truncate: bool) -> Result<Vec<u8>> {
    let too_large = || {
        Error::new(
            ErrorCode::Backend,
            format!("Cloudflare response is larger than {limit} bytes"),
        )
    };
    if !truncate
        && response
            .content_length()
            .is_some_and(|len| len > limit as u64)
    {
        return Err(too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network_error)? {
        let room = limit - body.len();
        if chunk.len() > room {
            if truncate {
                body.extend_from_slice(&chunk[..room]);
                return Ok(body);
            }
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Builds the shared `reqwest` client (rustls, native root certificates), with
/// [`DEFAULT_CONNECT_TIMEOUT`] and a limit of `timeout` for each request.
/// Fails with `invalid_input` when `timeout` is zero.
pub(crate) fn http_client(timeout: Duration) -> Result<reqwest::Client> {
    if timeout.is_zero() {
        return Err(Error::invalid_input(
            "Cloudflare request timeout must not be zero",
        ));
    }
    reqwest::Client::builder()
        .connect_timeout(DEFAULT_CONNECT_TIMEOUT.min(timeout))
        .timeout(timeout)
        .build()
        .map_err(|err| {
            Error::new(
                ErrorCode::Backend,
                format!("cannot build HTTP client: {err}"),
            )
            .with_source(err)
        })
}

/// Reads a required, non-empty environment variable.
pub(crate) fn env_var(name: &str) -> Result<String> {
    let value = std::env::var(name)
        .map_err(|err| Error::invalid_input(format!("{name}: {err}")).with_source(err))?;
    if value.trim().is_empty() {
        return Err(Error::invalid_input(format!("{name} is empty")));
    }
    Ok(value)
}

/// One entry of Cloudflare's `errors` array.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ApiError {
    /// Numeric Cloudflare error code (for example 7500 for a D1 SQL error).
    #[serde(default)]
    pub(crate) code: i64,
    /// Human-readable message.
    #[serde(default)]
    pub(crate) message: String,
}

/// The `{success, errors, result}` envelope of every Cloudflare REST response.
#[derive(Debug, Deserialize)]
struct Envelope<T> {
    #[serde(default)]
    success: bool,
    #[serde(default)]
    errors: Vec<ApiError>,
    result: Option<T>,
}

/// A failed Cloudflare API call, before it becomes a Krusta [`Error`].
#[derive(Debug)]
pub(crate) struct ApiFailure {
    pub(crate) status: StatusCode,
    pub(crate) errors: Vec<ApiError>,
}

impl ApiFailure {
    /// The joined error messages, `code: message; ...`.
    pub(crate) fn message(&self) -> String {
        if self.errors.is_empty() {
            return format!("HTTP {}", self.status);
        }
        self.errors
            .iter()
            .map(|e| format!("{}: {}", e.code, e.message))
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// Maps the HTTP status to an [`ErrorCode`].
    pub(crate) fn into_error(self) -> Error {
        status_error(self.status, &self.message())
    }
}

/// Maps an HTTP status to an error: 401/403 `unauthorized`, 404 `not_found`,
/// 409 `conflict`, 429 `rate_limited`, 400/422 `invalid_input`, anything else `backend`.
pub(crate) fn status_error(status: StatusCode, message: &str) -> Error {
    let code = match status.as_u16() {
        401 | 403 => ErrorCode::Unauthorized,
        404 => ErrorCode::NotFound,
        409 => ErrorCode::Conflict,
        429 => ErrorCode::RateLimited,
        400 | 422 => ErrorCode::InvalidInput,
        _ => ErrorCode::Backend,
    };
    Error::new(code, format!("Cloudflare HTTP {status}: {message}"))
}

/// Transport errors (DNS, TLS, connection reset) are `backend`, which is retryable;
/// timeouts are `timeout`.
pub(crate) fn network_error(err: reqwest::Error) -> Error {
    if err.is_timeout() {
        Error::timeout(format!("Cloudflare request timed out: {err}")).with_source(err)
    } else {
        Error::backend(err)
    }
}

/// Keeps error messages from non-JSON bodies short.
pub(crate) fn truncate(text: &str) -> String {
    const MAX: usize = 300;
    match text.char_indices().nth(MAX) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_codes_map_to_error_codes() {
        let cases = [
            (401, ErrorCode::Unauthorized),
            (403, ErrorCode::Unauthorized),
            (404, ErrorCode::NotFound),
            (409, ErrorCode::Conflict),
            (429, ErrorCode::RateLimited),
            (400, ErrorCode::InvalidInput),
            (500, ErrorCode::Backend),
            (502, ErrorCode::Backend),
            (503, ErrorCode::Backend),
        ];
        for (status, code) in cases {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(status_error(status, "x").code(), code, "{status}");
        }
    }

    #[test]
    fn debug_hides_the_token() {
        let client = CloudflareClient::new(ACCOUNT, "secret-token").unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains("secret-token"), "{debug}");
        assert!(debug.contains(ACCOUNT));
    }

    const ACCOUNT: &str = "0123456789abcdef0123456789ABCDEF";

    #[test]
    fn empty_credentials_are_invalid_input() {
        let err = CloudflareClient::new("", "t").unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let err = CloudflareClient::new(ACCOUNT, " ").unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }

    #[test]
    fn account_ids_must_be_32_hex_characters() {
        for bad in [
            "acc",
            "0123456789abcdef0123456789abcdeg",
            "0123456789abcdef0123456789abcde",
            "0123456789abcdef/../456789abcdef",
            "0123456789abcdef0123456789abcdef.evil.example",
        ] {
            let err = CloudflareClient::new(bad, "t").unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad}");
        }
        assert!(CloudflareClient::new(ACCOUNT, "t").is_ok());
    }

    #[test]
    fn truncate_keeps_short_text() {
        assert_eq!(truncate("abc"), "abc");
        assert!(truncate(&"é".repeat(400)).ends_with("..."));
    }
}

/// Percent-encodes one URL path segment, so an index name or id can never reach
/// another endpoint (`/`, `..`, `?` and `#` are all encoded).
pub(crate) fn path_segment(raw: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod path_segment_tests {
    use super::path_segment;

    #[test]
    fn encodes_everything_but_safe_characters() {
        assert_eq!(path_segment("kt-docs_1"), "kt-docs_1");
        assert_eq!(path_segment("../x/y?z#"), "%2E%2E%2Fx%2Fy%3Fz%23");
    }
}
