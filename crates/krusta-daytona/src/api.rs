//! Thin HTTP layer over the Daytona REST API and the per-sandbox toolbox API.
//!
//! Error mapping (all endpoints):
//!
//! | HTTP | `ErrorCode` |
//! |---|---|
//! | 400, 422 | `invalid_input` |
//! | 401, 403 | `unauthorized` |
//! | 404, or a toolbox error with code `FILE_NOT_FOUND` | `not_found` |
//! | 409 | `conflict` |
//! | 429 | `rate_limited` |
//! | other 4xx, 5xx, network errors | `backend` |
//! | client-side request timeout | `timeout` |
//! | response body over `DaytonaConfig::max_response_bytes` | `backend` |

use std::collections::BTreeMap;

use krusta_core::{Error, ErrorCode, Result};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue};
use reqwest::{RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::config::DaytonaConfig;

/// Body of `POST /sandbox`.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CreateSandbox {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) snapshot: Option<String>,
    pub(crate) env: BTreeMap<String, String>,
    pub(crate) labels: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) auto_stop_interval: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) auto_delete_interval: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) build_info: Option<BuildInfo>,
}

/// Builds a snapshot from a Dockerfile.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BuildInfo {
    pub(crate) dockerfile_content: String,
}

/// The fields of Daytona's `Sandbox` we use.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SandboxDto {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) state: Option<SandboxState>,
    #[serde(default)]
    pub(crate) error_reason: Option<String>,
    #[serde(default)]
    pub(crate) toolbox_proxy_url: Option<String>,
}

/// Sandbox lifecycle states that matter while waiting for start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SandboxState {
    /// Ready for toolbox calls.
    Started,
    /// Failed; see `errorReason`.
    Error,
    /// The snapshot build failed.
    BuildFailed,
    /// Being destroyed.
    Destroying,
    /// Gone.
    Destroyed,
    /// Any other state (creating, pulling, building, starting, ...): keep waiting.
    #[serde(other)]
    Pending,
}

/// `GET /sandbox/{id}/toolbox-proxy-url`.
#[derive(Debug, Deserialize)]
pub(crate) struct ProxyUrl {
    pub(crate) url: String,
}

/// `POST /process/session/{id}/exec` response.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionExecResponse {
    pub(crate) cmd_id: String,
}

/// `GET /process/session/{id}/command/{cmd}` response.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CommandDto {
    #[serde(default)]
    pub(crate) exit_code: Option<i32>,
}

/// `GET /process/session/{id}/command/{cmd}/logs` response (JSON variant).
#[derive(Debug, Default, Deserialize)]
pub(crate) struct CommandLogs {
    #[serde(default)]
    pub(crate) stdout: String,
    #[serde(default)]
    pub(crate) stderr: String,
}

/// Error body of the API and of the toolbox daemon.
#[derive(Debug, Default, Deserialize)]
struct ErrorBody {
    #[serde(default)]
    message: Option<serde_json::Value>,
    #[serde(default)]
    code: Option<String>,
}

/// Authenticated HTTP client shared by the provider and its sandboxes.
#[derive(Debug, Clone)]
pub(crate) struct Api {
    http: reqwest::Client,
    base_url: String,
    /// Largest response body read; see [`DaytonaConfig::max_response_bytes`].
    max_response_bytes: usize,
}

impl Api {
    pub(crate) fn new(config: &DaytonaConfig) -> Result<Self> {
        if config.max_response_bytes == 0 {
            return Err(Error::invalid_input("max_response_bytes must be positive"));
        }
        let mut auth = HeaderValue::from_str(&format!("Bearer {}", config.api_key))
            // `InvalidHeaderValue` never quotes the value, so the key stays out.
            .map_err(|err| {
                Error::invalid_input("DAYTONA_API_KEY contains invalid characters").with_source(err)
            })?;
        auth.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, auth);
        headers.insert("X-Daytona-Source", HeaderValue::from_static("krusta"));
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(config.request_timeout)
            .build()
            .map_err(Error::backend)?;
        Ok(Self {
            http,
            base_url: config.api_url.trim_end_matches('/').to_owned(),
            max_response_bytes: config.max_response_bytes,
        })
    }

    fn api(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    pub(crate) async fn create_sandbox(&self, body: &CreateSandbox) -> Result<SandboxDto> {
        self.json(
            self.send(self.http.post(self.api("/sandbox")).json(body))
                .await?,
        )
        .await
    }

    pub(crate) async fn get_sandbox(&self, id: &str) -> Result<SandboxDto> {
        let url = self.api(&format!("/sandbox/{}", path_segment(id)?));
        self.json(self.send(self.http.get(url)).await?).await
    }

    pub(crate) async fn toolbox_proxy_url(&self, id: &str) -> Result<String> {
        let url = self.api(&format!("/sandbox/{}/toolbox-proxy-url", path_segment(id)?));
        let body: ProxyUrl = self.json(self.send(self.http.get(url)).await?).await?;
        Ok(body.url)
    }

    /// Deletes a sandbox; a missing one is fine.
    pub(crate) async fn delete_sandbox(&self, id: &str) -> Result<()> {
        let url = self.api(&format!("/sandbox/{}", path_segment(id)?));
        match self.send(self.http.delete(url)).await {
            Ok(_) => Ok(()),
            Err(e) if e.code() == ErrorCode::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Starts a request to an absolute toolbox URL.
    pub(crate) fn request(&self, method: reqwest::Method, url: &str) -> RequestBuilder {
        self.http.request(method, url)
    }

    /// Sends a request and maps transport errors and non-2xx statuses to Krusta errors.
    pub(crate) async fn send(&self, request: RequestBuilder) -> Result<Response> {
        let response = request.send().await.map_err(transport_error)?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        // Only the start of an error body is worth reading.
        let limit = self.max_response_bytes.min(MAX_ERROR_BODY_BYTES);
        let body = read_limited(response, limit, true)
            .await
            .unwrap_or_default();
        Err(status_error(status, &String::from_utf8_lossy(&body)))
    }

    /// Reads a whole response body. Fails with `backend` when it is larger than
    /// `max_response_bytes`, without buffering more than that.
    pub(crate) async fn body(&self, response: Response) -> Result<Vec<u8>> {
        read_limited(response, self.max_response_bytes, false).await
    }

    /// Reads a JSON body.
    pub(crate) async fn json<T: DeserializeOwned>(&self, response: Response) -> Result<T> {
        let bytes = self.body(response).await?;
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::new(
                ErrorCode::Backend,
                format!("unexpected response from Daytona: {e}"),
            )
            .with_source(e)
        })
    }

    /// Sends a request expecting JSON back, with `Accept: application/json`.
    pub(crate) async fn send_json<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
    ) -> Result<T> {
        self.json(
            self.send(request.header(ACCEPT, "application/json"))
                .await?,
        )
        .await
    }
}

/// Percent-encodes an id that Daytona returned so it stays one URL path segment.
///
/// Everything but ASCII letters, digits, `-`, `_` and `.` is encoded. Fails with `backend`
/// for an empty id, `.` or `..`, which no encoding keeps from changing the path.
pub(crate) fn path_segment(raw: &str) -> Result<String> {
    use std::fmt::Write;
    if matches!(raw, "" | "." | "..") {
        return Err(Error::new(
            ErrorCode::Backend,
            format!("Daytona returned an id that cannot be used in a URL: {raw:?}"),
        ));
    }
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    Ok(out)
}

/// Daytona SDK version whose command-logs format this crate expects, sent as
/// `X-Daytona-SDK-Version` on that request only. The toolbox picks the shape from it: without it,
/// `GET /process/session/{id}/command/{cmd}/logs` answers with plain text that merges
/// stdout and stderr; from 0.167.0 on it answers with JSON (`output`, `stdout`, `stderr`).
pub(crate) const SDK_COMPAT_VERSION: &str = "0.167.0";

/// Longest error body read to build an error message.
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Reads `response` chunk by chunk, keeping at most `limit` bytes. Past the limit, cuts the
/// body when `truncate`, otherwise fails with `backend`.
async fn read_limited(mut response: Response, limit: usize, truncate: bool) -> Result<Vec<u8>> {
    let too_large = || {
        Error::new(
            ErrorCode::Backend,
            format!("Daytona response is larger than the {limit} byte limit (max_response_bytes)"),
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
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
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

fn transport_error(error: reqwest::Error) -> Error {
    let code = if error.is_timeout() {
        ErrorCode::Timeout
    } else {
        ErrorCode::Backend
    };
    Error::new(code, format!("Daytona request failed: {error}")).with_source(error)
}

/// Maps an HTTP error status (and its body) to a Krusta error.
pub(crate) fn status_error(status: StatusCode, body: &str) -> Error {
    let parsed: ErrorBody = serde_json::from_str(body).unwrap_or_default();
    let message = match parsed.message {
        Some(serde_json::Value::String(s)) => s,
        Some(other) => other.to_string(),
        None if body.trim().is_empty() => status.to_string(),
        None => body.trim().to_owned(),
    };
    let file_not_found = parsed.code.as_deref() == Some("FILE_NOT_FOUND");
    let code = match status.as_u16() {
        _ if file_not_found => ErrorCode::NotFound,
        400 | 422 => ErrorCode::InvalidInput,
        401 | 403 => ErrorCode::Unauthorized,
        404 => ErrorCode::NotFound,
        409 => ErrorCode::Conflict,
        429 => ErrorCode::RateLimited,
        _ => ErrorCode::Backend,
    };
    Error::new(code, format!("Daytona returned {status}: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_segments_are_encoded_and_dot_segments_refused() {
        assert_eq!(path_segment("sbx-1_a.b").unwrap(), "sbx-1_a.b");
        assert_eq!(path_segment("../x?y#z").unwrap(), "..%2Fx%3Fy%23z");
        for raw in ["", ".", ".."] {
            assert_eq!(path_segment(raw).unwrap_err().code(), ErrorCode::Backend);
        }
    }

    fn code(status: u16, body: &str) -> ErrorCode {
        status_error(StatusCode::from_u16(status).unwrap(), body).code()
    }

    #[test]
    fn invalid_api_key_keeps_its_source_without_echoing_the_key() {
        let err = Api::new(&DaytonaConfig::new("se\ncret")).unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let source = std::error::Error::source(&err).expect("a source");
        let shown = format!("{err} {err:?} {source} {source:?}");
        assert!(!shown.contains("cret"), "{shown}");
    }

    #[test]
    fn maps_statuses() {
        assert_eq!(code(400, ""), ErrorCode::InvalidInput);
        assert_eq!(code(401, ""), ErrorCode::Unauthorized);
        assert_eq!(code(403, ""), ErrorCode::Unauthorized);
        assert_eq!(code(404, ""), ErrorCode::NotFound);
        assert_eq!(code(409, ""), ErrorCode::Conflict);
        assert_eq!(code(429, ""), ErrorCode::RateLimited);
        assert_eq!(code(500, ""), ErrorCode::Backend);
        assert_eq!(code(503, ""), ErrorCode::Backend);
        assert_eq!(code(418, ""), ErrorCode::Backend);
    }

    #[test]
    fn file_not_found_code_wins() {
        let body = r#"{"code":"FILE_NOT_FOUND","message":"no such file","statusCode":400}"#;
        assert_eq!(code(400, body), ErrorCode::NotFound);
    }

    #[test]
    fn message_comes_from_the_body() {
        let err = status_error(StatusCode::FORBIDDEN, r#"{"message":"bad key"}"#);
        assert!(err.message().contains("bad key"), "{}", err.message());
        let err = status_error(StatusCode::BAD_GATEWAY, "upstream down");
        assert!(err.message().contains("upstream down"));
    }

    #[test]
    fn unknown_states_are_pending() {
        let dto: SandboxDto =
            serde_json::from_str(r#"{"id":"a","state":"pulling_snapshot"}"#).unwrap();
        assert_eq!(dto.state, Some(SandboxState::Pending));
        let dto: SandboxDto = serde_json::from_str(r#"{"id":"a","state":"build_failed"}"#).unwrap();
        assert_eq!(dto.state, Some(SandboxState::BuildFailed));
    }
}
