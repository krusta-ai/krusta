//! Rust client of the [Krusta](https://krusta.ai) HTTP API v1 (`spec/openapi/v1.yaml`).
//!
//! A thin `reqwest` client over the wire types of [`krusta_core::api`], plus
//! [`RunStream`]: the events of a run as Server-Sent Events, resumed with `Last-Event-ID`
//! when the connection drops. The design is RFC 0006.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use krusta_client::Client;
//! use krusta_core::api::{CreateRunRequest, InputMessage};
//! use krusta_core::id::AgentId;
//!
//! # async fn run() -> krusta_core::Result<()> {
//! let client = Client::new("http://localhost:4111")?.with_token("change-me");
//! let agent = AgentId::try_from("assistant")?;
//! let request = CreateRunRequest {
//!     messages: vec![InputMessage::user("Olá")],
//!     thread_id: None,
//!     resource_id: None,
//! };
//! let mut events = client.stream_run(&agent, &request).await?;
//! while let Some(envelope) = events.next().await {
//!     let envelope = envelope?;
//!     println!("{} {:?}", envelope.seq, envelope.event);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Errors keep the code the server answered with (`{"error": ErrorBody}`); network
//! failures are `backend` errors, or `timeout` when a timeout set on the
//! [`reqwest::Client`] elapsed.

mod sse;
mod stream;

use std::time::Duration;

use krusta_core::api::{
    AgentInfo, CreateRunRequest, HealthResponse, ResumeRunRequest, RunInfo, RunResult, TraceDetail,
    TraceSummary,
};
use krusta_core::connector::Thread;
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus};
use krusta_core::{Error, ErrorBody, ErrorCode, Result};
use reqwest::header::{ACCEPT, HeaderMap};
use reqwest::{Method, RequestBuilder, Response, StatusCode, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;

pub use reqwest;
pub use stream::RunStream;

/// Header carrying the id of a newly created run (`Krusta-Run-Id`).
pub const RUN_ID_HEADER: &str = "krusta-run-id";

/// How a [`RunStream`] reconnects after its connection drops.
///
/// Delays double from `initial_backoff` up to `max_backoff`. The attempt counter resets
/// after every event received, so `max_retries` bounds consecutive failures only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReconnectPolicy {
    /// Consecutive reconnection attempts before the stream ends with the last error.
    /// `0` disables reconnection.
    pub max_retries: u32,
    /// Delay before the first attempt.
    pub initial_backoff: Duration,
    /// Longest delay between attempts.
    pub max_backoff: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            max_retries: 5,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(5),
        }
    }
}

impl ReconnectPolicy {
    /// Sets [`ReconnectPolicy::max_retries`].
    #[must_use]
    pub const fn max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Sets [`ReconnectPolicy::initial_backoff`].
    #[must_use]
    pub const fn initial_backoff(mut self, delay: Duration) -> Self {
        self.initial_backoff = delay;
        self
    }

    /// Sets [`ReconnectPolicy::max_backoff`].
    #[must_use]
    pub const fn max_backoff(mut self, delay: Duration) -> Self {
        self.max_backoff = delay;
        self
    }

    /// Delay before attempt number `attempt` (starting at 1).
    pub(crate) fn delay(&self, attempt: u32) -> Duration {
        let factor = 1u32
            .checked_shl(attempt.saturating_sub(1))
            .unwrap_or(u32::MAX);
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

/// A client of one Krusta server. Cheap to clone; clones share the connection pool.
#[derive(Clone)]
pub struct Client {
    base: Url,
    http: reqwest::Client,
    token: Option<String>,
    reconnect: ReconnectPolicy,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("base", &self.base.as_str())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("reconnect", &self.reconnect)
            .finish_non_exhaustive()
    }
}

/// `{"items": [...]}` without a cursor.
#[derive(Deserialize)]
struct Items<T> {
    items: Vec<T>,
}

/// `{"error": ErrorBody}`.
#[derive(Deserialize)]
struct ErrorEnvelope {
    error: ErrorBody,
}

impl Client {
    /// A client of the server at `base_url`, for example `http://localhost:4111`.
    ///
    /// Fails with `invalid_input` when the URL is not an absolute `http` or `https` URL.
    ///
    /// ```
    /// let client = krusta_client::Client::new("http://localhost:4111")?;
    /// assert!(krusta_client::Client::new("not a url").is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn new(base_url: &str) -> Result<Self> {
        let mut base = Url::parse(base_url)
            .map_err(|e| Error::invalid_input(format!("invalid base URL: {e}")).with_source(e))?;
        if !matches!(base.scheme(), "http" | "https") || base.cannot_be_a_base() {
            return Err(Error::invalid_input(
                "the base URL must be an http or https URL",
            ));
        }
        base.set_query(None);
        base.set_fragment(None);
        let trimmed = base.path().trim_end_matches('/').to_owned();
        base.set_path(&trimmed);
        let http = reqwest::Client::builder().build().map_err(network_error)?;
        Ok(Self {
            base,
            http,
            token: None,
            reconnect: ReconnectPolicy::default(),
        })
    }

    /// Sends `token` as a bearer token on every request.
    #[must_use]
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Uses `http` for requests, for example one with timeouts or a proxy.
    #[must_use]
    pub fn with_http(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// How [`RunStream`]s reconnect. Default: [`ReconnectPolicy::default`].
    #[must_use]
    pub fn with_reconnect(mut self, policy: ReconnectPolicy) -> Self {
        self.reconnect = policy;
        self
    }

    /// The base URL requests go to.
    pub fn base_url(&self) -> &Url {
        &self.base
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let url = format!("{}{path}", self.base.as_str().trim_end_matches('/'));
        let builder = self.http.request(method, url);
        match &self.token {
            Some(token) => builder.bearer_auth(token),
            None => builder,
        }
    }

    /// `GET /v1/health`. Needs no token.
    pub async fn health(&self) -> Result<HealthResponse> {
        json(send(self.request(Method::GET, "/v1/health")).await?).await
    }

    /// `GET /v1/agents`: the agents registered in the app.
    pub async fn list_agents(&self) -> Result<Vec<AgentInfo>> {
        let items: Items<AgentInfo> =
            json(send(self.request(Method::GET, "/v1/agents")).await?).await?;
        Ok(items.items)
    }

    /// `POST /v1/agents/{agent_id}/runs`: starts a run and waits until it finishes or
    /// suspends.
    pub async fn create_run(
        &self,
        agent_id: &AgentId,
        request: &CreateRunRequest,
    ) -> Result<RunResult> {
        let path = format!("/v1/agents/{agent_id}/runs");
        json(send(self.request(Method::POST, &path).json(request)).await?).await
    }

    /// `POST /v1/agents/{agent_id}/runs` with `Accept: text/event-stream`: starts a run
    /// and streams its events. The stream resumes by itself after a dropped connection.
    pub async fn stream_run(
        &self,
        agent_id: &AgentId,
        request: &CreateRunRequest,
    ) -> Result<RunStream> {
        let path = format!("/v1/agents/{agent_id}/runs");
        let response = send(
            self.request(Method::POST, &path)
                .header(ACCEPT, "text/event-stream")
                .json(request),
        )
        .await?;
        let run_id = run_id_header(response.headers());
        Ok(RunStream::new(self.clone(), run_id, None, response))
    }

    /// `GET /v1/runs/{run_id}`. `None` when the server does not know the run.
    pub async fn get_run(&self, run_id: &RunId) -> Result<Option<Run>> {
        optional(self.request(Method::GET, &format!("/v1/runs/{run_id}"))).await
    }

    /// `GET /v1/runs`: the runs the server keeps in memory, newest first, optionally of one
    /// status and one agent. Suspended runs carry their [`RunInfo::suspension`].
    pub async fn list_runs(
        &self,
        status: Option<RunStatus>,
        agent_id: Option<&AgentId>,
        page: &PageRequest,
    ) -> Result<Page<RunInfo>> {
        let mut query = page_query(page);
        if let Some(status) = status {
            query.push(("status", status.as_str().to_owned()));
        }
        if let Some(agent) = agent_id {
            query.push(("agent_id", agent.to_string()));
        }
        json(send(self.request(Method::GET, "/v1/runs").query(&query)).await?).await
    }

    /// `GET /v1/runs/{run_id}/events`: the events of a run after `after` (a `seq`), or from
    /// the start when `None`. The stream resumes by itself after a dropped connection.
    pub async fn stream_run_events(&self, run_id: &RunId, after: Option<u64>) -> Result<RunStream> {
        let response = self.open_events(run_id, after).await?;
        Ok(RunStream::new(
            self.clone(),
            Some(run_id.clone()),
            after,
            response,
        ))
    }

    pub(crate) async fn open_events(&self, run_id: &RunId, after: Option<u64>) -> Result<Response> {
        let mut builder = self
            .request(Method::GET, &format!("/v1/runs/{run_id}/events"))
            .header(ACCEPT, "text/event-stream");
        if let Some(seq) = after {
            builder = builder.header("last-event-id", seq.to_string());
        }
        send(builder).await
    }

    pub(crate) const fn reconnect_policy(&self) -> &ReconnectPolicy {
        &self.reconnect
    }

    /// `POST /v1/runs/{run_id}/resume`: resumes a suspended run. Follow it with
    /// [`Client::stream_run_events`].
    pub async fn resume_run(&self, run_id: &RunId, request: &ResumeRunRequest) -> Result<Run> {
        let path = format!("/v1/runs/{run_id}/resume");
        json(send(self.request(Method::POST, &path).json(request)).await?).await
    }

    /// `POST /v1/runs/{run_id}/cancel`.
    pub async fn cancel_run(&self, run_id: &RunId) -> Result<Run> {
        let path = format!("/v1/runs/{run_id}/cancel");
        json(send(self.request(Method::POST, &path)).await?).await
    }

    /// `GET /v1/threads`: threads of `resource`, newest first.
    pub async fn list_threads(
        &self,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let mut query = page_query(page);
        query.push(("resource_id", resource.to_string()));
        json(send(self.request(Method::GET, "/v1/threads").query(&query)).await?).await
    }

    /// `GET /v1/threads/{thread_id}`. `None` when it does not exist.
    pub async fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<Thread>> {
        optional(self.request(Method::GET, &format!("/v1/threads/{thread_id}"))).await
    }

    /// `DELETE /v1/threads/{thread_id}`. Succeeds when it did not exist.
    pub async fn delete_thread(&self, thread_id: &ThreadId) -> Result<()> {
        send(self.request(Method::DELETE, &format!("/v1/threads/{thread_id}"))).await?;
        Ok(())
    }

    /// `GET /v1/threads/{thread_id}/messages`: messages, oldest first.
    pub async fn list_messages(
        &self,
        thread_id: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        let path = format!("/v1/threads/{thread_id}/messages");
        json(send(self.request(Method::GET, &path).query(&page_query(page))).await?).await
    }

    /// `GET /v1/traces`: recent traces, newest first, optionally of one agent.
    pub async fn list_traces(
        &self,
        agent_id: Option<&AgentId>,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>> {
        let mut query = page_query(page);
        if let Some(agent) = agent_id {
            query.push(("agent_id", agent.to_string()));
        }
        json(send(self.request(Method::GET, "/v1/traces").query(&query)).await?).await
    }

    /// `GET /v1/traces/{trace_id}`. `None` when it does not exist.
    ///
    /// Fails with `invalid_input`, without a request, when `trace_id` is not 32 lowercase
    /// hex characters.
    pub async fn get_trace(&self, trace_id: &str) -> Result<Option<TraceDetail>> {
        let valid = trace_id.len() == 32
            && trace_id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !valid {
            return Err(Error::invalid_input(
                "trace id must be 32 lowercase hex characters",
            ));
        }
        optional(self.request(Method::GET, &format!("/v1/traces/{trace_id}"))).await
    }
}

fn page_query(page: &PageRequest) -> Vec<(&'static str, String)> {
    let mut query = vec![("limit", page.limit.to_string())];
    if let Some(cursor) = &page.cursor {
        query.push(("cursor", cursor.clone()));
    }
    query
}

pub(crate) fn run_id_header(headers: &HeaderMap) -> Option<RunId> {
    headers
        .get(RUN_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| RunId::try_from(v).ok())
}

/// Sends the request and turns a non-success status into an error.
async fn send(builder: RequestBuilder) -> Result<Response> {
    let response = builder.send().await.map_err(network_error)?;
    if response.status().is_success() {
        Ok(response)
    } else {
        Err(error_from_response(response).await)
    }
}

/// Sends a lookup: `Ok(None)` when the server answered `404` with its own error envelope
/// and code `not_found`, the body on success, an error otherwise.
///
/// A `404` without the envelope (a proxy, or a base URL that misses the server) and the
/// server's `route_not_found` (a base URL that lands on the server but on no route) stay
/// errors, so a wrong base URL never reads as absence.
async fn optional<T: DeserializeOwned>(builder: RequestBuilder) -> Result<Option<T>> {
    let response = builder.send().await.map_err(network_error)?;
    let status = response.status();
    if status.is_success() {
        return json(response).await.map(Some);
    }
    match error_body(response).await? {
        Some(body) if status == StatusCode::NOT_FOUND && body.code == ErrorCode::NotFound => {
            Ok(None)
        }
        body => Err(error_from_parts(status, body)),
    }
}

async fn json<T: DeserializeOwned>(response: Response) -> Result<T> {
    let bytes = response.bytes().await.map_err(network_error)?;
    serde_json::from_slice(&bytes).map_err(|e| {
        Error::new(
            ErrorCode::Backend,
            format!("the server sent an unexpected body: {e}"),
        )
        .with_source(e)
    })
}

/// The error of a non-success response: its `{"error": ErrorBody}`, or one built from the
/// status when the body is not in that shape (for example from a proxy).
async fn error_from_response(response: Response) -> Error {
    let status = response.status();
    match error_body(response).await {
        Ok(body) => error_from_parts(status, body),
        Err(err) => err,
    }
}

/// The `ErrorBody` of a response, or `None` when its body is not `{"error": ErrorBody}`.
async fn error_body(response: Response) -> Result<Option<ErrorBody>> {
    let bytes = response.bytes().await.map_err(network_error)?;
    Ok(serde_json::from_slice::<ErrorEnvelope>(&bytes)
        .ok()
        .map(|envelope| envelope.error))
}

/// The error of a response with `status` and, when it had one, its `ErrorBody`.
fn error_from_parts(status: StatusCode, body: Option<ErrorBody>) -> Error {
    match body {
        Some(body) => Error::from(body),
        None => Error::new(
            code_for_status(status),
            format!("the server answered HTTP {status}"),
        ),
    }
}

/// Inverse of [`ErrorCode::http_status`], for responses without an error body.
fn code_for_status(status: StatusCode) -> ErrorCode {
    match status.as_u16() {
        400 | 422 => ErrorCode::InvalidInput,
        401 | 403 => ErrorCode::Unauthorized,
        404 => ErrorCode::NotFound,
        409 => ErrorCode::Conflict,
        429 => ErrorCode::RateLimited,
        499 => ErrorCode::Cancelled,
        501 => ErrorCode::Unsupported,
        502 | 503 => ErrorCode::Backend,
        408 | 504 => ErrorCode::Timeout,
        _ => ErrorCode::Internal,
    }
}

/// A transport failure: `timeout` when a timeout elapsed, `backend` otherwise.
pub(crate) fn network_error(err: reqwest::Error) -> Error {
    if err.is_timeout() {
        Error::new(ErrorCode::Timeout, format!("request timed out: {err}")).with_source(err)
    } else {
        Error::backend(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_is_normalized() {
        let client = Client::new("http://localhost:4111/api/?x=1").unwrap();
        assert_eq!(client.base_url().as_str(), "http://localhost:4111/api");
        assert!(Client::new("ftp://x").is_err());
        assert!(Client::new("mailto:a@b").is_err());
    }

    #[test]
    fn debug_hides_the_token() {
        let client = Client::new("http://localhost")
            .unwrap()
            .with_token("s3cret");
        assert!(!format!("{client:?}").contains("s3cret"));
    }

    #[test]
    fn backoff_doubles_up_to_the_cap() {
        let policy = ReconnectPolicy::default()
            .initial_backoff(Duration::from_millis(100))
            .max_backoff(Duration::from_millis(350));
        assert_eq!(policy.delay(1), Duration::from_millis(100));
        assert_eq!(policy.delay(2), Duration::from_millis(200));
        assert_eq!(policy.delay(3), Duration::from_millis(350));
        assert_eq!(policy.delay(64), Duration::from_millis(350));
    }

    #[test]
    fn statuses_map_to_codes() {
        assert_eq!(
            code_for_status(StatusCode::UNAUTHORIZED),
            ErrorCode::Unauthorized
        );
        assert_eq!(code_for_status(StatusCode::BAD_GATEWAY), ErrorCode::Backend);
        assert_eq!(
            code_for_status(StatusCode::GATEWAY_TIMEOUT),
            ErrorCode::Timeout
        );
    }
}
