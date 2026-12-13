//! Rust client of the [Krusta](https://krusta.ai) HTTP API v1 (`spec/openapi/v1.yaml`).
//!
//! A thin `reqwest` client over the wire types of [`krusta_core::api`], plus
//! [`RunStream`]: the events of a run as Server-Sent Events, resumed with `Last-Event-ID`
//! when the connection drops. The design is RFC 0006. [`ExperimentStream`] follows the
//! results of an experiment (RFC 0017) the same way.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use krusta_client::Client;
//! use krusta_core::api::{CreateRunRequest, InputMessage};
//! use krusta_core::id::AgentId;
//!
//! # async fn run() -> krusta_core::Result<()> {
//! let client = Client::new("http://localhost:4111")?.with_token("change-me")?;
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
//! failures are `backend` errors, or `timeout` when a timeout elapsed.
//!
//! Every call has a time limit: opening a connection ([`DEFAULT_CONNECT_TIMEOUT`]), a
//! whole request ([`DEFAULT_REQUEST_TIMEOUT`], or [`DEFAULT_RUN_TIMEOUT`] for
//! [`Client::create_run`], which waits for the run), and the silence between two reads of
//! an event stream ([`DEFAULT_STREAM_IDLE_TIMEOUT`]). Event streams have no total limit:
//! a run streams for as long as it lasts.
//!
//! Every body has a size limit too: a response read whole ([`DEFAULT_MAX_RESPONSE_BYTES`])
//! and one event of an event stream ([`DEFAULT_MAX_EVENT_BYTES`]). A body past its limit
//! fails with `backend`.

mod datasets;
mod experiments;
mod queues;
mod scores;
mod snapshot;
mod sse;
mod stream;
mod traces;

use std::time::Duration;

use krusta_core::api::{
    AgentInfo, CreateRunRequest, HealthResponse, ResumeRunRequest, RunInfo, RunResult,
};
use krusta_core::connector::Thread;
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus};
use krusta_core::{Error, ErrorBody, ErrorCode, Result};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue};
use reqwest::{Method, RequestBuilder, Response, StatusCode, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;

pub use experiments::ExperimentStream;
pub use reqwest;
pub use snapshot::SnapshotStream;
pub use stream::RunStream;
pub use traces::lists_root;

pub use krusta_core::api::RUN_ID_HEADER;

/// Default limit for opening a connection.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Default limit for a whole request that is not a run or an event stream (lookups,
/// listings, `resume_run`, `cancel_run`, ...).
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Default limit for [`Client::create_run`], which waits until the run finishes or
/// suspends.
pub const DEFAULT_RUN_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Default limit for the silence of an event stream: waiting for its response headers,
/// then between two reads of its body. The server sends a keep-alive comment every 15
/// seconds by default, so an idle but healthy stream never reaches it.
pub const DEFAULT_STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Default limit for the size of a response body read whole (every call but the event
/// streams), including error bodies: 16 MiB.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Default limit for the size of one event of an event stream: about 1 MiB (the count
/// includes field names and newlines). An event stream has no total size limit.
pub const DEFAULT_MAX_EVENT_BYTES: usize = 1024 * 1024;

/// How an event stream ([`RunStream`], [`ExperimentStream`]) reconnects after its
/// connection drops.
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
///
/// Time limits, each changed by its `with_*` method:
///
/// | Limit | Default | Applies to |
/// |---|---|---|
/// | connect | [`DEFAULT_CONNECT_TIMEOUT`] | opening a connection (fixed; see [`Client::with_http`]) |
/// | request | [`DEFAULT_REQUEST_TIMEOUT`] | every call but `create_run` and the event streams |
/// | run | [`DEFAULT_RUN_TIMEOUT`] | [`Client::create_run`] |
/// | stream idle | [`DEFAULT_STREAM_IDLE_TIMEOUT`] | the headers, then each read, of an event stream |
///
/// A call past its limit fails with `timeout`.
///
/// Size limits, changed the same way:
///
/// | Limit | Default | Applies to |
/// |---|---|---|
/// | response | [`DEFAULT_MAX_RESPONSE_BYTES`] | a response body read whole, error bodies included |
/// | event | [`DEFAULT_MAX_EVENT_BYTES`] | one event of an event stream |
///
/// A body past its limit fails with `backend`. A dataset snapshot export
/// ([`Client::export_dataset_snapshot`]) is read a line at a time, each line at most
/// [`MAX_ITEM_BYTES`](krusta_core::dataset::MAX_ITEM_BYTES), with the stream idle limit.
#[derive(Clone)]
pub struct Client {
    base: Url,
    http: reqwest::Client,
    /// The `Authorization` header value, built once by [`Client::with_token`].
    authorization: Option<HeaderValue>,
    reconnect: ReconnectPolicy,
    request_timeout: Duration,
    run_timeout: Duration,
    stream_idle_timeout: Duration,
    max_response_bytes: usize,
    max_event_bytes: usize,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("base", &self.base.as_str())
            .field("token", &self.authorization.as_ref().map(|_| "<redacted>"))
            .field("reconnect", &self.reconnect)
            .field("request_timeout", &self.request_timeout)
            .field("run_timeout", &self.run_timeout)
            .field("stream_idle_timeout", &self.stream_idle_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_event_bytes", &self.max_event_bytes)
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
        let http = reqwest::Client::builder()
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .build()
            .map_err(network_error)?;
        Ok(Self {
            base,
            http,
            authorization: None,
            reconnect: ReconnectPolicy::default(),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            run_timeout: DEFAULT_RUN_TIMEOUT,
            stream_idle_timeout: DEFAULT_STREAM_IDLE_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_event_bytes: DEFAULT_MAX_EVENT_BYTES,
        })
    }

    /// Sends `token` as a bearer token on every request.
    ///
    /// The same rule as the server's tokens: surrounding whitespace is trimmed (a trailing
    /// newline left from reading a file), and the rest must be non-empty visible ASCII
    /// without spaces, or this fails with `invalid_input`.
    ///
    /// ```
    /// let client = krusta_client::Client::new("http://localhost:4111")?;
    /// let client = client.with_token("change-me\n")?;
    /// assert!(client.with_token("change\nme").is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn with_token(mut self, token: &str) -> Result<Self> {
        let token = token.trim();
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::invalid_input(
                "the token must be non-empty visible ASCII",
            ));
        }
        let mut value = HeaderValue::try_from(format!("Bearer {token}"))
            .map_err(|err| Error::invalid_input("invalid token").with_source(err))?;
        value.set_sensitive(true);
        self.authorization = Some(value);
        Ok(self)
    }

    /// Uses `http` for requests, for example one with a proxy.
    ///
    /// The request, run and stream idle limits of this client still apply: on normal calls
    /// and [`Client::create_run`] they replace any total `timeout` set on `http`. Event
    /// streams set no total limit, so a total `timeout` on `http` still applies to them and
    /// cuts them when it elapses (they then reconnect); leave it unset. The connect limit
    /// is the one set on `http` (none unless it sets one).
    #[must_use]
    pub fn with_http(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// How event streams ([`RunStream`], [`ExperimentStream`]) reconnect. Default: [`ReconnectPolicy::default`].
    #[must_use]
    pub fn with_reconnect(mut self, policy: ReconnectPolicy) -> Self {
        self.reconnect = policy;
        self
    }

    /// Replaces the limit for a whole request (default [`DEFAULT_REQUEST_TIMEOUT`]), for
    /// every call but [`Client::create_run`] and the event streams.
    ///
    /// Fails with `invalid_input` when `timeout` is zero.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// let client = krusta_client::Client::new("http://localhost:4111")?
    ///     .with_request_timeout(Duration::from_secs(5))?;
    /// assert!(client.with_request_timeout(Duration::ZERO).is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn with_request_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.request_timeout = non_zero(timeout, "request timeout")?;
        Ok(self)
    }

    /// Replaces the limit for [`Client::create_run`] (default [`DEFAULT_RUN_TIMEOUT`]),
    /// which waits until the run finishes or suspends. Past it the call fails with
    /// `timeout`; the run keeps going on the server.
    ///
    /// Fails with `invalid_input` when `timeout` is zero.
    pub fn with_run_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.run_timeout = non_zero(timeout, "run timeout")?;
        Ok(self)
    }

    /// Replaces the limit for the silence of an event stream (default
    /// [`DEFAULT_STREAM_IDLE_TIMEOUT`]): waiting for its response headers, then between two
    /// reads of its body. Keep it above the server's keep-alive interval. A stream that
    /// stays silent past it reconnects like after a dropped connection, and yields a
    /// `timeout` error when no attempt is left.
    ///
    /// Fails with `invalid_input` when `timeout` is zero.
    pub fn with_stream_idle_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.stream_idle_timeout = non_zero(timeout, "stream idle timeout")?;
        Ok(self)
    }

    /// Replaces the limit for the size of a response body read whole (default
    /// [`DEFAULT_MAX_RESPONSE_BYTES`]), for every call but the event streams. A larger
    /// success body fails the call with `backend`; a larger error body is not read, and
    /// the error is built from the HTTP status alone.
    ///
    /// Fails with `invalid_input` when `bytes` is zero.
    ///
    /// ```
    /// let client = krusta_client::Client::new("http://localhost:4111")?
    ///     .with_max_response_bytes(1024 * 1024)?;
    /// assert!(client.with_max_response_bytes(0).is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn with_max_response_bytes(mut self, bytes: usize) -> Result<Self> {
        self.max_response_bytes = non_zero_size(bytes, "max response bytes")?;
        Ok(self)
    }

    /// Replaces the limit for the size of one event of an event stream (default
    /// [`DEFAULT_MAX_EVENT_BYTES`]). A larger event ends the event stream ([`RunStream`],
    /// [`ExperimentStream`]) with a `backend` error, without reconnecting; the events before it are still yielded.
    ///
    /// The limit is approximate: it counts the event's data together with its field names
    /// (`data:`) and the newlines between its lines, so the largest data it lets through
    /// is a few bytes smaller.
    ///
    /// Fails with `invalid_input` when `bytes` is zero.
    ///
    /// ```
    /// let client = krusta_client::Client::new("http://localhost:4111")?
    ///     .with_max_event_bytes(64 * 1024)?;
    /// assert!(client.with_max_event_bytes(0).is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn with_max_event_bytes(mut self, bytes: usize) -> Result<Self> {
        self.max_event_bytes = non_zero_size(bytes, "max event bytes")?;
        Ok(self)
    }

    pub(crate) const fn max_event_bytes(&self) -> usize {
        self.max_event_bytes
    }

    /// The base URL requests go to.
    pub fn base_url(&self) -> &Url {
        &self.base
    }

    /// A request limited to [`Client::with_request_timeout`] as a whole.
    pub(crate) fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.untimed_request(method, path)
            .timeout(self.request_timeout)
    }

    /// A request with no total limit, for event streams (their idle limit is applied by
    /// [`Client::send_stream`] and the streams themselves, [`RunStream`] and
    /// [`ExperimentStream`]).
    pub(crate) fn untimed_request(&self, method: Method, path: &str) -> RequestBuilder {
        let url = format!("{}{path}", self.base.as_str().trim_end_matches('/'));
        let builder = self.http.request(method, url);
        match &self.authorization {
            Some(value) => builder.header(AUTHORIZATION, value.clone()),
            None => builder,
        }
    }

    /// Sends the request of an event stream, waiting for its headers at most the stream
    /// idle limit.
    pub(crate) async fn send_stream(&self, builder: RequestBuilder) -> Result<Response> {
        tokio::time::timeout(self.stream_idle_timeout, self.send(builder))
            .await
            .map_err(|elapsed| {
                Error::timeout(format!(
                    "the event stream did not answer within {:?}",
                    self.stream_idle_timeout
                ))
                .with_source(elapsed)
            })?
    }

    pub(crate) const fn stream_idle_timeout(&self) -> Duration {
        self.stream_idle_timeout
    }

    /// `GET /v1/health`. Needs no token.
    pub async fn health(&self) -> Result<HealthResponse> {
        self.json(self.send(self.request(Method::GET, "/v1/health")).await?)
            .await
    }

    /// `GET /v1/agents`: the agents registered in the app.
    pub async fn list_agents(&self) -> Result<Vec<AgentInfo>> {
        let items: Items<AgentInfo> = self
            .json(self.send(self.request(Method::GET, "/v1/agents")).await?)
            .await?;
        Ok(items.items)
    }

    /// `POST /v1/agents/{agent_id}/runs`: starts a run and waits until it finishes or
    /// suspends.
    ///
    /// Past [`Client::with_run_timeout`] the call fails with `timeout`, but the run keeps
    /// going on the server and its id is lost. For runs that may last long, use
    /// [`Client::stream_run`], which has no total limit and reports the run id first.
    pub async fn create_run(
        &self,
        agent_id: &AgentId,
        request: &CreateRunRequest,
    ) -> Result<RunResult> {
        let path = format!("/v1/agents/{agent_id}/runs");
        let builder = self
            .untimed_request(Method::POST, &path)
            .timeout(self.run_timeout)
            .json(request);
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/agents/{agent_id}/runs` with `Accept: text/event-stream`: starts a run
    /// and streams its events. The stream resumes by itself after a dropped connection.
    ///
    /// When the response headers do not come within the stream idle limit, the call fails
    /// with `timeout` and is not retried (`POST` is not idempotent): the run may be going
    /// on the server without its id.
    pub async fn stream_run(
        &self,
        agent_id: &AgentId,
        request: &CreateRunRequest,
    ) -> Result<RunStream> {
        let path = format!("/v1/agents/{agent_id}/runs");
        let response = self
            .send_stream(
                self.untimed_request(Method::POST, &path)
                    .header(ACCEPT, "text/event-stream")
                    .json(request),
            )
            .await?;
        let run_id = run_id_header(response.headers());
        Ok(RunStream::new(self.clone(), run_id, None, response))
    }

    /// `GET /v1/runs/{run_id}`. `None` when the server does not know the run.
    pub async fn get_run(&self, run_id: &RunId) -> Result<Option<Run>> {
        self.optional(self.request(Method::GET, &format!("/v1/runs/{run_id}")))
            .await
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
        self.json(
            self.send(self.request(Method::GET, "/v1/runs").query(&query))
                .await?,
        )
        .await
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
        self.open_sse(&format!("/v1/runs/{run_id}/events"), after)
            .await
    }

    /// Opens the event stream at `path`, after `after` (a `seq`) when given.
    pub(crate) async fn open_sse(&self, path: &str, after: Option<u64>) -> Result<Response> {
        let mut builder = self
            .untimed_request(Method::GET, path)
            .header(ACCEPT, "text/event-stream");
        if let Some(seq) = after {
            builder = builder.header("last-event-id", seq.to_string());
        }
        self.send_stream(builder).await
    }

    pub(crate) const fn reconnect_policy(&self) -> &ReconnectPolicy {
        &self.reconnect
    }

    /// `POST /v1/runs/{run_id}/resume`: resumes a suspended run. Follow it with
    /// [`Client::stream_run_events`].
    pub async fn resume_run(&self, run_id: &RunId, request: &ResumeRunRequest) -> Result<Run> {
        let path = format!("/v1/runs/{run_id}/resume");
        self.json(
            self.send(self.request(Method::POST, &path).json(request))
                .await?,
        )
        .await
    }

    /// `POST /v1/runs/{run_id}/cancel`.
    pub async fn cancel_run(&self, run_id: &RunId) -> Result<Run> {
        let path = format!("/v1/runs/{run_id}/cancel");
        self.json(self.send(self.request(Method::POST, &path)).await?)
            .await
    }

    /// `GET /v1/threads`: threads of `resource`, newest first.
    pub async fn list_threads(
        &self,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let mut query = page_query(page);
        query.push(("resource_id", resource.to_string()));
        self.json(
            self.send(self.request(Method::GET, "/v1/threads").query(&query))
                .await?,
        )
        .await
    }

    /// `GET /v1/threads/{thread_id}`. `None` when it does not exist.
    pub async fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<Thread>> {
        self.optional(self.request(Method::GET, &format!("/v1/threads/{thread_id}")))
            .await
    }

    /// `DELETE /v1/threads/{thread_id}`. Succeeds when it did not exist.
    pub async fn delete_thread(&self, thread_id: &ThreadId) -> Result<()> {
        self.send(self.request(Method::DELETE, &format!("/v1/threads/{thread_id}")))
            .await?;
        Ok(())
    }

    /// `GET /v1/threads/{thread_id}/messages`: messages, oldest first.
    pub async fn list_messages(
        &self,
        thread_id: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        let path = format!("/v1/threads/{thread_id}/messages");
        self.json(
            self.send(self.request(Method::GET, &path).query(&page_query(page)))
                .await?,
        )
        .await
    }
}

/// `timeout`, or `invalid_input` naming `what` when it is zero.
fn non_zero(timeout: Duration, what: &str) -> Result<Duration> {
    if timeout.is_zero() {
        return Err(Error::invalid_input(format!("{what} must not be zero")));
    }
    Ok(timeout)
}

/// `bytes`, or `invalid_input` naming `what` when it is zero.
fn non_zero_size(bytes: usize, what: &str) -> Result<usize> {
    if bytes == 0 {
        return Err(Error::invalid_input(format!("{what} must not be zero")));
    }
    Ok(bytes)
}

pub(crate) fn page_query(page: &PageRequest) -> Vec<(&'static str, String)> {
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

impl Client {
    /// Sends the request and turns a non-success status into an error.
    pub(crate) async fn send(&self, builder: RequestBuilder) -> Result<Response> {
        let response = builder.send().await.map_err(network_error)?;
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(self.error_from_response(response).await)
        }
    }

    /// Sends a lookup: `Ok(None)` when the server answered `404` with its own error
    /// envelope and code `not_found`, the body on success, an error otherwise.
    ///
    /// A `404` without the envelope (a proxy, or a base URL that misses the server) and the
    /// server's `route_not_found` (a base URL that lands on the server but on no route)
    /// stay errors, so a wrong base URL never reads as absence.
    pub(crate) async fn optional<T: DeserializeOwned>(
        &self,
        builder: RequestBuilder,
    ) -> Result<Option<T>> {
        let response = builder.send().await.map_err(network_error)?;
        let status = response.status();
        if status.is_success() {
            return self.json(response).await.map(Some);
        }
        match self.error_body(response).await? {
            Some(body) if status == StatusCode::NOT_FOUND && body.code == ErrorCode::NotFound => {
                Ok(None)
            }
            body => Err(error_from_parts(status, body)),
        }
    }

    /// The JSON body of `response`, read up to the response size limit.
    pub(crate) async fn json<T: DeserializeOwned>(&self, response: Response) -> Result<T> {
        let limit = self.max_response_bytes;
        let bytes = read_limited(response, limit).await?.ok_or_else(|| {
            Error::new(
                ErrorCode::Backend,
                format!(
                    "the server sent a body larger than the {limit} byte limit \
                     (max_response_bytes)"
                ),
            )
        })?;
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::new(
                ErrorCode::Backend,
                format!("the server sent an unexpected body: {e}"),
            )
            .with_source(e)
        })
    }

    /// The error of a non-success response: its `{"error": ErrorBody}`, or one built from
    /// the status when the body is not in that shape (for example from a proxy) or is over
    /// the response size limit.
    async fn error_from_response(&self, response: Response) -> Error {
        let status = response.status();
        match self.error_body(response).await {
            Ok(body) => error_from_parts(status, body),
            Err(err) => err,
        }
    }

    /// The `ErrorBody` of a response, or `None` when its body is not
    /// `{"error": ErrorBody}` or is over the response size limit.
    async fn error_body(&self, response: Response) -> Result<Option<ErrorBody>> {
        let Some(bytes) = read_limited(response, self.max_response_bytes).await? else {
            return Ok(None);
        };
        Ok(serde_json::from_slice::<ErrorEnvelope>(&bytes)
            .ok()
            .map(|envelope| envelope.error))
    }
}

/// The body of `response`, read in chunks; `None` as soon as it is known to be longer
/// than `limit` bytes (from `Content-Length`, or once the chunks read pass it).
async fn read_limited(mut response: Response, limit: usize) -> Result<Option<Vec<u8>>> {
    if response
        .content_length()
        .is_some_and(|len| len > limit as u64)
    {
        return Ok(None);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network_error)? {
        if chunk.len() > limit - body.len() {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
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
        // A body-less 403 comes from a proxy or gateway; the server's own `policy_denied`
        // always has a body, whose code wins.
        401 | 403 => ErrorCode::Unauthorized,
        402 => ErrorCode::BudgetExceeded,
        404 => ErrorCode::NotFound,
        // A method the path lacks: the server answers it as `route_not_found` (with a
        // body); a body-less 405 comes from a proxy or an older server.
        405 => ErrorCode::RouteNotFound,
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
        Error::timeout(format!("request timed out: {err}")).with_source(err)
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
            .with_token("s3cret")
            .unwrap();
        assert!(!format!("{client:?}").contains("s3cret"));
    }

    #[test]
    fn invalid_tokens_are_invalid_input() {
        let client = Client::new("http://localhost").unwrap();
        for token in ["", " \n", "a\nb", "a b", "señha"] {
            let err = client.clone().with_token(token).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{token:?}");
        }
        let trimmed = client.with_token(" s3cret\n").unwrap();
        let request = trimmed.request(Method::GET, "/v1/agents").build().unwrap();
        assert_eq!(request.headers()[AUTHORIZATION], "Bearer s3cret");
        assert!(request.headers()[AUTHORIZATION].is_sensitive());
    }

    #[test]
    fn zero_timeouts_are_invalid_input() {
        let client = Client::new("http://localhost").unwrap();
        for result in [
            client.clone().with_request_timeout(Duration::ZERO),
            client.clone().with_run_timeout(Duration::ZERO),
            client.clone().with_stream_idle_timeout(Duration::ZERO),
        ] {
            assert_eq!(result.unwrap_err().code(), ErrorCode::InvalidInput);
        }
        let client = client
            .with_request_timeout(Duration::from_secs(1))
            .unwrap()
            .with_run_timeout(Duration::from_secs(2))
            .unwrap()
            .with_stream_idle_timeout(Duration::from_secs(3))
            .unwrap();
        assert_eq!(client.request_timeout, Duration::from_secs(1));
        assert_eq!(client.run_timeout, Duration::from_secs(2));
        assert_eq!(client.stream_idle_timeout, Duration::from_secs(3));
    }

    #[test]
    fn size_limits_must_not_be_zero() {
        let client = Client::new("http://localhost").unwrap();
        for result in [
            client.clone().with_max_response_bytes(0),
            client.clone().with_max_event_bytes(0),
        ] {
            assert_eq!(result.unwrap_err().code(), ErrorCode::InvalidInput);
        }
        assert_eq!(client.max_response_bytes, DEFAULT_MAX_RESPONSE_BYTES);
        let client = client
            .with_max_response_bytes(10)
            .unwrap()
            .with_max_event_bytes(20)
            .unwrap();
        assert_eq!(
            (client.max_response_bytes, client.max_event_bytes),
            (10, 20)
        );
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
            code_for_status(StatusCode::PAYMENT_REQUIRED),
            ErrorCode::BudgetExceeded
        );
        assert_eq!(
            code_for_status(StatusCode::GATEWAY_TIMEOUT),
            ErrorCode::Timeout
        );
        assert_eq!(
            code_for_status(StatusCode::METHOD_NOT_ALLOWED),
            ErrorCode::RouteNotFound
        );
    }
}
