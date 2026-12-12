//! Handlers of the v1 routes.

use std::convert::Infallible;

use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{FromRequest, FromRequestParts, Path, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::api::{
    AgentInfo, CreateRunRequest, HealthResponse, ResumeRunRequest, RunInfo, TraceDetail,
    TraceSummary,
};
use krusta_core::connector::Thread;
use krusta_core::connector::TraceStore;
use krusta_core::event::EventEnvelope;
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::observe::{
    AggregateQuery, AggregateResult, SpanFilter, SpanQueryRequest, StatusFilter, TimeRange,
    TraceFilter, TraceQueryRequest,
};
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus};
use krusta_core::score::ScorerInfo;
use krusta_core::trace::{SpanRecord, TraceId, UnixNanos};
use krusta_core::{Error, Result};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::access;
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::state::ServerState;
use crate::traces::timed;

pub(crate) type ApiResult<T> = Result<T, ApiError>;

pub use krusta_core::api::RUN_ID_HEADER;

/// JSON body extractor that answers `invalid_input` in the API's error format.
pub(crate) struct ApiJson<T>(pub T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for ApiJson<T> {
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(json_rejection(rejection)),
        }
    }
}

fn json_rejection(rejection: JsonRejection) -> ApiError {
    ApiError(Error::invalid_input(rejection.body_text()).with_source(rejection))
}

/// Query extractor that answers `invalid_input` in the API's error format.
pub(crate) struct ApiQuery<T>(pub T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequestParts<S> for ApiQuery<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match axum::extract::Query::<T>::from_request_parts(parts, state).await {
            Ok(axum::extract::Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(query_rejection(rejection)),
        }
    }
}

fn query_rejection(rejection: QueryRejection) -> ApiError {
    ApiError(Error::invalid_input(rejection.body_text()).with_source(rejection))
}

/// Path extractor that answers `invalid_input` in the API's error format.
pub(crate) struct ApiPath<T>(pub T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for ApiPath<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(rejection) => Err(path_rejection(rejection)),
        }
    }
}

/// A segment that does not decode (for example invalid UTF-8) is the caller's fault; a
/// missing parameter is a routing bug and stays `internal`.
fn path_rejection(rejection: PathRejection) -> ApiError {
    // Axum answers 4xx for segments the client sent wrong and 5xx for routing bugs (a
    // missing or mistyped parameter), so its status decides the code.
    let message = rejection.body_text();
    let err = if rejection.status().is_client_error() {
        Error::invalid_input(message)
    } else {
        Error::internal(message)
    };
    ApiError(err.with_source(rejection))
}

/// Parses a path segment into an id newtype, answering `invalid_input`.
pub(crate) fn id<T: TryFrom<String, Error = Error>>(raw: String) -> ApiResult<T> {
    T::try_from(raw).map_err(ApiError)
}

/// The routes under `/v1` that need authentication.
pub(crate) fn protected() -> Router<ServerState> {
    Router::new()
        .route("/agents", get(list_agents))
        .route("/agents/{agent_id}/runs", post(create_run))
        .route("/runs", get(list_runs))
        .route("/runs/{run_id}", get(get_run))
        .route("/runs/{run_id}/events", get(stream_events))
        .route("/runs/{run_id}/resume", post(resume_run))
        .route("/runs/{run_id}/cancel", post(cancel_run))
        .route("/threads", get(list_threads))
        .route(
            "/threads/{thread_id}",
            get(get_thread).delete(delete_thread),
        )
        .route("/threads/{thread_id}/messages", get(list_messages))
        .route("/traces", get(list_traces))
        .route("/traces/{trace_id}", get(get_trace))
        .route("/scorers", get(list_scorers))
        .merge(
            // Trace and span queries and aggregations look inside traces the caller may
            // not own (RFC 0013, "HTTP routes"): a `has_span` or attribute condition
            // matches on any span. The layer refuses other callers before the body is
            // read.
            Router::new()
                .route("/traces/query", post(query_traces))
                .route("/spans/query", post(query_spans))
                .route("/traces/aggregate", post(aggregate_traces))
                .route_layer(axum::middleware::from_fn(access::tenant_owner_only)),
        )
        .merge(crate::datasets::routes())
        .merge(crate::scores::routes())
        .merge(crate::queues::routes())
        .merge(crate::experiments::routes())
}

/// The public routes under `/v1`.
pub(crate) fn public() -> Router<ServerState> {
    Router::new().route("/health", get(health))
}

/// Answer for unknown paths under `/v1`, and for known paths with a method they lack.
pub(crate) async fn not_found() -> ApiError {
    ApiError(Error::route_not_found("no such route"))
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse::default())
}

async fn list_agents(State(state): State<ServerState>) -> Json<Page<AgentInfo>> {
    let items = state
        .agents()
        .map(|agent| AgentInfo {
            id: agent.id().clone(),
            description: agent.description().map(str::to_owned),
            tools: agent.tools(),
        })
        .collect();
    Json(Page {
        items,
        next_cursor: None,
    })
}

/// The scorers registered with `ServerBuilder::scorer` (RFC 0017), by name. Any caller
/// may list them, like the agents: they are the app's, not a tenant's.
async fn list_scorers(State(state): State<ServerState>) -> Json<Page<ScorerInfo>> {
    let items = state
        .scorers()
        .map(|scorer| scorer.info().clone())
        .collect();
    Json(Page {
        items,
        next_cursor: None,
    })
}

fn wants_sse(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.contains("text/event-stream"))
}

async fn create_run(
    State(state): State<ServerState>,
    ApiPath(agent_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    headers: HeaderMap,
    ApiJson(request): ApiJson<CreateRunRequest>,
) -> ApiResult<Response> {
    let agent_id: AgentId = id(agent_id)?;
    let agent = state
        .agent(&agent_id)
        .ok_or_else(|| Error::not_found("agent", &agent_id))?;
    let run_id = state.runs().start(agent, request, context.clone()).await?;
    let run_header = HeaderValue::from_str(run_id.as_str())
        .map_err(|e| Error::internal(e.to_string()).with_source(e))?;
    let result = if wants_sse(&headers) {
        state
            .runs()
            .subscribe(&run_id, None, &context)
            .await
            .map(|events| sse(events, &state))
    } else {
        state
            .runs()
            .wait(&run_id, &context)
            .await
            .map(|result| Json(result).into_response())
    };
    // The run exists even when streaming it failed: always tell the client its id.
    let mut response = result.unwrap_or_else(|err| ApiError(err).into_response());
    response.headers_mut().insert(RUN_ID_HEADER, run_header);
    Ok(response)
}

fn sse(events: BoxStream<'static, EventEnvelope>, state: &ServerState) -> Response {
    let frames = events.map(|envelope| {
        let event = Event::default()
            .id(envelope.seq.to_string())
            .event(envelope.event.type_name())
            .json_data(&envelope)
            .unwrap_or_else(|error| {
                tracing::error!(
                    run_id = %envelope.run_id,
                    seq = envelope.seq,
                    %error,
                    "could not serialize a run event for SSE"
                );
                Event::default().comment("unserializable event")
            });
        Ok::<_, Infallible>(event)
    });
    Sse::new(frames)
        .keep_alive(KeepAlive::new().interval(state.runs().config().keep_alive))
        .into_response()
}

async fn get_run(
    State(state): State<ServerState>,
    ApiPath(run_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<Run>> {
    let run_id: RunId = id(run_id)?;
    let run = state
        .runs()
        .get(&run_id, &context)
        .await?
        .ok_or_else(|| Error::not_found("run", &run_id))?;
    Ok(Json(run))
}

/// The `Last-Event-ID` header of an SSE reconnect: the `seq` of the last event the client
/// got. `invalid_input` unless it is a non-negative integer.
pub(crate) fn last_event_id(headers: &HeaderMap) -> Result<Option<u64>> {
    headers
        .get("last-event-id")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .ok_or_else(|| {
                    Error::invalid_input("`Last-Event-ID` must be a non-negative integer")
                })
        })
        .transpose()
}

async fn stream_events(
    State(state): State<ServerState>,
    ApiPath(run_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let run_id: RunId = id(run_id)?;
    let after = last_event_id(&headers)?;
    let events = state.runs().subscribe(&run_id, after, &context).await?;
    Ok(sse(events, &state))
}

async fn resume_run(
    State(state): State<ServerState>,
    ApiPath(run_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<ResumeRunRequest>,
) -> ApiResult<(StatusCode, Json<Run>)> {
    let run_id: RunId = id(run_id)?;
    let run = state
        .runs()
        .resume(&run_id, request.payload, context)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(run)))
}

async fn cancel_run(
    State(state): State<ServerState>,
    ApiPath(run_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<Run>> {
    let run_id: RunId = id(run_id)?;
    let run = state.runs().cancel(&run_id, &context).await?;
    Ok(Json(run))
}

#[derive(Deserialize)]
struct ListThreadsQuery {
    resource_id: String,
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

#[derive(Deserialize)]
struct RunsQuery {
    status: Option<RunStatus>,
    agent_id: Option<String>,
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

async fn list_runs(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<RunsQuery>,
) -> ApiResult<Json<Page<RunInfo>>> {
    let agent: Option<AgentId> = query.agent_id.map(id).transpose()?;
    let page = page(query.limit, query.cursor)?;
    let runs = state
        .runs()
        .list(&context, query.status, agent.as_ref(), &page)?;
    Ok(Json(runs))
}

/// The query of a listing that takes only a page: `limit` (default
/// [`DEFAULT_QUERY_LIMIT`](krusta_core::observe::DEFAULT_QUERY_LIMIT)) and `cursor`. Queries
/// with more fields declare `limit` and `cursor` themselves and call [`page`]: the query
/// string decoder cannot read numbers through `#[serde(flatten)]`.
#[derive(Deserialize)]
pub(crate) struct PageQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

impl PageQuery {
    /// The page, or `invalid_input` for a `limit` out of range.
    pub(crate) fn page(self) -> ApiResult<PageRequest> {
        page(self.limit, self.cursor)
    }
}

/// The query of `GET /v1/traces`: conditions on the root span of each trace (RFC 0013,
/// HTTP routes). An unknown parameter is `invalid_input`, as in the query bodies: a
/// misspelled condition must not widen the listing.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TracesQuery {
    agent_id: Option<String>,
    status: Option<StatusFilter>,
    run_id: Option<String>,
    thread_id: Option<String>,
    /// Root start times in nanoseconds since the epoch, as decimal strings.
    start: Option<String>,
    end: Option<String>,
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

impl TracesQuery {
    /// The filter, or `invalid_input` for a value that is not valid.
    fn filter(self) -> ApiResult<(TraceFilter, PageRequest)> {
        let time = |raw: Option<String>| raw.map(UnixNanos::try_from).transpose();
        let time = TimeRange::new(time(self.start)?, time(self.end)?)?;
        let root = SpanFilter {
            time,
            status: self.status,
            agent_id: self.agent_id.map(id).transpose()?,
            run_id: self.run_id.map(id).transpose()?,
            thread_id: self.thread_id.map(id).transpose()?,
            ..SpanFilter::default()
        };
        let filter = TraceFilter {
            root,
            has_span: None,
        };
        Ok((filter, page(self.limit, self.cursor)?))
    }
}

pub(crate) const fn default_limit() -> u32 {
    krusta_core::observe::DEFAULT_QUERY_LIMIT
}

pub(crate) fn page(limit: u32, cursor: Option<String>) -> ApiResult<PageRequest> {
    if !(1..=krusta_core::page::MAX_PAGE_SIZE).contains(&limit) {
        return Err(ApiError(Error::invalid_input(format!(
            "`limit` must be between 1 and {}",
            krusta_core::page::MAX_PAGE_SIZE
        ))));
    }
    Ok(PageRequest { limit, cursor })
}

async fn list_threads(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<ListThreadsQuery>,
) -> ApiResult<Json<Page<Thread>>> {
    let resource: ResourceId = id(query.resource_id)?;
    let page = page(query.limit, query.cursor)?;
    let store = state.scoped(&context.caller);
    let threads = access::list_owned_threads(&store, &resource, &page, &context).await?;
    Ok(Json(threads))
}

async fn get_thread(
    State(state): State<ServerState>,
    ApiPath(thread_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<Thread>> {
    let thread_id: ThreadId = id(thread_id)?;
    let store = state.scoped(&context.caller);
    let thread = access::owned_thread(&store, &thread_id, &context)
        .await?
        .ok_or_else(|| Error::not_found("thread", &thread_id))?;
    Ok(Json(thread))
}

async fn delete_thread(
    State(state): State<ServerState>,
    ApiPath(thread_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<StatusCode> {
    let thread_id: ThreadId = id(thread_id)?;
    // Another caller's thread answers like a missing one: `204`, and nothing is deleted.
    let store = state.scoped(&context.caller);
    if access::owned_thread(&store, &thread_id, &context)
        .await?
        .is_some()
    {
        store.delete_thread(&thread_id).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_messages(
    State(state): State<ServerState>,
    ApiPath(thread_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<Message>>> {
    let thread_id: ThreadId = id(thread_id)?;
    let page = query.page()?;
    let store = state.scoped(&context.caller);
    if access::owned_thread(&store, &thread_id, &context)
        .await?
        .is_none()
    {
        return Err(ApiError(Error::not_found("thread", &thread_id)));
    }
    let messages = store.list_messages(&thread_id, &page).await?;
    Ok(Json(messages))
}

fn traces(state: &ServerState) -> ApiResult<&std::sync::Arc<dyn TraceStore>> {
    state
        .trace_store()
        .ok_or_else(|| ApiError(Error::unsupported("this server does not keep traces")))
}

async fn list_traces(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<TracesQuery>,
) -> ApiResult<Json<Page<TraceSummary>>> {
    let (filter, page) = query.filter()?;
    let store = traces(&state)?;
    let timeout = state.trace_timeout();
    let list = access::list_visible_traces(
        state.runs(),
        store.as_ref(),
        timeout,
        &filter,
        &page,
        &context,
    )
    .await?;
    Ok(Json(list))
}

async fn query_traces(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(body): ApiJson<TraceQueryRequest>,
) -> ApiResult<Json<Page<TraceSummary>>> {
    access::require_tenant_owner(&context)?;
    let page = page(body.limit, body.cursor)?;
    body.filter.check()?;
    let store = traces(&state)?;
    let timeout = state.trace_timeout();
    let list = access::list_visible_traces(
        state.runs(),
        store.as_ref(),
        timeout,
        &body.filter,
        &page,
        &context,
    )
    .await?;
    Ok(Json(list))
}

async fn query_spans(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(body): ApiJson<SpanQueryRequest>,
) -> ApiResult<Json<Page<SpanRecord>>> {
    access::require_tenant_owner(&context)?;
    let page = page(body.limit, body.cursor)?;
    body.filter.check()?;
    let tenant = &context.caller.scope.tenant_id;
    let query = traces(&state)?.query_spans(tenant, &body.filter, &page);
    Ok(Json(timed(state.trace_timeout(), query).await?))
}

async fn aggregate_traces(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(query): ApiJson<AggregateQuery>,
) -> ApiResult<Json<AggregateResult>> {
    access::require_tenant_owner(&context)?;
    let tenant = &context.caller.scope.tenant_id;
    let answer = traces(&state)?.aggregate(tenant, &query);
    Ok(Json(timed(state.trace_timeout(), answer).await?))
}

async fn get_trace(
    State(state): State<ServerState>,
    ApiPath(trace_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<TraceDetail>> {
    let trace_id: TraceId = id(trace_id)?;
    let tenant = &context.caller.scope.tenant_id;
    let read = traces(&state)?.get_trace(tenant, &trace_id);
    let trace = match timed(state.trace_timeout(), read).await? {
        Some(trace) => access::owned_trace(state.runs(), trace, &context).await?,
        None => None,
    }
    .ok_or_else(|| Error::not_found("trace", &trace_id))?;
    Ok(Json(trace))
}
