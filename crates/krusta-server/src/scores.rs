//! Feedback and score routes (RFC 0017, "HTTP routes" and "Who may do what"): feedback
//! from applications, the scores of one run or trace, and the tenant's scores, in the
//! caller's tenant.
//!
//! - `POST /v1/feedback` resolves each request's target with the same checks as reading
//!   the run or trace (RFC 0006), sets the caller as author, and writes the whole batch at
//!   once, after every request was checked.
//! - `GET /v1/runs/{id}/scores` and `GET /v1/traces/{id}/scores` show a tenant owner every
//!   record, and any other reader of the run or trace only the feedback it wrote.
//! - `GET /v1/scores` lists the tenant's scores and `POST /v1/scores/stats` aggregates
//!   them ([`ScoreAggregateQuery`]): tenant-wide tools, for tenant owners.
//! - `GET, PUT, DELETE /v1/scores/{id}`: a feedback or review record by its author, every
//!   record by a tenant owner. Anything else answers like an unknown id. `PUT` changes
//!   the comment and metadata, and the value of feedback ([`ScoreUpdate`]).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::{get, post};
use axum::{Json, Router};
use krusta_core::Error;
use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{
    FeedbackRequest, FeedbackResult, MAX_FEEDBACK_BATCH, ScoreAggregateQuery, ScoreFilter,
    ScoreRecord, ScoreSource, ScoreSourceKind, ScoreTarget, ScoreUpdate,
};
use krusta_core::id::{AnnotationQueueId, ExperimentId, RunId, ScoreId, ScorerName, TenantId};
use krusta_core::observe::AggregateResult;
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::PrincipalKey;
use krusta_core::runner::RequestContext;
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;
use serde::Deserialize;

use crate::access::{owned_trace, require_tenant_owner, tenant_owner_only};
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::routes::{ApiJson, ApiPath, ApiQuery, ApiResult, default_limit, id, page};
use crate::state::ServerState;
use crate::traces::timed;

/// The feedback and score routes, under `/v1`.
pub(crate) fn routes() -> Router<ServerState> {
    Router::new()
        .route("/feedback", post(send_feedback))
        .route("/runs/{run_id}/scores", get(run_scores))
        .route("/traces/{trace_id}/scores", get(trace_scores))
        .route(
            "/scores/{score_id}",
            get(get_score).put(update_score).delete(delete_score),
        )
        .merge(
            // The tenant's scores are a tenant-wide tool: the layer refuses other callers
            // before the query is read.
            Router::new()
                .route("/scores", get(list_scores))
                .route("/scores/stats", post(score_stats))
                .route_layer(middleware::from_fn(tenant_owner_only)),
        )
}

/// The score store and the caller's tenant.
fn scores(
    state: &ServerState,
    context: &RequestContext,
) -> ApiResult<(Arc<dyn ScoreStore>, TenantId)> {
    let store = state
        .scores()
        .ok_or_else(|| ApiError(Error::unsupported("this server does not keep scores")))?;
    Ok((Arc::clone(store), context.caller.scope.tenant_id.clone()))
}

/// The caller's principal key: the author of the feedback it sends. `None` without a
/// principal (authentication off) or for a principal without a key.
pub(crate) fn author(context: &RequestContext) -> Option<PrincipalKey> {
    context
        .caller
        .principal
        .as_ref()
        .and_then(krusta_core::principal::Principal::key)
}

/// Whether `context` may read and delete `record`: a tenant owner (or anyone with
/// authentication off) any record, another caller the feedback and reviews it wrote.
fn may_touch(context: &RequestContext, record: &ScoreRecord) -> bool {
    if require_tenant_owner(context).is_ok() {
        return true;
    }
    let by_people = matches!(
        record.source,
        ScoreSource::Feedback | ScoreSource::Annotation { .. }
    );
    by_people && record.author.is_some() && record.author == author(context)
}

/// `filter` narrowed to what `context` may see about one run or trace it may read: every
/// record for a tenant owner, else only the feedback it wrote (none when it has no key).
fn visible(context: &RequestContext, mut filter: ScoreFilter) -> Option<ScoreFilter> {
    if require_tenant_owner(context).is_ok() {
        return Some(filter);
    }
    filter.source = Some(ScoreSourceKind::Feedback);
    filter.author = Some(author(context)?);
    Some(filter)
}

/// The requests of a `POST /v1/feedback` body: one request or an array. Parsed by shape,
/// so an error names the field that is wrong (`invalid_input`, with the cause attached).
fn feedback_requests(body: serde_json::Value) -> ApiResult<Vec<FeedbackRequest>> {
    let parsed = if body.is_array() {
        serde_json::from_value(body)
    } else {
        serde_json::from_value(body).map(|request| vec![request])
    };
    parsed.map_err(|err| {
        ApiError(Error::invalid_input(format!("invalid feedback: {err}")).with_source(err))
    })
}

/// The target of `request`, checked as reading its run or trace is (RFC 0006). A run or
/// trace the caller may not read is `not_found`, like an unknown one.
async fn resolve(
    state: &ServerState,
    context: &RequestContext,
    request: &FeedbackRequest,
) -> ApiResult<ScoreTarget> {
    if let Some(run_id) = &request.run_id {
        let run = state
            .runs()
            .owned(run_id, context)
            .await?
            .ok_or_else(|| Error::not_found("run", run_id))?;
        if let Some(trace_id) = &request.trace_id
            && run.trace_id.as_ref() != Some(trace_id)
        {
            return Err(ApiError(Error::invalid_input(format!(
                "run `{run_id}` is not a run of trace `{trace_id}`"
            ))));
        }
        return Ok(match run.trace_id {
            Some(trace_id) => ScoreTarget::Trace {
                trace_id,
                span_id: run.root_span_id,
                run_id: Some(run_id.clone()),
            },
            None => ScoreTarget::Run {
                run_id: run_id.clone(),
            },
        });
    }
    let Some(trace_id) = &request.trace_id else {
        // `FeedbackRequest::validate` has already refused a request with neither.
        return Err(ApiError(Error::invalid_input(
            "feedback names a run (`run_id`), a trace (`trace_id`) or both",
        )));
    };
    readable_trace(state, context, trace_id).await?;
    Ok(ScoreTarget::Trace {
        trace_id: trace_id.clone(),
        span_id: request.span_id.clone(),
        run_id: None,
    })
}

/// Checks that `context` may read `trace_id` (RFC 0006 rules): `not_found` when it may not
/// or the trace is unknown, `unsupported` without a trace store.
async fn readable_trace(
    state: &ServerState,
    context: &RequestContext,
    trace_id: &TraceId,
) -> ApiResult<()> {
    let store = state
        .trace_store()
        .ok_or_else(|| ApiError(Error::unsupported("this server does not keep traces")))?;
    let tenant = &context.caller.scope.tenant_id;
    let read = store.get_trace(tenant, trace_id);
    let visible = match timed(state.trace_timeout(), read).await? {
        Some(trace) => owned_trace(state.runs(), trace, context).await?.is_some(),
        None => false,
    };
    if visible {
        Ok(())
    } else {
        Err(ApiError(Error::not_found("trace", trace_id)))
    }
}

async fn send_feedback(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> ApiResult<(StatusCode, Json<FeedbackResult>)> {
    let requests = feedback_requests(body)?;
    if !(1..=MAX_FEEDBACK_BATCH).contains(&requests.len()) {
        return Err(ApiError(Error::invalid_input(format!(
            "send 1 to {MAX_FEEDBACK_BATCH} feedback requests at once, got {}",
            requests.len()
        ))));
    }
    let (store, tenant) = scores(&state, &context)?;
    requests
        .iter()
        .try_for_each(FeedbackRequest::validate)
        .map_err(ApiError)?;
    let author = author(&context);
    // A principal of a kind this version does not know is never allowed anything: with no
    // key, its feedback would share ids with every other such caller's.
    if context.caller.principal.is_some() && author.is_none() {
        return Err(ApiError(Error::policy_denied(
            "this principal cannot send feedback",
        )));
    }
    let now = Timestamp::now();
    let mut records = Vec::with_capacity(requests.len());
    for request in &requests {
        let target = resolve(&state, &context, request).await?;
        let (value, comment) = request.score()?;
        let mut record = ScoreRecord::new(
            tenant.clone(),
            target,
            ScoreSource::Feedback,
            value,
            author.clone(),
            now,
        )?
        .with_metadata(request.metadata.clone());
        if let Some(comment) = comment {
            record = record.with_comment(comment);
        }
        keep_run(store.as_ref(), &tenant, &mut record).await?;
        records.push(record);
    }
    store.put_scores(&tenant, &records).await?;
    // Read back what was stored: a record that replaced earlier feedback keeps its first
    // `created_at`.
    let mut stored = Vec::with_capacity(records.len());
    for record in records {
        stored.push(
            store
                .get_score(&tenant, &record.id)
                .await?
                .unwrap_or(record),
        );
    }
    Ok((StatusCode::CREATED, Json(FeedbackResult::new(stored))))
}

/// Feedback by trace id names no run, yet has the id of feedback sent by run id on the
/// same span (the id leaves the run out). When it replaces such a record, the record keeps
/// its run, so it stays in that run's scores.
async fn keep_run(
    store: &dyn ScoreStore,
    tenant: &TenantId,
    record: &mut ScoreRecord,
) -> ApiResult<()> {
    let ScoreTarget::Trace {
        run_id: run @ None, ..
    } = &mut record.target
    else {
        return Ok(());
    };
    if let Some(stored) = store.get_score(tenant, &record.id).await?
        && let ScoreTarget::Trace {
            run_id: Some(stored_run),
            ..
        } = stored.target
    {
        *run = Some(stored_run);
    }
    Ok(())
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

/// A page of `filter` for `context`, or an empty one when it may see nothing.
async fn visible_page(
    store: &dyn ScoreStore,
    tenant: &TenantId,
    context: &RequestContext,
    filter: ScoreFilter,
    page: &PageRequest,
) -> ApiResult<Page<ScoreRecord>> {
    match visible(context, filter) {
        Some(filter) => Ok(store.list_scores(tenant, &filter, page).await?),
        None => Ok(Page {
            items: Vec::new(),
            next_cursor: None,
        }),
    }
}

async fn run_scores(
    State(state): State<ServerState>,
    ApiPath(run_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<ScoreRecord>>> {
    let run_id: RunId = id(run_id)?;
    let page = page(query.limit, query.cursor)?;
    let (store, tenant) = scores(&state, &context)?;
    // A tenant owner sees the scores of every run of the tenant, as it does every trace
    // (RFC 0013); any other caller only those of the runs it may read (RFC 0006).
    let found = if require_tenant_owner(&context).is_ok() {
        state
            .scoped(&context.caller)
            .get_run(&run_id)
            .await?
            .is_some()
    } else {
        state.runs().owned(&run_id, &context).await?.is_some()
    };
    if !found {
        return Err(ApiError(Error::not_found("run", &run_id)));
    }
    let mut filter = ScoreFilter::default();
    filter.run_id = Some(run_id);
    Ok(Json(
        visible_page(store.as_ref(), &tenant, &context, filter, &page).await?,
    ))
}

async fn trace_scores(
    State(state): State<ServerState>,
    ApiPath(trace_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<ScoreRecord>>> {
    let trace_id: TraceId = id(trace_id)?;
    let page = page(query.limit, query.cursor)?;
    let (store, tenant) = scores(&state, &context)?;
    // A tenant owner may read every trace of the tenant (RFC 0013), so only other callers
    // need the trace store to check theirs.
    if require_tenant_owner(&context).is_err() {
        readable_trace(&state, &context, &trace_id).await?;
    }
    let mut filter = ScoreFilter::default();
    filter.trace_id = Some(trace_id);
    Ok(Json(
        visible_page(store.as_ref(), &tenant, &context, filter, &page).await?,
    ))
}

/// The query of `GET /v1/scores`: [`ScoreFilter`] fields and a page.
#[derive(Deserialize)]
struct ScoresQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
    scorer: Option<String>,
    source: Option<ScoreSourceKind>,
    trace_id: Option<String>,
    run_id: Option<String>,
    experiment_id: Option<String>,
    queue_id: Option<String>,
    author: Option<String>,
    from: Option<i64>,
    to: Option<i64>,
}

impl ScoresQuery {
    /// The filter and page, each value checked by its newtype (`invalid_input`).
    fn filter(self) -> ApiResult<(ScoreFilter, PageRequest)> {
        let mut filter = ScoreFilter::default();
        filter.scorer = self.scorer.map(id::<ScorerName>).transpose()?;
        filter.source = self.source;
        filter.trace_id = self.trace_id.map(id::<TraceId>).transpose()?;
        filter.run_id = self.run_id.map(id::<RunId>).transpose()?;
        filter.experiment_id = self.experiment_id.map(id::<ExperimentId>).transpose()?;
        filter.queue_id = self.queue_id.map(id::<AnnotationQueueId>).transpose()?;
        filter.author = self.author.map(id::<PrincipalKey>).transpose()?;
        filter.from = self.from.map(Timestamp);
        filter.to = self.to.map(Timestamp);
        filter.validate()?;
        Ok((filter, page(self.limit, self.cursor)?))
    }
}

async fn list_scores(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<ScoresQuery>,
) -> ApiResult<Json<Page<ScoreRecord>>> {
    require_tenant_owner(&context)?;
    let (filter, page) = query.filter()?;
    let (store, tenant) = scores(&state, &context)?;
    Ok(Json(store.list_scores(&tenant, &filter, &page).await?))
}

async fn score_stats(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(query): ApiJson<ScoreAggregateQuery>,
) -> ApiResult<Json<AggregateResult>> {
    require_tenant_owner(&context)?;
    let (store, tenant) = scores(&state, &context)?;
    Ok(Json(store.score_stats(&tenant, &query).await?))
}

/// The record `score_id` if `context` may read it, else `None`.
async fn touchable(
    store: &dyn ScoreStore,
    tenant: &TenantId,
    context: &RequestContext,
    score_id: &ScoreId,
) -> ApiResult<Option<ScoreRecord>> {
    Ok(store
        .get_score(tenant, score_id)
        .await?
        .filter(|record| may_touch(context, record)))
}

async fn get_score(
    State(state): State<ServerState>,
    ApiPath(score_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<ScoreRecord>> {
    let score_id: ScoreId = id(score_id)?;
    let (store, tenant) = scores(&state, &context)?;
    let record = touchable(store.as_ref(), &tenant, &context, &score_id)
        .await?
        .ok_or_else(|| Error::not_found("score", &score_id))?;
    Ok(Json(record))
}

async fn update_score(
    State(state): State<ServerState>,
    ApiPath(score_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiJson(update): ApiJson<ScoreUpdate>,
) -> ApiResult<Json<ScoreRecord>> {
    let score_id: ScoreId = id(score_id)?;
    let (store, tenant) = scores(&state, &context)?;
    let record = touchable(store.as_ref(), &tenant, &context, &score_id)
        .await?
        .ok_or_else(|| Error::not_found("score", &score_id))?;
    let changed = update.apply(&record, Timestamp::now())?;
    store.replace_score(&changed).await?;
    Ok(Json(changed))
}

async fn delete_score(
    State(state): State<ServerState>,
    ApiPath(score_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<StatusCode> {
    let score_id: ScoreId = id(score_id)?;
    let (store, tenant) = scores(&state, &context)?;
    // A record the caller may not touch answers like a missing one: `204`, and nothing
    // is deleted.
    if touchable(store.as_ref(), &tenant, &context, &score_id)
        .await?
        .is_some()
    {
        store.delete_score(&tenant, &score_id).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}
