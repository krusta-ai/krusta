//! Annotation queue routes (RFC 0017, "HTTP routes" and "Who may do what"): queues of
//! traces that people review against a rubric, in the caller's tenant. Reviewing looks
//! inside traces the caller may not own, so queues are a tenant-wide tool: with
//! authentication on, every route needs a tenant-level owner
//! ([`require_tenant_owner`](crate::access::require_tenant_owner)).
//!
//! - `GET, POST /v1/annotation-queues`, `GET, DELETE /v1/annotation-queues/{id}`: queues.
//!   The server sets the tenant, id and `created_at` of a new queue.
//! - `GET, POST /v1/annotation-queues/{id}/entries`: list entries (oldest first,
//!   optionally one `status`) or add 1 to 1000 traces.
//! - `PUT /v1/annotation-queues/{id}/entries/{trace_id}/assignee`: set or clear who
//!   should review an entry.
//! - `POST /v1/annotation-queues/{id}/entries/{trace_id}/review`: check the answers
//!   against the rubric, write one score per answer with the caller as reviewer
//!   (replacing the caller's earlier review of the entry), mark the entry reviewed, and
//!   answer the entry as stored (another reviewer who reviews it at the same moment may
//!   already show in it).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use krusta_core::Error;
use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{
    AddEntriesRequest, AnnotationQueue, AssignRequest, CreateQueueRequest, QueueEntry,
    ReviewRequest, ReviewStatus,
};
use krusta_core::id::{AnnotationQueueId, TenantId};
use krusta_core::page::Page;
use krusta_core::runner::RequestContext;
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;
use serde::Deserialize;

use crate::access::{require_tenant_owner, tenant_owner_only};
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::routes::{ApiJson, ApiPath, ApiQuery, ApiResult, default_limit, id, page};
use crate::scores::author;
use crate::state::ServerState;

/// The annotation queue routes, under `/v1`.
pub(crate) fn routes() -> Router<ServerState> {
    Router::new()
        .route("/annotation-queues", get(list_queues).post(create_queue))
        .route(
            "/annotation-queues/{queue_id}",
            get(get_queue).delete(delete_queue),
        )
        .route(
            "/annotation-queues/{queue_id}/entries",
            get(list_entries).post(add_entries),
        )
        .route(
            "/annotation-queues/{queue_id}/entries/{trace_id}/assignee",
            put(assign),
        )
        .route(
            "/annotation-queues/{queue_id}/entries/{trace_id}/review",
            post(review),
        )
        // Runs before any extractor, so a caller without the role is refused before its
        // body or query is read.
        .route_layer(middleware::from_fn(tenant_owner_only))
}

/// The score store and the caller's tenant. [`tenant_owner_only`] has already checked the
/// role; checking it again is a cheap backstop if the layer were ever dropped.
fn queues(
    state: &ServerState,
    context: &RequestContext,
) -> ApiResult<(Arc<dyn ScoreStore>, TenantId)> {
    require_tenant_owner(context)?;
    let store = state.scores().ok_or_else(|| {
        ApiError(Error::unsupported(
            "this server does not keep annotation queues",
        ))
    })?;
    Ok((Arc::clone(store), context.caller.scope.tenant_id.clone()))
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

async fn list_queues(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<AnnotationQueue>>> {
    let (store, tenant) = queues(&state, &context)?;
    let page = page(query.limit, query.cursor)?;
    Ok(Json(store.list_queues(&tenant, &page).await?))
}

async fn create_queue(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<CreateQueueRequest>,
) -> ApiResult<(StatusCode, Json<AnnotationQueue>)> {
    let (store, tenant) = queues(&state, &context)?;
    request.validate()?;
    let queue = AnnotationQueue::new(
        tenant,
        AnnotationQueueId::generate(),
        request,
        Timestamp::now(),
    );
    store.put_queue(&queue).await?;
    Ok((StatusCode::CREATED, Json(queue)))
}

async fn get_queue(
    State(state): State<ServerState>,
    ApiPath(queue_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<AnnotationQueue>> {
    let (store, tenant) = queues(&state, &context)?;
    let queue_id: AnnotationQueueId = id(queue_id)?;
    let queue = store
        .get_queue(&tenant, &queue_id)
        .await?
        .ok_or_else(|| Error::not_found("annotation queue", &queue_id))?;
    Ok(Json(queue))
}

async fn delete_queue(
    State(state): State<ServerState>,
    ApiPath(queue_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<StatusCode> {
    let (store, tenant) = queues(&state, &context)?;
    let queue_id: AnnotationQueueId = id(queue_id)?;
    store.delete_queue(&tenant, &queue_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The query of `GET /v1/annotation-queues/{id}/entries`.
#[derive(Deserialize)]
struct EntriesQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
    status: Option<ReviewStatus>,
}

async fn list_entries(
    State(state): State<ServerState>,
    ApiPath(queue_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<EntriesQuery>,
) -> ApiResult<Json<Page<QueueEntry>>> {
    let (store, tenant) = queues(&state, &context)?;
    let queue_id: AnnotationQueueId = id(queue_id)?;
    let page = page(query.limit, query.cursor)?;
    Ok(Json(
        store
            .list_queue_entries(&tenant, &queue_id, query.status, &page)
            .await?,
    ))
}

async fn add_entries(
    State(state): State<ServerState>,
    ApiPath(queue_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<AddEntriesRequest>,
) -> ApiResult<StatusCode> {
    let (store, tenant) = queues(&state, &context)?;
    let queue_id: AnnotationQueueId = id(queue_id)?;
    request.validate()?;
    store
        .add_to_queue(&tenant, &queue_id, &request.entries)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn assign(
    State(state): State<ServerState>,
    ApiPath((queue_id, trace_id)): ApiPath<(String, String)>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<AssignRequest>,
) -> ApiResult<StatusCode> {
    let (store, tenant) = queues(&state, &context)?;
    let queue_id: AnnotationQueueId = id(queue_id)?;
    let trace_id: TraceId = id(trace_id)?;
    store
        .assign(&tenant, &queue_id, &trace_id, request.assigned_to.as_ref())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn review(
    State(state): State<ServerState>,
    ApiPath((queue_id, trace_id)): ApiPath<(String, String)>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<ReviewRequest>,
) -> ApiResult<Json<QueueEntry>> {
    let (store, tenant) = queues(&state, &context)?;
    let queue_id: AnnotationQueueId = id(queue_id)?;
    let trace_id: TraceId = id(trace_id)?;
    let reviewer = author(&context);
    // A principal of a kind this version does not know is never allowed anything: with no
    // key, its review would replace every other such caller's.
    if context.caller.principal.is_some() && reviewer.is_none() {
        return Err(ApiError(Error::policy_denied(
            "this principal cannot review",
        )));
    }
    let queue = store
        .get_queue(&tenant, &queue_id)
        .await?
        .ok_or_else(|| Error::not_found("annotation queue", &queue_id))?;
    let not_queued = || Error::not_found("queue entry", &trace_id);
    let entry = store
        .get_queue_entry(&tenant, &queue_id, &trace_id)
        .await?
        .ok_or_else(not_queued)?;
    let now = Timestamp::now();
    let records = request.records(&queue, &entry, reviewer.as_ref(), now)?;
    store
        .submit_review(&tenant, &queue_id, &trace_id, reviewer.as_ref(), &records)
        .await?;
    // The stored entry, with the `reviewed_at` the store set. The review is written by
    // now, so if the queue was deleted since or the read fails, answer the entry as it
    // was marked instead of an error.
    let stored = match store.get_queue_entry(&tenant, &queue_id, &trace_id).await {
        Ok(stored) => stored,
        Err(err) => {
            tracing::warn!(error = %err, "could not read the reviewed entry back");
            None
        }
    };
    Ok(Json(stored.unwrap_or_else(|| {
        let mut marked = entry;
        marked.status = ReviewStatus::Reviewed;
        marked.reviewed_by = reviewer;
        marked.reviewed_at = Some(now);
        marked
    })))
}
