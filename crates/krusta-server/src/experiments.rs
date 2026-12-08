//! Experiment routes (RFC 0017, "HTTP routes"): start experiments on the server (see
//! [`start`]), read, list, cancel, delete and compare them, read the results of their
//! items and follow them as they are stored (see [`events`]), in the caller's tenant.
//! Experiments quote agent answers, so they are a tenant-wide tool: with authentication
//! on every route needs a tenant-level owner
//! ([`require_tenant_owner`](crate::access::require_tenant_owner)).
//!
//! Status changes go through the store's conditional writes, so these routes, the runner
//! and recovery never overwrite each other: a cancel only sets `cancel_requested`, which
//! the server that runs the experiment sees when it renews its lease, and a delete of an
//! experiment that is not terminal first takes its lease, so it never deletes one that a
//! live server still runs.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::routing::{get, post};
use axum::{Json, Router};
use krusta_core::claim::ClaimTtl;
use krusta_core::connector::ExperimentStore;
use krusta_core::experiment::{
    CompareExperimentsRequest, Experiment, ExperimentClaimOutcome, ExperimentComparison, ItemResult,
};
use krusta_core::id::{DatasetId, ExperimentId, TenantId, WorkerId};
use krusta_core::page::Page;
use krusta_core::runner::RequestContext;
use krusta_core::{Error, ErrorCode};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::access::{require_tenant_owner, tenant_owner_only};
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::routes::{ApiJson, ApiPath, ApiQuery, ApiResult, default_limit, id, page};
use crate::state::ServerState;

mod events;
mod start;

pub(crate) use events::Wakers;
pub(crate) use start::{DEFAULT_MAX_EXPERIMENTS, DEFAULT_MAX_EXPERIMENTS_PER_TENANT, Slots};

/// The experiment routes, under `/v1`.
pub(crate) fn routes() -> Router<ServerState> {
    Router::new()
        .route(
            "/experiments",
            get(list_experiments).merge(
                post(start::start_experiment)
                    .layer(DefaultBodyLimit::max(start::MAX_START_BODY_BYTES)),
            ),
        )
        .route("/experiments/compare", post(compare_experiments))
        .route(
            "/experiments/{experiment_id}",
            get(get_experiment).delete(delete_experiment),
        )
        .route(
            "/experiments/{experiment_id}/cancel",
            post(cancel_experiment),
        )
        .route("/experiments/{experiment_id}/items", get(list_item_results))
        .route(
            "/experiments/{experiment_id}/events",
            get(events::stream_events),
        )
        // Runs before any extractor, so a caller without the role is refused before its
        // body or query is read.
        .route_layer(middleware::from_fn(tenant_owner_only))
}

/// The experiment store and the caller's tenant. [`tenant_owner_only`] has already
/// checked the role; checking it again here is a cheap backstop.
fn experiments(
    state: &ServerState,
    context: &RequestContext,
) -> ApiResult<(Arc<dyn ExperimentStore>, TenantId)> {
    require_tenant_owner(context)?;
    let store = state
        .experiments()
        .ok_or_else(|| ApiError(Error::unsupported("this server does not keep experiments")))?;
    Ok((Arc::clone(store), context.caller.scope.tenant_id.clone()))
}

/// Reads the experiment `id`, `not_found` when absent.
async fn read(
    store: &dyn ExperimentStore,
    tenant: &TenantId,
    id: &ExperimentId,
) -> ApiResult<Experiment> {
    Ok(store
        .get_experiment(tenant, id)
        .await?
        .ok_or_else(|| Error::not_found("experiment", id))?)
}

#[derive(Deserialize)]
struct ListQuery {
    dataset_id: Option<String>,
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

async fn list_experiments(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<ListQuery>,
) -> ApiResult<Json<Page<Experiment>>> {
    let (store, tenant) = experiments(&state, &context)?;
    let dataset: Option<DatasetId> = query.dataset_id.map(id).transpose()?;
    let page = page(query.limit, query.cursor)?;
    Ok(Json(
        store
            .list_experiments(&tenant, dataset.as_ref(), &page)
            .await?,
    ))
}

async fn get_experiment(
    State(state): State<ServerState>,
    ApiPath(experiment_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<Experiment>> {
    let (store, tenant) = experiments(&state, &context)?;
    let experiment_id: ExperimentId = id(experiment_id)?;
    Ok(Json(read(store.as_ref(), &tenant, &experiment_id).await?))
}

/// Asks the server that runs the experiment to cancel it, and answers the experiment
/// with `cancel_requested` set. A terminal experiment is `conflict`, as a terminal run
/// is.
async fn cancel_experiment(
    State(state): State<ServerState>,
    ApiPath(experiment_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<Experiment>> {
    let (store, tenant) = experiments(&state, &context)?;
    let experiment_id: ExperimentId = id(experiment_id)?;
    let experiment = read(store.as_ref(), &tenant, &experiment_id).await?;
    refuse_terminal(&experiment)?;
    store.request_cancel(&tenant, &experiment_id).await?;
    // Read again: the experiment may have finished meanwhile, which the answer shows.
    Ok(Json(read(store.as_ref(), &tenant, &experiment_id).await?))
}

fn refuse_terminal(experiment: &Experiment) -> ApiResult<()> {
    if experiment.status.is_terminal() {
        return Err(ApiError(Error::conflict(format!(
            "experiment `{}` is already {}",
            experiment.id,
            experiment.status.as_str()
        ))));
    }
    Ok(())
}

/// Deletes the experiment, its item results and its score records. An experiment that is
/// not terminal is deleted only when no live server holds its lease: the route takes the
/// lease itself first, so the runner of a lapsed experiment (whose writes are refused
/// once it is gone) cannot be mistaken for a live one. One still held answers
/// `conflict` (cancel it first). Deleting an unknown experiment answers `204`, after
/// deleting any score records a failed earlier delete left, so a retry finishes it.
async fn delete_experiment(
    State(state): State<ServerState>,
    ApiPath(experiment_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<StatusCode> {
    let (store, tenant) = experiments(&state, &context)?;
    let experiment_id: ExperimentId = id(experiment_id)?;
    let experiment = store.get_experiment(&tenant, &experiment_id).await?;
    if let Some(experiment) = experiment
        && !experiment.status.is_terminal()
    {
        take_lease(store.as_ref(), &tenant, &experiment_id).await?;
    }
    store.delete_experiment(&tenant, &experiment_id).await?;
    // Scores may live in another backend, so they are deleted here too (RFC 0017), and
    // last: a delete that fails here leaves no experiment, and its retry still gets here.
    if let Some(scores) = state.scores() {
        scores
            .delete_experiment_scores(&tenant, &experiment_id)
            .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Takes the lease of a non-terminal experiment, so no other server may claim it while
/// it is deleted. `conflict` when a live server holds it.
///
/// The worker is derived from the tenant and experiment ids, never generated: a delete
/// that fails after the claim (or whose request is dropped) leaves a lease that a retry,
/// on any replica, takes again (`Claimed`, as its owner) instead of answering `conflict`
/// until it expires. No runner uses such a worker id.
///
/// A store that keeps no leases (`unsupported`) gives no protection: the runner then
/// runs without a lease, so the experiment is deleted even while a runner works on it,
/// which stops at its next write (`not_found`). An experiment that turned terminal or
/// vanished meanwhile is deleted like any other.
async fn take_lease(
    store: &dyn ExperimentStore,
    tenant: &TenantId,
    experiment_id: &ExperimentId,
) -> ApiResult<()> {
    let claimed = store
        .claim_experiment(
            tenant,
            experiment_id,
            &deleting_worker(tenant, experiment_id)?,
            ClaimTtl::DEFAULT,
        )
        .await;
    match claimed {
        Ok(ExperimentClaimOutcome::Claimed(_) | ExperimentClaimOutcome::Finished) => Ok(()),
        // `Held`, or an outcome a newer core added: refuse rather than delete what may
        // still run.
        Ok(_) => Err(ApiError(Error::conflict(format!(
            "experiment `{experiment_id}` is running; cancel it before deleting it"
        )))),
        Err(err) if matches!(err.code(), ErrorCode::Unsupported | ErrorCode::NotFound) => Ok(()),
        Err(err) => Err(ApiError(err)),
    }
}

/// The worker that deletes `experiment_id` of `tenant`: `wrk_delete_` and the first 16
/// bytes of the SHA-256 of both ids, in hex.
fn deleting_worker(tenant: &TenantId, experiment_id: &ExperimentId) -> ApiResult<WorkerId> {
    let mut hasher = Sha256::new();
    // A `/` (which no id contains) keeps `("a", "bc")` and `("ab", "c")` apart, the same
    // on every architecture.
    hasher.update(tenant.as_str());
    hasher.update(b"/");
    hasher.update(experiment_id.as_str());
    let digest: [u8; 32] = hasher.finalize().into();
    let mut first = [0; 16];
    first.copy_from_slice(&digest[..16]);
    let hex = u128::from_be_bytes(first);
    WorkerId::try_from(format!("wrk_delete_{hex:032x}"))
        .map_err(|err| ApiError(Error::internal("invalid delete worker id").with_source(err)))
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

/// The results of the experiment's items, by item id, each with its scores. An unknown
/// experiment is `not_found`.
async fn list_item_results(
    State(state): State<ServerState>,
    ApiPath(experiment_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<ItemResult>>> {
    let (store, tenant) = experiments(&state, &context)?;
    let experiment_id: ExperimentId = id(experiment_id)?;
    let page = page(query.limit, query.cursor)?;
    // The store answers an empty page for an unknown experiment.
    read(store.as_ref(), &tenant, &experiment_id).await?;
    Ok(Json(
        store
            .list_item_results(&tenant, &experiment_id, &page)
            .await?,
    ))
}

async fn compare_experiments(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<CompareExperimentsRequest>,
) -> ApiResult<Json<ExperimentComparison>> {
    let (store, tenant) = experiments(&state, &context)?;
    request.validate()?;
    let comparison = store
        .compare_experiments(
            &tenant,
            &request.baseline,
            &request.experiments,
            &request.page(),
        )
        .await?;
    Ok(Json(comparison))
}
