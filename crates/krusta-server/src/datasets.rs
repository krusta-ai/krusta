//! Dataset routes (RFC 0017, "HTTP routes"): datasets, their items, versions and item
//! history, snapshots, in the caller's tenant. Datasets are a tenant-wide tool, so with
//! authentication on every route needs a tenant-level owner
//! ([`require_tenant_owner`](crate::access::require_tenant_owner)).

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, FromRequest, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use krusta_core::Error;
use krusta_core::connector::DatasetStore;
use krusta_core::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemSourceKind,
    ItemWrite, ItemWriteResult, NewDataset, VersionInfo,
};
use krusta_core::id::{DatasetId, DatasetItemId, TenantId};
use krusta_core::page::Page;
use krusta_core::runner::RequestContext;
use serde::Deserialize;

use crate::access::require_tenant_owner;
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::routes::{ApiJson, ApiPath, ApiQuery, ApiResult, default_limit, id, page};
use crate::state::ServerState;

mod snapshot;

use krusta_core::dataset::MAX_SNAPSHOT_BYTES;
use snapshot::{export_snapshot, import_snapshot};

/// Largest body of a batch write (`POST /v1/datasets/{id}/items`): 64 MiB (RFC 0017).
/// Other dataset routes keep Axum's default limit (2 MiB).
const MAX_WRITE_BODY_BYTES: usize = 64 * 1024 * 1024;

/// The dataset routes, under `/v1`.
pub(crate) fn routes() -> Router<ServerState> {
    Router::new()
        .route("/datasets", get(list_datasets).post(create_dataset))
        .route(
            "/datasets/{dataset_id}",
            get(get_dataset)
                .patch(update_dataset)
                .delete(delete_dataset),
        )
        .route("/datasets/{dataset_id}/versions", get(list_versions))
        .route(
            "/datasets/{dataset_id}/items",
            get(list_items)
                .merge(post(write_items).layer(DefaultBodyLimit::max(MAX_WRITE_BODY_BYTES))),
        )
        .route("/datasets/{dataset_id}/items/{item_id}", get(get_item))
        .route(
            "/datasets/{dataset_id}/items/{item_id}/history",
            get(item_history),
        )
        .route(
            "/datasets/{dataset_id}/snapshot",
            get(export_snapshot)
                .merge(post(import_snapshot).layer(DefaultBodyLimit::max(MAX_SNAPSHOT_BYTES))),
        )
        // Runs before any extractor, so a caller without the role is refused before its
        // body or query is read, and learns nothing, not even whether the server keeps
        // datasets.
        .route_layer(middleware::from_fn(tenant_owner_only))
}

/// Middleware: refuses callers who may not use datasets
/// ([`require_tenant_owner`]). The authentication layer, outside it, has already stored
/// the [`CallerContext`].
async fn tenant_owner_only(
    CallerContext(context): CallerContext,
    request: Request,
    next: Next,
) -> Response {
    match require_tenant_owner(&context) {
        Ok(()) => next.run(request).await,
        Err(err) => ApiError(err).into_response(),
    }
}

/// The dataset store and the caller's tenant. [`tenant_owner_only`] has already checked
/// the role before any extractor ran; checking it again here is a cheap backstop, so a
/// handler can never be reached without it (for example if the layer were dropped).
fn datasets(
    state: &ServerState,
    context: &RequestContext,
) -> ApiResult<(Arc<dyn DatasetStore>, TenantId)> {
    require_tenant_owner(context)?;
    let store = state
        .datasets()
        .ok_or_else(|| ApiError(Error::unsupported("this server does not keep datasets")))?;
    Ok((Arc::clone(store), context.caller.scope.tenant_id.clone()))
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

async fn list_datasets(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<Dataset>>> {
    let (store, tenant) = datasets(&state, &context)?;
    let page = page(query.limit, query.cursor)?;
    Ok(Json(store.list_datasets(&tenant, &page).await?))
}

async fn create_dataset(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(new): ApiJson<NewDataset>,
) -> ApiResult<(StatusCode, Json<Dataset>)> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset = store.create_dataset(&tenant, &new).await?;
    Ok((StatusCode::CREATED, Json(dataset)))
}

async fn get_dataset(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<Json<Dataset>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    let dataset = store
        .get_dataset(&tenant, &dataset_id)
        .await?
        .ok_or_else(|| Error::not_found("dataset", &dataset_id))?;
    Ok(Json(dataset))
}

async fn update_dataset(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiJson(patch): ApiJson<DatasetPatch>,
) -> ApiResult<Json<Dataset>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    Ok(Json(
        store.update_dataset(&tenant, &dataset_id, &patch).await?,
    ))
}

async fn delete_dataset(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
) -> ApiResult<StatusCode> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    store.delete_dataset(&tenant, &dataset_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_versions(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<VersionInfo>>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    let page = page(query.limit, query.cursor)?;
    Ok(Json(
        store.list_versions(&tenant, &dataset_id, &page).await?,
    ))
}

#[derive(Deserialize)]
struct ListItemsQuery {
    version: Option<DatasetVersion>,
    q: Option<String>,
    source: Option<ItemSourceKind>,
    #[serde(default = "default_limit")]
    limit: u32,
    cursor: Option<String>,
}

async fn list_items(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<ListItemsQuery>,
) -> ApiResult<Json<Page<DatasetItem>>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    let page = page(query.limit, query.cursor)?;
    let mut filter = query.q.map(ItemFilter::text).unwrap_or_default();
    if let Some(source) = query.source {
        filter = filter.with_source(source);
    }
    // The store validates the filter, after its `not_found` check.
    let items = store
        .list_items(&tenant, &dataset_id, query.version, &filter, &page)
        .await?;
    Ok(Json(items))
}

async fn write_items(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    request: Request,
) -> ApiResult<Json<ItemWriteResult>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    // Checked before the body is read, so a refused request uploads nothing.
    require_json(request.headers())?;
    let body = Bytes::from_request(request, &()).await;
    let write = parse_write(body).await?;
    // The store validates the write (`ItemWrite::validate`), off the runtime where it can.
    let version = store.write_items(&tenant, &dataset_id, &write).await?;
    Ok(Json(ItemWriteResult::new(version)))
}

#[derive(Deserialize)]
struct GetItemQuery {
    version: Option<DatasetVersion>,
}

async fn get_item(
    State(state): State<ServerState>,
    ApiPath((dataset_id, item_id)): ApiPath<(String, String)>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<GetItemQuery>,
) -> ApiResult<Json<DatasetItem>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    let item_id: DatasetItemId = id(item_id)?;
    let item = store
        .get_item(&tenant, &dataset_id, &item_id, query.version)
        .await?
        .ok_or_else(|| Error::not_found("dataset item", &item_id))?;
    Ok(Json(item))
}

async fn item_history(
    State(state): State<ServerState>,
    ApiPath((dataset_id, item_id)): ApiPath<(String, String)>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<PageQuery>,
) -> ApiResult<Json<Page<ItemRevision>>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    let item_id: DatasetItemId = id(item_id)?;
    let page = page(query.limit, query.cursor)?;
    let history = store
        .item_history(&tenant, &dataset_id, &item_id, &page)
        .await?;
    Ok(Json(history))
}

/// Parses a batch write. Up to 64 MiB of JSON is long CPU work, so it runs off the
/// runtime (AGENTS.md rule 13). A body over the limit or that does not parse is
/// `invalid_input`.
async fn parse_write(body: Result<Bytes, BytesRejection>) -> ApiResult<ItemWrite> {
    let bytes = body.map_err(|rejection| {
        ApiError(Error::invalid_input(rejection.body_text()).with_source(rejection))
    })?;
    tokio::task::spawn_blocking(move || serde_json::from_slice::<ItemWrite>(&bytes))
        .await
        .map_err(|err| Error::internal("parsing a dataset write failed").with_source(err))?
        .map_err(|err| {
            ApiError(Error::invalid_input(format!("invalid write: {err}")).with_source(err))
        })
}

/// Refuses a body that is not declared as JSON (`application/json` or a `+json` type),
/// as the other JSON routes do through Axum's `Json`: a browser sends a cross-origin
/// `text/plain` POST without a preflight, so accepting it would let another site write
/// through a caller's cookies. `invalid_input` otherwise.
fn require_json(headers: &HeaderMap) -> ApiResult<()> {
    require_media_type(headers, "application/json", |mime| {
        mime == "application/json" || (mime.starts_with("application/") && mime.ends_with("+json"))
    })
}

/// `Ok` when the request's `Content-Type` (without parameters, lowercased) passes
/// `accepts`; `invalid_input` naming `expected` otherwise, or when there is none.
fn require_media_type(
    headers: &HeaderMap,
    expected: &str,
    accepts: impl Fn(&str) -> bool,
) -> ApiResult<()> {
    let accepted = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(|mime| mime.trim().to_ascii_lowercase())
        .is_some_and(|mime| accepts(&mime));
    if accepted {
        Ok(())
    } else {
        Err(ApiError(Error::invalid_input(format!(
            "expected request with `Content-Type: {expected}`"
        ))))
    }
}
