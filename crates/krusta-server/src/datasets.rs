//! Dataset routes (RFC 0017, "HTTP routes"): datasets, their items, versions and item
//! history, in the caller's tenant. Datasets are a tenant-wide tool, so with
//! authentication on every route needs a tenant-level owner
//! ([`require_tenant_owner`](crate::access::require_tenant_owner)).

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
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
            get(list_items).post(write_items),
        )
        .route("/datasets/{dataset_id}/items/{item_id}", get(get_item))
        .route(
            "/datasets/{dataset_id}/items/{item_id}/history",
            get(item_history),
        )
}

/// The dataset store and the caller's tenant, once the caller may use datasets. The
/// role is checked first, so a caller without it learns nothing, not even whether the
/// server keeps datasets.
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
    filter.validate()?;
    let items = store
        .list_items(&tenant, &dataset_id, query.version, &filter, &page)
        .await?;
    Ok(Json(items))
}

async fn write_items(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiJson(write): ApiJson<ItemWrite>,
) -> ApiResult<Json<ItemWriteResult>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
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
