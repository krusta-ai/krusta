//! Snapshot export and import (`GET` and `POST /v1/datasets/{id}/snapshot`, RFC 0017):
//! one dataset version as JSON Lines ([`Snapshot`]).
//!
//! Export streams: a task pages the items out of the store into a bounded channel, and a
//! blocking thread writes them with [`Snapshot::write`] into another bounded channel that
//! the response body reads. A client that hangs up drops the body, which stops both.
//! Import reads the whole body (an import is one atomic `import_items`), then parses it
//! off the runtime.

use std::io::{self, BufWriter, Write};
use std::sync::Arc;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, Request, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use futures_util::stream;
use krusta_core::connector::DatasetStore;
use krusta_core::dataset::{
    DatasetItem, DatasetVersion, ItemFilter, ItemWriteResult, NewItem, Snapshot, SnapshotHeader,
};
use krusta_core::id::{DatasetId, TenantId};
use krusta_core::page::{MAX_PAGE_SIZE, PageRequest};
use krusta_core::{Error, Result};
use serde::Deserialize;
use tokio::sync::mpsc;

use super::datasets;
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::routes::{ApiPath, ApiQuery, ApiResult, id};
use crate::state::ServerState;

pub(super) use krusta_core::dataset::MAX_SNAPSHOT_BYTES;

/// Media type of a snapshot (JSON Lines).
const SNAPSHOT_CONTENT_TYPE: &str = "application/x-ndjson";
/// Bytes the writer gathers before it hands a chunk to the response body.
const CHUNK_BYTES: usize = 64 * 1024;
/// Chunks waiting for the client: with [`CHUNK_BYTES`], at most 512 KiB.
const CHUNKS_IN_FLIGHT: usize = 8;

#[derive(Deserialize)]
pub(super) struct ExportQuery {
    version: Option<DatasetVersion>,
}

/// `GET /v1/datasets/{id}/snapshot`: the dataset at `version` (default the latest), as a
/// stream. A dataset with no version yet, or a version above the latest, is
/// `invalid_input`. Errors found before the first byte are answered as usual; one found
/// while streaming (the store failing, an item hidden meanwhile) ends the body early, so
/// the snapshot is short of the items its header announces and a reader refuses it.
pub(super) async fn export_snapshot(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    ApiQuery(query): ApiQuery<ExportQuery>,
) -> ApiResult<Response> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    let dataset = store
        .get_dataset(&tenant, &dataset_id)
        .await?
        .ok_or_else(|| Error::not_found("dataset", &dataset_id))?;
    let latest = dataset.latest_version.ok_or_else(|| {
        Error::invalid_input(format!("dataset `{dataset_id}` has no version yet"))
    })?;
    let version = match query.version {
        Some(version) if version > latest => {
            return Err(ApiError(Error::invalid_input(format!(
                "dataset `{dataset_id}` has no version {version}; the latest is {latest}"
            ))));
        }
        Some(version) => version,
        None => latest,
    };
    // The record gives the count at the latest version; an older one is counted.
    let count = if version == latest {
        dataset.item_count
    } else {
        count_items(store.as_ref(), &tenant, &dataset_id, version).await?
    };
    let header = SnapshotHeader::new(dataset, version, count);

    let (items_tx, items_rx) = mpsc::channel(MAX_PAGE_SIZE as usize);
    let (chunks_tx, chunks_rx) = mpsc::channel(CHUNKS_IN_FLIGHT);
    tokio::spawn(page_items(store, tenant, dataset_id, version, items_tx));
    tokio::task::spawn_blocking(move || write_snapshot(&header, items_rx, &chunks_tx));

    let chunks = stream::unfold(chunks_rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    });
    let mut response = Body::from_stream(chunks).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(SNAPSHOT_CONTENT_TYPE),
    );
    Ok(response)
}

/// The items of the dataset at `version`.
async fn count_items(
    store: &dyn DatasetStore,
    tenant: &TenantId,
    dataset: &DatasetId,
    version: DatasetVersion,
) -> Result<u64> {
    let mut count = 0_u64;
    let mut page = PageRequest::first(MAX_PAGE_SIZE);
    loop {
        let items = store
            .list_items(
                tenant,
                dataset,
                Some(version),
                &ItemFilter::default(),
                &page,
            )
            .await?;
        count += items.items.len() as u64;
        match items.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return Ok(count),
        }
    }
}

/// Sends the items of the dataset at `version` to `items`, page by page, in id order; on
/// a store error, sends it and stops. Stops when the writer is gone.
async fn page_items(
    store: Arc<dyn DatasetStore>,
    tenant: TenantId,
    dataset: DatasetId,
    version: DatasetVersion,
    items: mpsc::Sender<Result<DatasetItem>>,
) {
    let mut page = PageRequest::first(MAX_PAGE_SIZE);
    loop {
        let listed = store
            .list_items(
                &tenant,
                &dataset,
                Some(version),
                &ItemFilter::default(),
                &page,
            )
            .await;
        let listed = match listed {
            Ok(listed) => listed,
            Err(err) => {
                // The writer reports it; if it is gone, nobody is listening.
                let _ = items.send(Err(err)).await;
                return;
            }
        };
        for item in listed.items {
            if items.send(Ok(item)).await.is_err() {
                return;
            }
        }
        match listed.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return,
        }
    }
}

/// Writes the snapshot from `items` into `chunks`. Runs on a blocking thread: it waits
/// on the channels and serializes every item. A failure is logged and sent as the last
/// chunk, which ends the response body early.
fn write_snapshot(
    header: &SnapshotHeader,
    mut items: mpsc::Receiver<Result<DatasetItem>>,
    chunks: &mpsc::Sender<io::Result<Bytes>>,
) {
    let mut store_error = None;
    let received = std::iter::from_fn(|| match items.blocking_recv()? {
        Ok(item) => Some(item),
        Err(err) => {
            store_error = Some(err);
            None
        }
    });
    let out = BufWriter::with_capacity(CHUNK_BYTES, ChunkWriter(chunks.clone()));
    let written = Snapshot::write(header, received, out);
    // A store error ends the items early, so the writer also fails on the count: the
    // store error is the cause.
    let ((Some(err), _) | (None, Err(err))) = (store_error, written) else {
        return;
    };
    if chunks.is_closed() {
        // The client hung up: nothing to report.
        return;
    }
    tracing::error!(
        dataset_id = %header.dataset.id,
        version = %header.version,
        error = %err,
        "a dataset snapshot export stopped early"
    );
    let _ = chunks.blocking_send(Err(io::Error::other(err)));
}

/// Sends what is written to it, as chunks of the response body.
struct ChunkWriter(mpsc::Sender<io::Result<Bytes>>);

impl Write for ChunkWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .blocking_send(Ok(Bytes::copy_from_slice(buf)))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "the client hung up"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `POST /v1/datasets/{id}/snapshot`: writes the items of a snapshot into a dataset with
/// no version yet, as version 1, keeping their ids. The tenant, dataset and versions in
/// the file are ignored. The body is at most [`MAX_SNAPSHOT_BYTES`] and must be declared
/// as JSON Lines (`application/x-ndjson` or `application/jsonl`).
pub(super) async fn import_snapshot(
    State(state): State<ServerState>,
    ApiPath(dataset_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    request: Request,
) -> ApiResult<Json<ItemWriteResult>> {
    let (store, tenant) = datasets(&state, &context)?;
    let dataset_id: DatasetId = id(dataset_id)?;
    // Checked before the body is read, so a refused request uploads nothing.
    require_json_lines(request.headers())?;
    let body = Bytes::from_request(request, &())
        .await
        .map_err(|rejection| {
            ApiError(Error::invalid_input(rejection.body_text()).with_source(rejection))
        })?;
    let items = tokio::task::spawn_blocking(move || read_snapshot(&body))
        .await
        .map_err(|err| Error::internal("reading a snapshot failed").with_source(err))??;
    let imported = store.import_items(&tenant, &dataset_id, &items).await;
    // Up to 256 MiB of items: freed off the runtime too.
    drop(tokio::task::spawn_blocking(move || drop(items)));
    Ok(Json(ItemWriteResult::new(imported?)))
}

/// The items of the snapshot in `body`, as `import_items` takes them.
fn read_snapshot(body: &[u8]) -> Result<Vec<NewItem>> {
    let (_header, items) = Snapshot::read(body)?;
    items.map(|item| item.map(NewItem::from)).collect()
}

/// Refuses a body that is not declared as JSON Lines, so a browser cannot send one
/// cross-origin without a preflight (as `text/plain`). `invalid_input` otherwise.
fn require_json_lines(headers: &HeaderMap) -> ApiResult<()> {
    let is_json_lines = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(|mime| mime.trim().to_ascii_lowercase())
        .is_some_and(|mime| mime == SNAPSHOT_CONTENT_TYPE || mime == "application/jsonl");
    if is_json_lines {
        Ok(())
    } else {
        Err(ApiError(Error::invalid_input(format!(
            "expected request with `Content-Type: {SNAPSHOT_CONTENT_TYPE}`"
        ))))
    }
}
