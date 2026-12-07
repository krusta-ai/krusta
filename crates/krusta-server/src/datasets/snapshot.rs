//! Snapshot export and import (`GET` and `POST /v1/datasets/{id}/snapshot`, RFC 0017):
//! one dataset version as JSON Lines ([`Snapshot`]).
//!
//! Export streams: a task pages the items out of the store into a bounded channel, and a
//! blocking thread writes them with [`Snapshot::write`] into another bounded channel that
//! the response body reads. A client that hangs up drops the body, which stops both; one
//! that stops reading for [`EXPORT_IDLE_TIMEOUT`] stops them too.
//! Import reads the whole body (an import is one atomic `import_items`), then parses it
//! off the runtime.

use std::cell::Cell;
use std::io::{self, BufWriter, Write};
use std::sync::Arc;
use std::time::Duration;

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
use krusta_core::page::{MAX_PAGE_SIZE, Page, PageRequest};
use krusta_core::{Error, Result};
use serde::Deserialize;
use tokio::runtime::Handle;
use tokio::sync::mpsc;

use super::datasets;
use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::routes::{ApiPath, ApiQuery, ApiResult, id};
use crate::state::ServerState;

/// Media type of a snapshot (JSON Lines).
const SNAPSHOT_CONTENT_TYPE: &str = "application/x-ndjson";
/// Bytes the writer gathers before it hands a chunk to the response body.
const CHUNK_BYTES: usize = 64 * 1024;
/// Chunks waiting for the client: with [`CHUNK_BYTES`], at most 512 KiB.
const CHUNKS_IN_FLIGHT: usize = 8;
/// Items read ahead of the writer, besides the page being sent.
const ITEMS_IN_FLIGHT: usize = 64;
/// How long an export waits for a client that reads nothing before it gives up: 60 s.
/// Without it, a client that keeps the connection open and stops reading would hold a
/// blocking thread and the paging task forever.
pub(super) const EXPORT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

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
    // The record gives the count at the latest version; an older one is counted, which
    // reads it once more (a count per version could spare that later).
    let count = if version == latest {
        dataset.item_count
    } else {
        count_items(store.as_ref(), &tenant, &dataset_id, version).await?
    };
    let header = SnapshotHeader::new(dataset, version, count);
    // The first page is read before answering, so a store that fails at once gets a
    // proper error status instead of a cut body.
    let first = store
        .list_items(
            &tenant,
            &dataset_id,
            Some(version),
            &ItemFilter::default(),
            &PageRequest::first(MAX_PAGE_SIZE),
        )
        .await?;

    let (items_tx, items_rx) = mpsc::channel(ITEMS_IN_FLIGHT);
    let (chunks_tx, chunks_rx) = mpsc::channel(CHUNKS_IN_FLIGHT);
    tokio::spawn(page_items(
        store, tenant, dataset_id, version, first, items_tx,
    ));
    let handle = Handle::current();
    tokio::task::spawn_blocking(move || {
        write_snapshot(
            &header,
            items_rx,
            &ChunkSender {
                chunks: chunks_tx,
                handle,
                client_gone: Cell::new(false),
            },
        );
    });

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

/// Sends the items of the dataset at `version` to `items`, from the page `first` on, in
/// id order; on a store error, sends it and stops. Stops when the writer is gone.
async fn page_items(
    store: Arc<dyn DatasetStore>,
    tenant: TenantId,
    dataset: DatasetId,
    version: DatasetVersion,
    first: Page<DatasetItem>,
    items: mpsc::Sender<Result<DatasetItem>>,
) {
    let mut listed = first;
    loop {
        let next = listed.next_cursor.take();
        for item in listed.items {
            if items.send(Ok(item)).await.is_err() {
                return;
            }
        }
        let Some(cursor) = next else {
            return;
        };
        let page = PageRequest {
            limit: MAX_PAGE_SIZE,
            cursor: Some(cursor),
        };
        listed = match store
            .list_items(
                &tenant,
                &dataset,
                Some(version),
                &ItemFilter::default(),
                &page,
            )
            .await
        {
            Ok(listed) => listed,
            Err(err) => {
                // The writer reports it; if it is gone, nobody is listening.
                let _ = items.send(Err(err)).await;
                return;
            }
        };
    }
}

/// Writes the snapshot from `items` into `chunks`. Runs on a blocking thread: it waits
/// on the channels and serializes every item. A failure is logged and sent as the last
/// chunk, which ends the response body early.
fn write_snapshot(
    header: &SnapshotHeader,
    mut items: mpsc::Receiver<Result<DatasetItem>>,
    chunks: &ChunkSender,
) {
    let mut store_error = None;
    let received = std::iter::from_fn(|| match items.blocking_recv()? {
        Ok(item) => Some(item),
        Err(err) => {
            store_error = Some(err);
            None
        }
    });
    let out = BufWriter::with_capacity(CHUNK_BYTES, ChunkWriter(chunks));
    let written = Snapshot::write(header, received, out);
    // A store error ends the items early, so the writer also fails on the count: the
    // store error is the cause.
    let ((Some(err), _) | (None, Err(err))) = (store_error, written) else {
        return;
    };
    if chunks.client_gone.get() || chunks.chunks.is_closed() {
        // The client hung up or stopped reading: nothing to report to it.
        tracing::warn!(
            dataset_id = %header.dataset.id,
            version = %header.version,
            error = %err,
            "a dataset snapshot export stopped: the client left or stopped reading"
        );
        return;
    }
    tracing::error!(
        dataset_id = %header.dataset.id,
        version = %header.version,
        error = %err,
        "a dataset snapshot export stopped early"
    );
    // Best effort: a client that stopped reading gets nothing more.
    let _ = chunks.send(Err(io::Error::other(err)));
}

/// The response body's side of an export, seen from the blocking writer.
struct ChunkSender {
    chunks: mpsc::Sender<io::Result<Bytes>>,
    handle: Handle,
    /// Set once a send failed: later sends (the buffer flushed on drop, the error chunk)
    /// fail at once, so a stalled client costs one timeout, not several.
    client_gone: Cell<bool>,
}

impl ChunkSender {
    /// Sends one chunk, waiting at most [`EXPORT_IDLE_TIMEOUT`] for room. Fails with
    /// `BrokenPipe` when the client hung up and `TimedOut` when it stopped reading.
    fn send(&self, chunk: io::Result<Bytes>) -> io::Result<()> {
        if self.client_gone.get() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "the client left or stopped reading",
            ));
        }
        self.handle
            .block_on(self.chunks.send_timeout(chunk, EXPORT_IDLE_TIMEOUT))
            .map_err(|err| {
                self.client_gone.set(true);
                match err {
                    mpsc::error::SendTimeoutError::Closed(_) => {
                        io::Error::new(io::ErrorKind::BrokenPipe, "the client hung up")
                    }
                    mpsc::error::SendTimeoutError::Timeout(_) => io::Error::new(
                        io::ErrorKind::TimedOut,
                        "the client read nothing for the export idle timeout",
                    ),
                }
            })
    }
}

/// Sends what is written to it, as chunks of the response body.
struct ChunkWriter<'a>(&'a ChunkSender);

impl Write for ChunkWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.send(Ok(Bytes::copy_from_slice(buf)))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `POST /v1/datasets/{id}/snapshot`: writes the items of a snapshot into a dataset with
/// no version yet, as version 1, keeping their ids. The tenant, dataset and versions in
/// the file are ignored. The body is at most
/// [`MAX_SNAPSHOT_BYTES`](krusta_core::dataset::MAX_SNAPSHOT_BYTES) and must be declared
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
    // A cheap answer for the common refusals; `import_items` stays the authority.
    let dataset = store
        .get_dataset(&tenant, &dataset_id)
        .await?
        .ok_or_else(|| Error::not_found("dataset", &dataset_id))?;
    if dataset.latest_version.is_some() {
        return Err(ApiError(Error::conflict(format!(
            "dataset `{dataset_id}` already has items: import into an empty dataset"
        ))));
    }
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
    super::require_media_type(headers, SNAPSHOT_CONTENT_TYPE, |mime| {
        mime == SNAPSHOT_CONTENT_TYPE || mime == "application/jsonl"
    })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    /// Once a send failed, the next ones fail at once instead of waiting another
    /// [`EXPORT_IDLE_TIMEOUT`] on a client that stopped reading.
    #[tokio::test]
    async fn a_sender_that_failed_fails_at_once() {
        let (chunks, _unread) = mpsc::channel(1);
        assert!(
            chunks.try_send(Ok(Bytes::new())).is_ok(),
            "the channel is full now"
        );
        let sender = ChunkSender {
            chunks,
            handle: Handle::current(),
            client_gone: Cell::new(true),
        };
        let (kind, waited) = tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let kind = sender.send(Ok(Bytes::new())).err().map(|err| err.kind());
            (kind, start.elapsed())
        })
        .await
        .unwrap_or_else(|err| panic!("the blocking task failed: {err}"));
        assert_eq!(kind, Some(io::ErrorKind::BrokenPipe));
        assert!(waited < Duration::from_secs(1), "waited {waited:?}");
    }
}
