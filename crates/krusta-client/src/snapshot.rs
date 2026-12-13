//! Dataset snapshots (`GET` and `POST /v1/datasets/{dataset_id}/snapshot`, RFC 0017): one
//! dataset version as JSON Lines, the [`SnapshotHeader`] first, then one [`DatasetItem`]
//! per line ([`krusta_core::dataset::Snapshot`] is the format).
//!
//! A snapshot can be far larger than [`DEFAULT_MAX_RESPONSE_BYTES`](crate::DEFAULT_MAX_RESPONSE_BYTES),
//! so an export is read a line at a time ([`SnapshotStream`]), each line capped at
//! [`MAX_ITEM_BYTES`] and each read limited by the stream idle timeout.

use std::pin::Pin;
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::{BoxStream, Stream};
use krusta_core::dataset::{
    DatasetItem, DatasetVersion, ItemWriteResult, MAX_ITEM_BYTES, MAX_ITEMS, MAX_SNAPSHOT_BYTES,
    SNAPSHOT_FORMAT_VERSION, SnapshotHeader,
};
use krusta_core::id::DatasetId;
use krusta_core::{Error, ErrorCode, Result};
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{Method, Response};

use crate::{Client, network_error};

/// Media type of a snapshot (JSON Lines).
const SNAPSHOT_CONTENT_TYPE: &str = "application/x-ndjson";

/// Longest line of a snapshot, without its line break: an item is at most
/// [`MAX_ITEM_BYTES`], and the header (a dataset record of at most 256 KiB and a few
/// fields) is shorter.
const MAX_LINE_BYTES: usize = MAX_ITEM_BYTES;

impl Client {
    /// `GET /v1/datasets/{dataset_id}/snapshot`: the dataset at `version` (the latest when
    /// `None`) as a stream of its items, after its [`SnapshotHeader`].
    ///
    /// The call returns once the header is read. Waiting for the headers, then each read
    /// of the body, is limited by [`Client::with_stream_idle_timeout`]; the whole export
    /// has no total limit. A line longer than [`MAX_ITEM_BYTES`], a line that is not an
    /// item, or a body that ends before the header's `item_count` items (the server cut
    /// the export) ends the stream with a `backend` error.
    ///
    /// ```no_run
    /// use futures_util::StreamExt;
    /// use krusta_client::Client;
    /// use krusta_core::id::DatasetId;
    ///
    /// # async fn run() -> krusta_core::Result<()> {
    /// let client = Client::new("http://localhost:4111")?;
    /// let dataset = DatasetId::try_from("ds_1")?;
    /// let mut snapshot = client.export_dataset_snapshot(&dataset, None).await?;
    /// println!("{} items", snapshot.header().item_count);
    /// while let Some(item) = snapshot.next().await {
    ///     println!("{}", item?.id);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn export_dataset_snapshot(
        &self,
        id: &DatasetId,
        version: Option<DatasetVersion>,
    ) -> Result<SnapshotStream> {
        let mut builder = self
            .untimed_request(Method::GET, &format!("/v1/datasets/{id}/snapshot"))
            .header(ACCEPT, SNAPSHOT_CONTENT_TYPE);
        if let Some(version) = version {
            builder = builder.query(&[("version", version.get())]);
        }
        let response = self.send_stream(builder).await?;
        let mut lines = Lines::new(response, self.stream_idle_timeout());
        let header = read_header(&mut lines).await?;
        let items = items(lines, header.item_count);
        Ok(SnapshotStream {
            header,
            items: Mutex::new(items),
        })
    }

    /// `POST /v1/datasets/{dataset_id}/snapshot`: imports `snapshot` (JSON Lines, as
    /// [`Client::export_dataset_snapshot`] reads or
    /// [`Snapshot::write`](krusta_core::dataset::Snapshot::write) writes it) into a dataset
    /// with no version yet, as its version 1, and returns it.
    ///
    /// Fails with `invalid_input`, before sending, when `snapshot` is larger than
    /// [`MAX_SNAPSHOT_BYTES`]; the server answers `conflict` when the dataset already has
    /// a version. A large upload may need a longer [`Client::with_request_timeout`].
    pub async fn import_dataset_snapshot(
        &self,
        id: &DatasetId,
        snapshot: Vec<u8>,
    ) -> Result<DatasetVersion> {
        if snapshot.len() > MAX_SNAPSHOT_BYTES {
            return Err(Error::invalid_input(format!(
                "a snapshot is at most {MAX_SNAPSHOT_BYTES} bytes, this one is {}",
                snapshot.len()
            )));
        }
        let builder = self
            .request(Method::POST, &format!("/v1/datasets/{id}/snapshot"))
            .header(CONTENT_TYPE, SNAPSHOT_CONTENT_TYPE)
            .body(snapshot);
        let result: ItemWriteResult = self.json(self.send(builder).await?).await?;
        Ok(result.version)
    }
}

/// The items of an exported dataset snapshot, as a [`Stream`] in item id order, after its
/// [`header`](Self::header). Built by [`Client::export_dataset_snapshot`].
///
/// The stream yields each item, then ends; or it yields one error and ends. Dropping it
/// closes the connection, which stops the export on the server.
pub struct SnapshotStream {
    header: SnapshotHeader,
    // Never locked (`get_mut` only): it makes the stream `Sync`.
    items: Mutex<BoxStream<'static, Result<DatasetItem>>>,
}

impl SnapshotStream {
    /// The first line of the snapshot: the dataset, the version and how many items follow.
    pub const fn header(&self) -> &SnapshotHeader {
        &self.header
    }
}

impl std::fmt::Debug for SnapshotStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotStream")
            .field("dataset", &self.header.dataset.id)
            .field("version", &self.header.version)
            .field("item_count", &self.header.item_count)
            .finish_non_exhaustive()
    }
}

impl Stream for SnapshotStream {
    type Item = Result<DatasetItem>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .items
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .poll_next_unpin(cx)
    }
}

/// An error in what the server sent (`backend`, rule 31).
fn bad_snapshot(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::Backend, message)
}

/// Reads and checks the header line.
async fn read_header(lines: &mut Lines) -> Result<SnapshotHeader> {
    let line = lines
        .next()
        .await?
        .filter(|line| !line.is_empty())
        .ok_or_else(|| bad_snapshot("the server sent a snapshot without a header"))?;
    let header: SnapshotHeader = serde_json::from_slice(&line).map_err(|err| {
        bad_snapshot("the server sent a snapshot header that does not parse").with_source(err)
    })?;
    if header.format_version == 0 || header.format_version > SNAPSHOT_FORMAT_VERSION {
        return Err(bad_snapshot(format!(
            "the server sent snapshot format version {}; this client reads up to \
             {SNAPSHOT_FORMAT_VERSION}",
            header.format_version
        )));
    }
    if header.item_count > MAX_ITEMS {
        return Err(bad_snapshot(format!(
            "the server announced {} items; a snapshot holds at most {MAX_ITEMS}",
            header.item_count
        )));
    }
    Ok(header)
}

/// What the item stream has read so far.
struct Items {
    lines: Lines,
    expected: u64,
    read: u64,
    /// A blank line was read: only blank lines may follow (a trailing one is allowed).
    blank: bool,
}

/// The items after the header: exactly `expected` of them, then the end of the body.
fn items(lines: Lines, expected: u64) -> BoxStream<'static, Result<DatasetItem>> {
    let state = Some(Items {
        lines,
        expected,
        read: 0,
        blank: false,
    });
    futures_util::stream::unfold(state, |state| async move {
        let mut state = state?;
        match next_item(&mut state).await {
            Ok(Some(item)) => Some((Ok(item), Some(state))),
            Ok(None) => None,
            Err(err) => Some((Err(err), None)),
        }
    })
    .boxed()
}

/// The next item, `None` at a complete end of the body.
async fn next_item(state: &mut Items) -> Result<Option<DatasetItem>> {
    loop {
        let Some(line) = state.lines.next().await? else {
            if state.read == state.expected {
                return Ok(None);
            }
            return Err(bad_snapshot(format!(
                "the snapshot ended after {} of its {} items",
                state.read, state.expected
            )));
        };
        if line.is_empty() {
            state.blank = true;
            continue;
        }
        if state.blank {
            return Err(bad_snapshot("the snapshot has a blank line between items"));
        }
        if state.read == state.expected {
            return Err(bad_snapshot(format!(
                "the snapshot has more than the {} items its header announces",
                state.expected
            )));
        }
        let item: DatasetItem = serde_json::from_slice(&line).map_err(|err| {
            bad_snapshot(format!("snapshot item {} does not parse", state.read + 1))
                .with_source(err)
        })?;
        state.read += 1;
        return Ok(Some(item));
    }
}

/// The lines of a response body, each at most [`MAX_LINE_BYTES`] without its line break
/// (`\n` or `\r\n`), with every read limited by an idle timeout.
struct Lines {
    response: Response,
    idle: Duration,
    buf: Vec<u8>,
    /// Bytes at the start of `buf` already searched for a line break.
    searched: usize,
    ended: bool,
}

impl Lines {
    const fn new(response: Response, idle: Duration) -> Self {
        Self {
            response,
            idle,
            buf: Vec::new(),
            searched: 0,
            ended: false,
        }
    }

    /// The next line, `None` at the end of the body.
    async fn next(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            if let Some(at) = self.buf[self.searched..].iter().position(|b| *b == b'\n') {
                let end = self.searched + at;
                let mut line: Vec<u8> = self.buf.drain(..=end).collect();
                self.searched = 0;
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return checked(line).map(Some);
            }
            self.searched = self.buf.len();
            // A line break and a carriage return may still follow the longest line.
            if self.buf.len() > MAX_LINE_BYTES + 1 {
                return Err(too_long());
            }
            if self.ended {
                if self.buf.is_empty() {
                    return Ok(None);
                }
                self.searched = 0;
                return checked(std::mem::take(&mut self.buf)).map(Some);
            }
            match tokio::time::timeout(self.idle, self.response.chunk()).await {
                Ok(Ok(Some(bytes))) => self.buf.extend_from_slice(&bytes),
                Ok(Ok(None)) => self.ended = true,
                Ok(Err(err)) => return Err(network_error(err)),
                Err(elapsed) => {
                    return Err(Error::timeout(format!(
                        "the snapshot export sent nothing for {:?}",
                        self.idle
                    ))
                    .with_source(elapsed));
                }
            }
        }
    }
}

/// `line`, unless it is longer than [`MAX_LINE_BYTES`].
fn checked(line: Vec<u8>) -> Result<Vec<u8>> {
    if line.len() > MAX_LINE_BYTES {
        return Err(too_long());
    }
    Ok(line)
}

fn too_long() -> Error {
    bad_snapshot(format!(
        "the server sent a snapshot line longer than {MAX_LINE_BYTES} bytes"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_line_is_refused() {
        assert!(checked(vec![b'x'; MAX_LINE_BYTES]).is_ok());
        let err = checked(vec![b'x'; MAX_LINE_BYTES + 1]).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }
}
