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
    /// has no total limit. The server answers `not_found` for a missing dataset and
    /// `invalid_input` for a dataset with no version yet or a version above the latest.
    /// A missing header, an unknown format version or an `item_count` over
    /// [`MAX_ITEMS`] fails the call with `backend`. In the stream, a line longer than
    /// [`MAX_ITEM_BYTES`], a line that is not an item, a blank line between items, more
    /// items than the header announces, or a body that ends before them (the server cut
    /// the export) ends it with a `backend` error.
    ///
    /// Items are parsed into [`DatasetItem`]s, so fields this client does not know (added
    /// by a newer server) are not kept; back up with a client as new as the server.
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
    /// ```no_run
    /// use futures_util::TryStreamExt;
    /// use krusta_client::Client;
    /// use krusta_core::dataset::Snapshot;
    /// use krusta_core::id::DatasetId;
    ///
    /// # async fn run() -> krusta_core::Result<()> {
    /// // Copies a dataset from one server to an empty dataset on another.
    /// let (from, to) = (Client::new("http://a:4111")?, Client::new("http://b:4111")?);
    /// let snapshot = from.export_dataset_snapshot(&DatasetId::try_from("ds_1")?, None).await?;
    /// let header = snapshot.header().clone();
    /// let items: Vec<_> = snapshot.try_collect().await?;
    /// let mut body = Vec::new();
    /// Snapshot::write(&header, items, &mut body)?;
    /// to.import_dataset_snapshot(&DatasetId::try_from("ds_2")?, body).await?;
    /// # Ok(())
    /// # }
    /// ```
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

/// The items of an exported dataset snapshot, as a [`Stream`] (the server sends them in
/// item id order), after its [`header`](Self::header). Built by
/// [`Client::export_dataset_snapshot`].
///
/// The stream yields each item, then ends; or it yields one error and ends. Dropping it
/// closes the connection, which stops the export on the server.
#[must_use = "a snapshot stream does nothing unless polled"]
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
    /// Blank lines read: only blank lines may follow one (trailing ones are allowed), and
    /// at most [`MAX_LINE_BYTES`] of them, so a body of endless line breaks ends.
    blank: usize,
}

/// The items after the header: exactly `expected` of them, then the end of the body.
fn items(lines: Lines, expected: u64) -> BoxStream<'static, Result<DatasetItem>> {
    let state = Some(Items {
        lines,
        expected,
        read: 0,
        blank: 0,
    });
    futures_util::stream::unfold(state, |state| async move {
        let mut state = state?;
        match next_item(&mut state).await {
            Ok(Some(item)) => Some((Ok(item), Some(state))),
            Ok(None) => None,
            Err(err) => Some((Err(err), None)),
        }
    })
    .fuse()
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
            state.blank += 1;
            if state.blank > MAX_LINE_BYTES {
                return Err(bad_snapshot("the snapshot ends with too many blank lines"));
            }
            continue;
        }
        if state.blank > 0 {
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
    splitter: LineSplitter,
    ended: bool,
}

impl Lines {
    const fn new(response: Response, idle: Duration) -> Self {
        Self {
            response,
            idle,
            splitter: LineSplitter::new(),
            ended: false,
        }
    }

    /// The next line, `None` at the end of the body.
    async fn next(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            if let Some(line) = self.splitter.next_line()? {
                return Ok(Some(line));
            }
            if self.ended {
                return self.splitter.finish();
            }
            match tokio::time::timeout(self.idle, self.response.chunk()).await {
                Ok(Ok(Some(bytes))) => self.splitter.push(&bytes),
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

/// Splits bytes, fed in chunks of any size, into lines of at most [`MAX_LINE_BYTES`]
/// without their line break. Linear in the bytes fed: lines are taken by offset, and the
/// buffer is compacted once per chunk. A line over the cap fails as soon as it is longer
/// than the cap, so the buffer never holds more than the cap and one chunk.
struct LineSplitter {
    buf: Vec<u8>,
    /// Where the next line starts in `buf`.
    start: usize,
    /// Bytes of `buf` already searched for a line break.
    searched: usize,
}

impl LineSplitter {
    const fn new() -> Self {
        Self {
            buf: Vec::new(),
            start: 0,
            searched: 0,
        }
    }

    /// Adds a chunk of the body.
    fn push(&mut self, bytes: &[u8]) {
        if self.start > 0 {
            self.buf.drain(..self.start);
            self.searched -= self.start;
            self.start = 0;
        }
        self.buf.extend_from_slice(bytes);
    }

    /// The next complete line, `None` until a line break arrives.
    fn next_line(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(at) = self.buf[self.searched..].iter().position(|b| *b == b'\n') else {
            self.searched = self.buf.len();
            // A carriage return may still come before the line break.
            if self.buf.len() - self.start > MAX_LINE_BYTES + 1 {
                return Err(too_long());
            }
            return Ok(None);
        };
        let end = self.searched + at;
        let mut line = &self.buf[self.start..end];
        if let Some(text) = line.strip_suffix(b"\r") {
            line = text;
        }
        let line = checked(line)?;
        self.start = end + 1;
        self.searched = self.start;
        Ok(Some(line))
    }

    /// The last line, when the body ends without a line break after it.
    fn finish(&mut self) -> Result<Option<Vec<u8>>> {
        let rest = &self.buf[self.start..];
        let line = if rest.is_empty() {
            None
        } else {
            Some(checked(rest)?)
        };
        self.buf.clear();
        (self.start, self.searched) = (0, 0);
        Ok(line)
    }
}

/// A copy of `line`, unless it is longer than [`MAX_LINE_BYTES`].
fn checked(line: &[u8]) -> Result<Vec<u8>> {
    if line.len() > MAX_LINE_BYTES {
        return Err(too_long());
    }
    Ok(line.to_vec())
}

/// The error of a line over [`MAX_LINE_BYTES`].
fn too_long() -> Error {
    bad_snapshot(format!(
        "the server sent a snapshot line longer than {MAX_LINE_BYTES} bytes"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every line of `input` fed in chunks of `size` bytes.
    fn split(input: &[u8], size: usize) -> Result<Vec<Vec<u8>>> {
        let mut splitter = LineSplitter::new();
        let mut lines = Vec::new();
        for chunk in input.chunks(size) {
            splitter.push(chunk);
            while let Some(line) = splitter.next_line()? {
                lines.push(line);
            }
        }
        lines.extend(splitter.finish()?);
        Ok(lines)
    }

    #[test]
    fn lines_split_at_any_chunk_boundary() {
        let input = b"one\r\ntwo\n\nthree";
        let expected: Vec<Vec<u8>> = vec![
            b"one".to_vec(),
            b"two".to_vec(),
            Vec::new(),
            b"three".to_vec(),
        ];
        for size in 1..=input.len() {
            assert_eq!(split(input, size).unwrap(), expected, "chunks of {size}");
        }
        assert_eq!(split(b"last\n", 2).unwrap(), vec![b"last".to_vec()]);
        assert_eq!(split(b"", 1).unwrap(), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn a_line_at_the_cap_passes_and_one_over_fails() {
        let mut line = vec![b'x'; MAX_LINE_BYTES];
        line.extend_from_slice(b"\r\n");
        assert_eq!(split(&line, 64 * 1024).unwrap()[0].len(), MAX_LINE_BYTES);
        let over = vec![b'x'; MAX_LINE_BYTES + 1];
        let err = split(&over, 64 * 1024).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }

    #[test]
    fn a_carriage_return_at_the_cap_waits_for_its_line_break() {
        let mut splitter = LineSplitter::new();
        let mut line = vec![b'x'; MAX_LINE_BYTES];
        line.push(b'\r');
        splitter.push(&line);
        assert_eq!(splitter.next_line().unwrap(), None);
        splitter.push(b"\n");
        assert_eq!(splitter.next_line().unwrap().unwrap().len(), MAX_LINE_BYTES);
    }

    #[test]
    fn a_line_over_the_cap_fails_before_it_ends() {
        // Fed in small pieces with no line break: the splitter fails once the line is
        // past the cap, without waiting for the rest.
        let mut splitter = LineSplitter::new();
        let piece = [b'x'; 4096];
        let mut fed = 0;
        let err = loop {
            splitter.push(&piece);
            fed += piece.len();
            if let Err(err) = splitter.next_line() {
                break err;
            }
            assert!(
                fed <= MAX_LINE_BYTES + 1,
                "still buffering after {fed} bytes"
            );
        };
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(splitter.buf.len() <= MAX_LINE_BYTES + 1 + piece.len());
    }
}
