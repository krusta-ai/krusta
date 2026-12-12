//! Cursor pagination, shared by every `list_*` operation.
//!
//! Cursors are opaque to callers. The keyset cursors that SQL backends hand out
//! ([`ThreadCursor`], [`MessageCursor`]) live here so every backend encodes and parses
//! them the same way without depending on another backend.

use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::connector::Thread;
use crate::experiment::Experiment;
use crate::feedback::{AnnotationQueue, QueueEntry, ScoreRecord};
use crate::id::{AnnotationQueueId, ExperimentId, ScoreId};
use crate::time::Timestamp;
use crate::trace::{SpanId, TraceId, UnixNanos};
use crate::{Error, Result};

/// Largest page any backend must return.
pub const MAX_PAGE_SIZE: u32 = 1000;

/// Most bytes of JSON in one page of large records (dataset items and item revisions, each
/// up to 1 MiB, and experiment results, which hold outputs of any size): 8 MiB, half the
/// Rust client's default response cap. A page stops before it would pass this, even with
/// fewer than `limit` items, and answers a `next_cursor`; it always holds at least one
/// item, so a single result larger than the budget makes a page on its own. See
/// [`PageRequest::split_overfetch_sized`].
pub const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;

/// What page to read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PageRequest {
    /// Maximum number of items. Backends clamp it to [`MAX_PAGE_SIZE`].
    pub limit: u32,
    /// Opaque cursor from a previous [`Page::next_cursor`]. `None` reads the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl PageRequest {
    /// First page with up to `limit` items.
    pub const fn first(limit: u32) -> Self {
        Self {
            limit,
            cursor: None,
        }
    }

    /// The limit clamped to `1..=MAX_PAGE_SIZE`.
    pub fn effective_limit(&self) -> usize {
        self.limit.clamp(1, MAX_PAGE_SIZE) as usize
    }

    /// [`effective_limit`](Self::effective_limit) plus one, as a SQL `LIMIT`.
    ///
    /// Fetching one extra row tells whether a next page exists.
    ///
    /// ```
    /// use krusta_core::page::{MAX_PAGE_SIZE, PageRequest};
    ///
    /// assert_eq!(PageRequest::first(10).limit_plus_one(), 11);
    /// assert_eq!(PageRequest::first(0).limit_plus_one(), 2);
    /// assert_eq!(PageRequest::first(u32::MAX).limit_plus_one(), i64::from(MAX_PAGE_SIZE) + 1);
    /// ```
    pub fn limit_plus_one(&self) -> i64 {
        i64::from(self.limit.clamp(1, MAX_PAGE_SIZE)) + 1
    }

    /// Splits `rows` fetched with [`limit_plus_one`](Self::limit_plus_one) into the rows of
    /// this page (at most [`effective_limit`](Self::effective_limit)) and the cursor of the
    /// next page: `cursor_of` applied to the last row kept when an extra row was fetched,
    /// `None` otherwise.
    ///
    /// ```
    /// use krusta_core::page::{MessageCursor, PageRequest};
    ///
    /// let page = PageRequest::first(2);
    /// let (rows, next) = page.split_overfetch(vec![1, 2, 3], |n| MessageCursor(*n).to_string());
    /// assert_eq!((rows, next.as_deref()), (vec![1, 2], Some("2")));
    ///
    /// let (rows, next) = page.split_overfetch(vec![1, 2], |n| MessageCursor(*n).to_string());
    /// assert_eq!((rows, next), (vec![1, 2], None));
    /// ```
    pub fn split_overfetch<T>(
        &self,
        mut rows: Vec<T>,
        cursor_of: impl FnOnce(&T) -> String,
    ) -> (Vec<T>, Option<String>) {
        let limit = self.effective_limit();
        if rows.len() <= limit {
            return (rows, None);
        }
        rows.truncate(limit);
        let next_cursor = rows.last().map(cursor_of);
        (rows, next_cursor)
    }

    /// [`split_overfetch`](Self::split_overfetch) for large records: each row comes with
    /// its size in bytes (its stored JSON), and the page also stops before its rows pass
    /// [`MAX_PAGE_BYTES`]. The first row is always kept, so a page is never empty while
    /// rows remain. When rows are left out, for either reason, the next cursor is
    /// `cursor_of` the last row kept.
    ///
    /// ```
    /// use krusta_core::page::{MAX_PAGE_BYTES, MessageCursor, PageRequest};
    ///
    /// let page = PageRequest::first(10);
    /// let half = MAX_PAGE_BYTES / 2;
    /// let rows = vec![(1, half), (2, half), (3, 1)];
    /// let (rows, next) = page.split_overfetch_sized(rows, |n| MessageCursor(*n).to_string());
    /// assert_eq!((rows, next.as_deref()), (vec![1, 2], Some("2")));
    ///
    /// let (rows, next) = page.split_overfetch_sized(vec![(1, 10)], |n| MessageCursor(*n).to_string());
    /// assert_eq!((rows, next), (vec![1], None));
    /// ```
    pub fn split_overfetch_sized<T>(
        &self,
        rows: Vec<(T, usize)>,
        cursor_of: impl FnOnce(&T) -> String,
    ) -> (Vec<T>, Option<String>) {
        let limit = self.effective_limit();
        let total = rows.len();
        let mut bytes = 0usize;
        let mut kept = Vec::with_capacity(total.min(limit));
        for (row, size) in rows {
            bytes = bytes.saturating_add(size);
            if kept.len() == limit || (!kept.is_empty() && bytes > MAX_PAGE_BYTES) {
                break;
            }
            kept.push(row);
        }
        let next_cursor = if kept.len() < total {
            kept.last().map(cursor_of)
        } else {
            None
        };
        (kept, next_cursor)
    }
}

impl Default for PageRequest {
    fn default() -> Self {
        Self::first(50)
    }
}

/// One page of results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Page<T> {
    /// The items, in the order defined by the operation.
    pub items: Vec<T>,
    /// Cursor for the next page. `None` when this is the last page.
    ///
    /// A store's cursor continues right after the last item of `items`: an item the store
    /// read but left out (a row deleted between two reads) never has the cursor follow
    /// it, unless `items` is empty. Listings that filter pages by caller rely on this so a
    /// cursor only ever follows an item the caller was given (RFC 0006, "Listing pages").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Keyset cursor of `list_threads`: the `created_at` and id of the last thread of a page.
///
/// Threads are listed newest first with the id breaking ties, so the next page holds the
/// threads with `created_at < cursor.created_at`, or the same `created_at` and
/// `id > cursor.id`. Encoded as `<created_at millis>:<id>`; ids may contain `:`, so only
/// the first `:` separates the two parts.
///
/// The id stays a plain string: it is only compared as a keyset bound, and parsing does
/// not validate it, so every cursor a backend accepted before keeps working.
///
/// ```
/// use krusta_core::page::ThreadCursor;
/// use krusta_core::time::Timestamp;
///
/// let cursor: ThreadCursor = "1700000000000:thr_a:b".parse()?;
/// assert_eq!(cursor.created_at, Timestamp(1_700_000_000_000));
/// assert_eq!(cursor.id, "thr_a:b");
/// assert_eq!(cursor.to_string(), "1700000000000:thr_a:b");
///
/// assert!(ThreadCursor::try_from("not a cursor").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadCursor {
    /// Creation time of the last thread of the previous page.
    pub created_at: Timestamp,
    /// Id of the last thread of the previous page.
    pub id: String,
}

impl ThreadCursor {
    /// The cursor that continues after `thread`.
    ///
    /// ```
    /// use krusta_core::connector::Thread;
    /// use krusta_core::id::{ResourceId, ThreadId};
    /// use krusta_core::page::ThreadCursor;
    /// use krusta_core::time::Timestamp;
    ///
    /// let mut thread = Thread::new(ResourceId::try_from("user_1")?);
    /// thread.id = ThreadId::try_from("thr_1")?;
    /// thread.created_at = Timestamp(42);
    /// assert_eq!(ThreadCursor::after(&thread).to_string(), "42:thr_1");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn after(thread: &Thread) -> Self {
        Self {
            created_at: thread.created_at,
            id: thread.id.to_string(),
        }
    }
}

impl TryFrom<&str> for ThreadCursor {
    type Error = Error;

    /// Parses `<created_at millis>:<id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        cursor
            .split_once(':')
            .and_then(|(millis, id)| {
                Some(Self {
                    created_at: Timestamp(millis.parse().ok()?),
                    id: id.to_owned(),
                })
            })
            .ok_or_else(|| Error::invalid_input("invalid cursor"))
    }
}

impl FromStr for ThreadCursor {
    type Err = Error;

    fn from_str(cursor: &str) -> Result<Self> {
        Self::try_from(cursor)
    }
}

impl fmt::Display for ThreadCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.created_at.as_millis(), self.id)
    }
}

/// Keyset cursor of `list_messages`: the position of the last message of a page.
///
/// The next page holds the messages with a greater position. Encoded as the decimal
/// position.
///
/// ```
/// use krusta_core::page::MessageCursor;
///
/// let cursor = MessageCursor::try_from("41")?;
/// assert_eq!(cursor, MessageCursor(41));
/// assert_eq!(cursor.to_string(), "41");
///
/// assert!("forty-one".parse::<MessageCursor>().is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageCursor(pub i64);

impl TryFrom<&str> for MessageCursor {
    type Error = Error;

    /// Parses a decimal position; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        cursor
            .parse()
            .map(Self)
            .map_err(|err| Error::invalid_input("invalid cursor").with_source(err))
    }
}

impl FromStr for MessageCursor {
    type Err = Error;

    fn from_str(cursor: &str) -> Result<Self> {
        Self::try_from(cursor)
    }
}

impl fmt::Display for MessageCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The start time in a trace or span cursor: decimal nanoseconds up to `i64::MAX`, the
/// largest time a store keeps.
fn cursor_start(start: &str) -> Option<UnixNanos> {
    UnixNanos::try_from(start.to_owned())
        .ok()
        .filter(|t| t.0 <= crate::observe::MAX_NANOS)
}

/// Keyset cursor of `TraceStore::query_traces` (RFC 0013): the root start time and id of
/// the last trace of a page.
///
/// Traces are listed newest root first with the trace id breaking ties, so the next page
/// holds the traces with `start < cursor.start`, or the same `start` and
/// `trace_id > cursor.trace_id`. Encoded as `t:<start ns>:<trace id>`; the `t:` prefix
/// tells it apart from a [`SpanCursor`].
///
/// ```
/// use krusta_core::page::TraceCursor;
/// use krusta_core::trace::{TraceId, UnixNanos};
///
/// let cursor = TraceCursor { start: UnixNanos(42), trace_id: TraceId::from_u128(1) };
/// let text = cursor.to_string();
/// assert_eq!(text, "t:42:00000000000000000000000000000001");
/// assert_eq!(TraceCursor::try_from(text.as_str())?, cursor);
/// assert!(TraceCursor::try_from("s:42:00000000000000000000000000000001:0000000000000001").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceCursor {
    /// Root start time of the last trace of the previous page.
    pub start: UnixNanos,
    /// Id of the last trace of the previous page.
    pub trace_id: TraceId,
}

impl TraceCursor {
    /// Whether a trace with this root start and id comes after the cursor in listing
    /// order (newest first, then by id).
    #[must_use]
    pub fn is_before(&self, start: UnixNanos, trace_id: &TraceId) -> bool {
        start < self.start || (start == self.start && *trace_id > self.trace_id)
    }
}

impl TryFrom<&str> for TraceCursor {
    type Error = Error;

    /// Parses `t:<start ns>:<trace id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid trace cursor");
        let rest = cursor.strip_prefix("t:").ok_or_else(invalid)?;
        let (start, trace_id) = rest.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            start: cursor_start(start).ok_or_else(invalid)?,
            trace_id: trace_id.parse().map_err(|_| invalid())?,
        })
    }
}

impl fmt::Display for TraceCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t:{}:{}", self.start, self.trace_id)
    }
}

/// Keyset cursor of `TraceStore::query_spans` (RFC 0013): the start time, trace id and
/// span id of the last span of a page.
///
/// Spans are listed newest first, then by trace id and span id. Encoded as
/// `s:<start ns>:<trace id>:<span id>`.
///
/// ```
/// use krusta_core::page::SpanCursor;
/// use krusta_core::trace::{SpanId, TraceId, UnixNanos};
///
/// let cursor = SpanCursor {
///     start: UnixNanos(7),
///     trace_id: TraceId::from_u128(1),
///     span_id: SpanId::from_u64(2),
/// };
/// assert_eq!(SpanCursor::try_from(cursor.to_string().as_str())?, cursor);
/// assert!(SpanCursor::try_from("t:7:00000000000000000000000000000001").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanCursor {
    /// Start time of the last span of the previous page.
    pub start: UnixNanos,
    /// Trace of the last span of the previous page.
    pub trace_id: TraceId,
    /// Id of the last span of the previous page.
    pub span_id: SpanId,
}

impl SpanCursor {
    /// Whether a span with this start and ids comes after the cursor in listing order.
    #[must_use]
    pub fn is_before(&self, start: UnixNanos, trace_id: &TraceId, span_id: &SpanId) -> bool {
        start < self.start
            || (start == self.start && (trace_id, span_id) > (&self.trace_id, &self.span_id))
    }
}

impl TryFrom<&str> for SpanCursor {
    type Error = Error;

    /// Parses `s:<start ns>:<trace id>:<span id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid span cursor");
        let rest = cursor.strip_prefix("s:").ok_or_else(invalid)?;
        let mut parts = rest.splitn(3, ':');
        let (Some(start), Some(trace_id), Some(span_id)) =
            (parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid());
        };
        Ok(Self {
            start: cursor_start(start).ok_or_else(invalid)?,
            trace_id: trace_id.parse().map_err(|_| invalid())?,
            span_id: span_id.parse().map_err(|_| invalid())?,
        })
    }
}

impl fmt::Display for SpanCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s:{}:{}:{}", self.start, self.trace_id, self.span_id)
    }
}

/// Keyset cursor of [`ScoreStore::list_scores`](crate::connector::ScoreStore::list_scores):
/// the `created_at` and id of the last record of a page. Records are listed newest first,
/// then by id. Encoded as `<created_at millis>:<score id>`.
///
/// ```
/// use krusta_core::page::ScoreCursor;
/// use krusta_core::id::ScoreId;
/// use krusta_core::time::Timestamp;
///
/// let cursor = ScoreCursor { created_at: Timestamp(42), id: ScoreId::try_from("sc_1")? };
/// assert_eq!(cursor.to_string(), "42:sc_1");
/// assert_eq!(ScoreCursor::try_from("42:sc_1")?, cursor);
/// assert!(ScoreCursor::try_from("sc_1").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScoreCursor {
    /// `created_at` of the last record of the previous page.
    pub created_at: Timestamp,
    /// Id of the last record of the previous page.
    pub id: ScoreId,
}

impl ScoreCursor {
    /// The cursor that continues after `record`.
    #[must_use]
    pub fn after(record: &ScoreRecord) -> Self {
        Self {
            created_at: record.created_at,
            id: record.id.clone(),
        }
    }

    /// Whether a record with this `created_at` and id is listed after the cursor (newest
    /// first, then by id), so on the next page. Named like [`TraceCursor::is_before`]:
    /// the record sorts before the cursor in time.
    #[must_use]
    pub fn is_before(&self, created_at: Timestamp, id: &ScoreId) -> bool {
        created_at < self.created_at || (created_at == self.created_at && *id > self.id)
    }
}

impl TryFrom<&str> for ScoreCursor {
    type Error = Error;

    /// Parses `<created_at millis>:<score id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid score cursor");
        let (millis, id) = cursor.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            created_at: Timestamp(millis.parse().map_err(|_| invalid())?),
            id: ScoreId::try_from(id).map_err(|_| invalid())?,
        })
    }
}

impl FromStr for ScoreCursor {
    type Err = Error;

    fn from_str(cursor: &str) -> Result<Self> {
        Self::try_from(cursor)
    }
}

impl fmt::Display for ScoreCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.created_at.as_millis(), self.id)
    }
}

/// Keyset cursor of
/// [`ExperimentStore::list_experiments`](crate::connector::ExperimentStore::list_experiments):
/// the `created_at` and id of the last experiment of a page. Experiments are listed newest
/// first, then by id. Encoded as `<created_at millis>:<experiment id>`.
///
/// ```
/// use krusta_core::page::ExperimentCursor;
/// use krusta_core::id::ExperimentId;
/// use krusta_core::time::Timestamp;
///
/// let cursor = ExperimentCursor { created_at: Timestamp(42), id: ExperimentId::try_from("exp_1")? };
/// assert_eq!(cursor.to_string(), "42:exp_1");
/// assert_eq!(ExperimentCursor::try_from("42:exp_1")?, cursor);
/// assert!(ExperimentCursor::try_from("exp_1").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExperimentCursor {
    /// `created_at` of the last experiment of the previous page.
    pub created_at: Timestamp,
    /// Id of the last experiment of the previous page.
    pub id: ExperimentId,
}

impl ExperimentCursor {
    /// The cursor that continues after `experiment`.
    #[must_use]
    pub fn after(experiment: &Experiment) -> Self {
        Self {
            created_at: experiment.created_at,
            id: experiment.id.clone(),
        }
    }

    /// Whether an experiment with this `created_at` and id is listed after the cursor
    /// (newest first, then by id), so on the next page.
    #[must_use]
    pub fn is_before(&self, created_at: Timestamp, id: &ExperimentId) -> bool {
        created_at < self.created_at || (created_at == self.created_at && *id > self.id)
    }
}

impl TryFrom<&str> for ExperimentCursor {
    type Error = Error;

    /// Parses `<created_at millis>:<experiment id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid experiment cursor");
        let (millis, id) = cursor.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            created_at: Timestamp(millis.parse().map_err(|_| invalid())?),
            id: ExperimentId::try_from(id).map_err(|_| invalid())?,
        })
    }
}

impl fmt::Display for ExperimentCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.created_at.as_millis(), self.id)
    }
}

/// Keyset cursor of [`ScoreStore::list_queues`](crate::connector::ScoreStore::list_queues):
/// the `created_at` and id of the last queue of a page. Queues are listed newest first,
/// then by id. Encoded as `<created_at millis>:<queue id>`.
///
/// ```
/// use krusta_core::page::QueueCursor;
/// use krusta_core::id::AnnotationQueueId;
/// use krusta_core::time::Timestamp;
///
/// let cursor = QueueCursor { created_at: Timestamp(42), id: AnnotationQueueId::try_from("aq_1")? };
/// assert_eq!(cursor.to_string(), "42:aq_1");
/// assert_eq!(QueueCursor::try_from("42:aq_1")?, cursor);
/// assert!(QueueCursor::try_from("aq_1").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueCursor {
    /// `created_at` of the last queue of the previous page.
    pub created_at: Timestamp,
    /// Id of the last queue of the previous page.
    pub id: AnnotationQueueId,
}

impl QueueCursor {
    /// The cursor that continues after `queue`.
    #[must_use]
    pub fn after(queue: &AnnotationQueue) -> Self {
        Self {
            created_at: queue.created_at,
            id: queue.id.clone(),
        }
    }

    /// Whether a queue with this `created_at` and id is listed after the cursor (newest
    /// first, then by id), so on the next page.
    #[must_use]
    pub fn is_before(&self, created_at: Timestamp, id: &AnnotationQueueId) -> bool {
        created_at < self.created_at || (created_at == self.created_at && *id > self.id)
    }
}

impl TryFrom<&str> for QueueCursor {
    type Error = Error;

    /// Parses `<created_at millis>:<queue id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid annotation queue cursor");
        let (millis, id) = cursor.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            created_at: Timestamp(millis.parse().map_err(|_| invalid())?),
            id: AnnotationQueueId::try_from(id).map_err(|_| invalid())?,
        })
    }
}

impl fmt::Display for QueueCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.created_at.as_millis(), self.id)
    }
}

/// Keyset cursor of
/// [`ScoreStore::list_queue_entries`](crate::connector::ScoreStore::list_queue_entries):
/// the `added_at` and trace id of the last entry of a page. Entries are listed oldest
/// first, then by trace id, so a queue is worked in the order traces were added. Encoded
/// as `<added_at millis>:<trace id>`.
///
/// ```
/// use krusta_core::page::EntryCursor;
/// use krusta_core::time::Timestamp;
/// use krusta_core::trace::TraceId;
///
/// let trace = TraceId::try_from("4bf92f3577b34da6a3ce929d0e0e4736")?;
/// let cursor = EntryCursor { added_at: Timestamp(42), trace_id: trace };
/// assert_eq!(cursor.to_string(), "42:4bf92f3577b34da6a3ce929d0e0e4736");
/// assert_eq!(EntryCursor::try_from("42:4bf92f3577b34da6a3ce929d0e0e4736")?, cursor);
/// assert!(EntryCursor::try_from("42").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryCursor {
    /// `added_at` of the last entry of the previous page.
    pub added_at: Timestamp,
    /// Trace id of the last entry of the previous page.
    pub trace_id: TraceId,
}

impl EntryCursor {
    /// The cursor that continues after `entry`.
    #[must_use]
    pub fn after(entry: &QueueEntry) -> Self {
        Self {
            added_at: entry.added_at,
            trace_id: entry.trace_id.clone(),
        }
    }

    /// Whether an entry with this `added_at` and trace id is listed after the cursor
    /// (oldest first, then by trace id), so on the next page.
    #[must_use]
    pub fn is_before(&self, added_at: Timestamp, trace_id: &TraceId) -> bool {
        added_at > self.added_at || (added_at == self.added_at && *trace_id > self.trace_id)
    }
}

impl TryFrom<&str> for EntryCursor {
    type Error = Error;

    /// Parses `<added_at millis>:<trace id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid queue entry cursor");
        let (millis, trace) = cursor.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            added_at: Timestamp(millis.parse().map_err(|_| invalid())?),
            trace_id: TraceId::try_from(trace).map_err(|_| invalid())?,
        })
    }
}

impl fmt::Display for EntryCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.added_at.as_millis(), self.trace_id)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn cursor_times_above_i64_are_refused() {
        let id = "00000000000000000000000000000001";
        assert!(TraceCursor::try_from(format!("t:{}:{id}", i64::MAX).as_str()).is_ok());
        let late = format!("t:{}:{id}", i64::MAX as u64 + 1);
        assert!(TraceCursor::try_from(late.as_str()).is_err());
    }

    #[test]
    fn queue_cursor_lists_newest_first_then_by_id() {
        let id = |s: &str| crate::id::AnnotationQueueId::try_from(s).unwrap();
        let cursor = QueueCursor {
            created_at: Timestamp(10),
            id: id("aq_5"),
        };
        assert!(cursor.is_before(Timestamp(9), &id("aq_1")));
        assert!(cursor.is_before(Timestamp(10), &id("aq_6")));
        assert!(!cursor.is_before(Timestamp(10), &id("aq_5")));
        assert!(!cursor.is_before(Timestamp(10), &id("aq_4")));
        assert!(!cursor.is_before(Timestamp(11), &id("aq_9")));
    }

    #[test]
    fn entry_cursor_lists_oldest_first_then_by_trace() {
        use crate::trace::TraceId;
        let cursor = EntryCursor {
            added_at: Timestamp(10),
            trace_id: TraceId::from_u128(5),
        };
        assert!(cursor.is_before(Timestamp(11), &TraceId::from_u128(1)));
        assert!(cursor.is_before(Timestamp(10), &TraceId::from_u128(6)));
        assert!(!cursor.is_before(Timestamp(10), &TraceId::from_u128(5)));
        assert!(!cursor.is_before(Timestamp(10), &TraceId::from_u128(4)));
        assert!(!cursor.is_before(Timestamp(9), &TraceId::from_u128(9)));
    }

    #[test]
    fn trace_cursor_breaks_ties_by_id() {
        use crate::trace::{TraceId, UnixNanos};
        let cursor = TraceCursor {
            start: UnixNanos(10),
            trace_id: TraceId::from_u128(5),
        };
        assert!(cursor.is_before(UnixNanos(9), &TraceId::from_u128(1)));
        assert!(cursor.is_before(UnixNanos(10), &TraceId::from_u128(6)));
        assert!(!cursor.is_before(UnixNanos(10), &TraceId::from_u128(5)));
        assert!(!cursor.is_before(UnixNanos(10), &TraceId::from_u128(4)));
        assert!(!cursor.is_before(UnixNanos(11), &TraceId::from_u128(9)));
    }

    #[test]
    fn span_cursor_breaks_ties_by_trace_then_span() {
        use crate::trace::{SpanId, TraceId, UnixNanos};
        let cursor = SpanCursor {
            start: UnixNanos(10),
            trace_id: TraceId::from_u128(5),
            span_id: SpanId::from_u64(5),
        };
        let t = TraceId::from_u128;
        let s = SpanId::from_u64;
        assert!(cursor.is_before(UnixNanos(10), &t(5), &s(6)));
        assert!(cursor.is_before(UnixNanos(10), &t(6), &s(1)));
        assert!(!cursor.is_before(UnixNanos(10), &t(5), &s(5)));
        assert!(!cursor.is_before(UnixNanos(10), &t(4), &s(9)));
        assert!(cursor.is_before(UnixNanos(9), &t(1), &s(1)));
    }

    use super::*;
    use crate::ErrorCode;

    #[test]
    fn a_sized_page_keeps_one_oversized_row_and_stops_at_the_limit() {
        let page = PageRequest::first(2);
        let cursor = |n: &i64| MessageCursor(*n).to_string();
        let (rows, next) =
            page.split_overfetch_sized(vec![(1, MAX_PAGE_BYTES + 1), (2, 1)], cursor);
        assert_eq!((rows, next.as_deref()), (vec![1], Some("1")));
        let (rows, next) = page.split_overfetch_sized(vec![(1, 1), (2, 1), (3, 1)], cursor);
        assert_eq!((rows, next.as_deref()), (vec![1, 2], Some("2")));
        let (rows, next) = page.split_overfetch_sized(Vec::<(i64, usize)>::new(), cursor);
        assert_eq!((rows, next), (Vec::new(), None));
    }

    #[test]
    fn an_invalid_message_cursor_keeps_the_parse_error_as_source() {
        let err = MessageCursor::try_from("x").unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let source = std::error::Error::source(&err).expect("the parse error is kept");
        assert!(
            source.downcast_ref::<std::num::ParseIntError>().is_some(),
            "{source:?}"
        );
    }

    #[test]
    fn an_extra_row_gives_a_cursor_from_the_last_kept_row() {
        let page = PageRequest::first(3);
        let (rows, next) = page.split_overfetch(vec!["a", "b", "c", "d"], |row| (*row).to_owned());
        assert_eq!(rows, ["a", "b", "c"]);
        assert_eq!(next.as_deref(), Some("c"));
    }

    #[test]
    fn a_full_page_without_an_extra_row_has_no_cursor() {
        let page = PageRequest::first(3);
        let (rows, next) = page.split_overfetch(vec!["a", "b", "c"], |row| (*row).to_owned());
        assert_eq!(rows, ["a", "b", "c"]);
        assert_eq!(next, None);
        let (rows, next) = page.split_overfetch(Vec::<&str>::new(), |row| (*row).to_owned());
        assert_eq!(rows, Vec::<&str>::new());
        assert_eq!(next, None);
    }

    #[test]
    fn split_overfetch_uses_the_clamped_limit() {
        let page = PageRequest::first(0);
        let (rows, next) = page.split_overfetch(vec![1, 2], ToString::to_string);
        assert_eq!(rows, [1]);
        assert_eq!(next.as_deref(), Some("1"));
    }

    #[test]
    fn thread_cursor_round_trips_ids_with_colons() {
        let cursor = ThreadCursor::try_from("-5:a:b").unwrap();
        assert_eq!(cursor.created_at, Timestamp(-5));
        assert_eq!(cursor.id, "a:b");
        assert_eq!(cursor.to_string(), "-5:a:b");
        assert_eq!(cursor.to_string().parse::<ThreadCursor>().unwrap(), cursor);
    }

    #[test]
    fn thread_cursor_keeps_an_empty_id() {
        let cursor = ThreadCursor::try_from("7:").unwrap();
        assert_eq!(cursor.id, "");
        assert_eq!(cursor.to_string(), "7:");
    }

    #[test]
    fn invalid_thread_cursors_are_invalid_input() {
        for bad in [
            "",
            "nope",
            "x:id",
            ":id",
            "1.5:id",
            "99999999999999999999:id",
        ] {
            let err = ThreadCursor::try_from(bad).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad:?}");
            assert_eq!(err.message(), "invalid cursor", "{bad:?}");
        }
    }

    #[test]
    fn message_cursor_round_trips() {
        for position in [0, 41, -1, i64::MAX] {
            let cursor = MessageCursor(position);
            assert_eq!(
                MessageCursor::try_from(cursor.to_string().as_str()).unwrap(),
                cursor
            );
        }
    }

    #[test]
    fn invalid_message_cursors_are_invalid_input() {
        for bad in ["", "x", "1:2", "1.0", " 1"] {
            let err = MessageCursor::try_from(bad).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad:?}");
            assert_eq!(err.message(), "invalid cursor", "{bad:?}");
        }
    }

    #[test]
    fn limit_plus_one_matches_the_effective_limit() {
        for limit in [0, 1, 50, MAX_PAGE_SIZE, MAX_PAGE_SIZE + 1, u32::MAX] {
            let page = PageRequest::first(limit);
            let expected = i64::try_from(page.effective_limit()).unwrap() + 1;
            assert_eq!(page.limit_plus_one(), expected, "{limit}");
        }
    }
}
