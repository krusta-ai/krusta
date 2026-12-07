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
use crate::time::Timestamp;
use crate::{Error, Result};

/// Largest page any backend must return.
pub const MAX_PAGE_SIZE: u32 = 1000;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorCode;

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
