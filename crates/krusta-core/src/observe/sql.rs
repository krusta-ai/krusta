//! The steps of `TraceStore::aggregate` that every SQL backend shares (RFC 0013,
//! "Aggregation"); the backend writes the SQL, these functions run the passes and read
//! the rows back, so backends rank, cut and order alike (rule 34).
//!
//! A backend answers each [`Pass`] with one query that groups the matching spans by a
//! group key and a bucket index and returns one [`GroupedRow`] per group and bucket:
//!
//! - The group key is the text of a JSON array with one item per dimension: `null` when
//!   the span has no value there, `"s:<text>"` for a string, `"b:true"` or `"b:false"`
//!   for a boolean, and `"n:<number>"` for a number written as an `f64` that reads back
//!   to the same value (so `1` and `1.0` are one group, and `1` and `"1"` are two).
//! - The bucket index is `start_ns / width_ns` in a [`Pass::Buckets`] and `0` in a
//!   [`Pass::Top`].
//! - The values are the measures in query order, `NULL` for a measure with no numbers.

use std::cmp::Ordering;
use std::future::Future;

use super::{AggregateQuery, AggregateResult, AggregateRow, GroupValue};
use crate::error::{Error, ErrorCode, Result};
use crate::trace::UnixNanos;

/// One query of an aggregation. Not `#[non_exhaustive]`: a backend that does not know a
/// new pass should fail to build rather than answer it wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pass {
    /// Groups over the whole range, bucket index `0`: the first `fetch` groups ordered by
    /// the first measure, highest first and `NULL` last (`ORDER BY 3 DESC NULLS LAST
    /// LIMIT fetch`). `fetch` is one more than the query's limit, to tell whether more
    /// groups exist.
    Top {
        /// How many groups to return at most.
        fetch: i64,
    },
    /// Only the spans of `groups` (group key texts from the first pass), split into
    /// buckets of `width_ns` nanoseconds.
    Buckets {
        /// The bucket width, in nanoseconds.
        width_ns: i64,
        /// The group keys to keep.
        groups: Vec<String>,
    },
}

/// One row of a [`Pass`], as the backend read it.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupedRow {
    /// The group key text (see the module documentation).
    pub key: String,
    /// The bucket index.
    pub bucket: i64,
    /// One value per measure, in query order.
    pub values: Vec<Option<f64>>,
}

/// The time range of an aggregation as SQL backends store times (`start` included, `end`
/// excluded).
///
/// # Errors
///
/// `internal` for an open range or a time above `i64::MAX`: [`AggregateQuery`] refuses
/// both, so either is a bug.
pub fn time_bounds(query: &AggregateQuery) -> Result<(i64, i64)> {
    let bound = |t: Option<UnixNanos>| {
        let t = t.ok_or_else(|| {
            Error::new(
                ErrorCode::Internal,
                "an aggregation query has an open time range",
            )
        })?;
        i64::try_from(t.0).map_err(|err| {
            Error::new(ErrorCode::Internal, format!("time {t} is above i64::MAX")).with_source(err)
        })
    };
    Ok((bound(query.time().start())?, bound(query.time().end())?))
}

/// Runs an aggregation with the backend's `run`, which answers one [`Pass`]: first the
/// top groups over the whole range, then, when the query has buckets and some group was
/// found, those groups split into buckets. Ranks, cuts and orders the rows as
/// [`aggregate`](super::aggregate) does.
///
/// # Errors
///
/// What `run` returns, `invalid_input` for a bucket too wide to count in nanoseconds,
/// and `backend` for a group key that does not read back.
///
/// ```
/// # let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// # runtime.block_on(async {
/// use krusta_core::observe::sql::{GroupedRow, Pass, aggregate_in_passes};
/// use krusta_core::observe::{AggregateQuery, GroupValue, Measure, TimeRange};
/// use krusta_core::trace::UnixNanos;
///
/// let time = TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(1_000)))?;
/// let query = AggregateQuery::new(time, vec![Measure::Count])?;
/// let result = aggregate_in_passes(&query, |pass| async move {
///     assert_eq!(pass, Pass::Top { fetch: 101 });
///     Ok(vec![GroupedRow { key: r#"["n:1"]"#.to_owned(), bucket: 0, values: vec![Some(2.0)] }])
/// })
/// .await?;
/// assert_eq!(result.rows[0].group, vec![Some(GroupValue::Number(1.into()))]);
/// assert!(!result.truncated);
/// # Ok::<(), krusta_core::Error>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn aggregate_in_passes<F, Fut>(
    query: &AggregateQuery,
    mut run: F,
) -> Result<AggregateResult>
where
    F: FnMut(Pass) -> Fut,
    Fut: Future<Output = Result<Vec<GroupedRow>>>,
{
    let limit = query.limit();
    let mut top = run(Pass::Top {
        fetch: i64::from(limit) + 1,
    })
    .await?;
    top.sort_by(by_first_measure);
    let keep = usize::try_from(limit).unwrap_or(usize::MAX);
    let truncated = top.len() > keep;
    top.truncate(keep);
    let Some(bucket_ms) = query.bucket_ms() else {
        let rows = top
            .into_iter()
            .map(|r| {
                Ok(AggregateRow {
                    bucket_start_ms: None,
                    group: decode_key(&r.key)?,
                    values: r.values,
                })
            })
            .collect::<Result<_>>()?;
        return Ok(AggregateResult { rows, truncated });
    };
    let too_wide = || Error::invalid_input("bucket_ms is too large");
    let bucket_ms = i64::try_from(bucket_ms).map_err(|err| too_wide().with_source(err))?;
    let width_ns = bucket_ms.checked_mul(1_000_000).ok_or_else(too_wide)?;
    let groups: Vec<String> = top.into_iter().map(|r| r.key).collect();
    let mut rows = if groups.is_empty() {
        Vec::new()
    } else {
        run(Pass::Buckets { width_ns, groups }).await?
    };
    rows.sort_by(|a, b| a.bucket.cmp(&b.bucket).then_with(|| by_first_measure(a, b)));
    let rows = rows
        .into_iter()
        .map(|r| {
            Ok(AggregateRow {
                bucket_start_ms: Some(r.bucket.saturating_mul(bucket_ms)),
                group: decode_key(&r.key)?,
                values: r.values,
            })
        })
        .collect::<Result<_>>()?;
    Ok(AggregateResult { rows, truncated })
}

/// Reads a group key back (see the module documentation).
fn decode_key(text: &str) -> Result<Vec<Option<GroupValue>>> {
    // The key is built from stored attributes: one that does not read back is bad data.
    let bad = || {
        Error::new(
            ErrorCode::Backend,
            format!("bad aggregation group key {text}"),
        )
    };
    let parts: Vec<Option<String>> =
        serde_json::from_str(text).map_err(|err| bad().with_source(err))?;
    parts
        .into_iter()
        .map(|part| {
            let Some(part) = part else {
                return Ok(None);
            };
            if let Some(s) = part.strip_prefix("s:") {
                return Ok(Some(GroupValue::String(s.to_owned())));
            }
            if let Some(n) = part.strip_prefix("n:") {
                let f: f64 = n.parse().map_err(|err| bad().with_source(err))?;
                return GroupValue::number(f).map(Some).ok_or_else(bad);
            }
            match part.as_str() {
                "b:true" => Ok(Some(GroupValue::Bool(true))),
                "b:false" => Ok(Some(GroupValue::Bool(false))),
                _ => Err(bad()),
            }
        })
        .collect()
}

/// Highest first measure first, `null` last, then by key text (an order among ties that
/// is not part of the contract).
fn by_first_measure(a: &GroupedRow, b: &GroupedRow) -> Ordering {
    let first = |r: &GroupedRow| r.values.first().copied().flatten();
    match (first(a), first(b)) {
        (Some(x), Some(y)) => y.total_cmp(&x),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
    .then_with(|| a.key.cmp(&b.key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_read_back_by_type() {
        let key = decode_key(r#"["s:n:1", "n:1", "n:-0", "n:1e300", "b:false", null]"#);
        assert_eq!(
            key.ok(),
            Some(vec![
                Some(GroupValue::String("n:1".to_owned())),
                Some(GroupValue::Number(1.into())),
                Some(GroupValue::Number(0.into())),
                GroupValue::number(1e300),
                Some(GroupValue::Bool(false)),
                None,
            ])
        );
        for bad in [
            r#"["x:1"]"#,
            r#"["n:abc"]"#,
            r#"["n:NaN"]"#,
            "{}",
            r#"["b:yes"]"#,
        ] {
            let err = decode_key(bad).err().map(|e| e.code());
            assert_eq!(err, Some(ErrorCode::Backend), "{bad}");
        }
    }
}
