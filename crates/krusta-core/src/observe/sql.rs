//! The steps of `TraceStore::aggregate` (RFC 0013, "Aggregation") and
//! `ScoreStore::score_stats` (RFC 0017, "Score analytics") that every SQL backend shares;
//! the backend writes the SQL, these functions run the passes and read the rows back, so
//! backends rank, cut and order alike (rule 34).
//!
//! A backend answers each [`Pass`] with one query that groups the matching records (spans
//! or scores) by a group key and a bucket index and returns one [`GroupedRow`] per group
//! and bucket:
//!
//! - The group key is the text of a JSON array with one item per dimension: `null` when
//!   the span has no value there, `"s:<text>"` for a string, `"b:true"` or `"b:false"`
//!   for a boolean, and `"n:<number>"` for a number written as an `f64` that reads back
//!   to the same value (so `1` and `1.0` are one group, and `1` and `"1"` are two).
//! - The bucket index is the record's time divided by [`Pass::Buckets`]' `width` (span
//!   `start_ns`, score `created_at` in milliseconds), and `0` in a [`Pass::Top`].
//! - The values are the measures in query order, `NULL` for a measure with no numbers.

use std::future::Future;

use super::eval::by_first_measure;
use super::{AggregateQuery, AggregateResult, AggregateRow, GroupValue};
use crate::error::{Error, ErrorCode, Result};
use crate::feedback::{ScoreAggregateQuery, ScoreSourceKind};
use crate::trace::UnixNanos;

/// One query of an aggregation. Not `#[non_exhaustive]`: a backend that does not know a
/// new pass should fail to build rather than answer it wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pass {
    /// Groups over the whole range, bucket index `0`: the first `fetch` groups ordered by
    /// the first measure, highest first and `NULL` last (`ORDER BY 3 DESC NULLS LAST
    /// LIMIT fetch`). `fetch` is one more than the query's limit, to tell whether more
    /// groups exist. For scores, groups tied on the first measure are then ordered by
    /// each dimension's value, bytewise with `NULL` last, so every backend keeps the same
    /// groups (span ties are left open by RFC 0013).
    Top {
        /// How many groups to return at most.
        fetch: i64,
    },
    /// Only the records of `groups` (group key texts from the first pass), split into
    /// buckets of `width`.
    Buckets {
        /// The bucket width in the unit of the record's time: nanoseconds for spans,
        /// milliseconds for scores.
        width: i64,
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

/// The expression a score store groups the `source` dimension by: `column` when it holds
/// the wire name of a kind this version knows ([`ScoreSourceKind::ALL`]), else `NULL`, so
/// a source written by a newer version groups as `null` (`ScoreStore` contract). The
/// kind names are this crate's constants; `column` must be a trusted column name, never
/// input, since it is pasted into the SQL as is.
///
/// ```
/// use krusta_core::observe::sql::known_score_source_or_null;
///
/// assert_eq!(
///     known_score_source_or_null("source"),
///     "CASE WHEN source IN ('experiment', 'online', 'feedback', 'annotation') \
///      THEN source END"
/// );
/// ```
pub fn known_score_source_or_null(column: &'static str) -> String {
    let names: Vec<String> = ScoreSourceKind::ALL
        .iter()
        .map(|kind| format!("'{}'", kind.as_str()))
        .collect();
    format!(
        "CASE WHEN {column} IN ({}) THEN {column} END",
        names.join(", ")
    )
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
pub async fn aggregate_in_passes<F, Fut>(query: &AggregateQuery, run: F) -> Result<AggregateResult>
where
    F: FnMut(Pass) -> Fut,
    Fut: Future<Output = Result<Vec<GroupedRow>>>,
{
    in_passes(query.limit(), query.bucket_ms(), 1_000_000, run).await
}

/// [`aggregate_in_passes`] for `ScoreStore::score_stats`: the same passes over score
/// records, whose time is `created_at` in milliseconds, so [`Pass::Buckets`]' `width` is
/// `bucket_ms` itself. The answer equals
/// [`aggregate_scores`](crate::feedback::aggregate_scores) over the same records when the
/// backend follows [`Pass`].
///
/// # Errors
///
/// What `run` returns, and `backend` for a group key that does not read back.
pub async fn aggregate_scores_in_passes<F, Fut>(
    query: &ScoreAggregateQuery,
    run: F,
) -> Result<AggregateResult>
where
    F: FnMut(Pass) -> Fut,
    Fut: Future<Output = Result<Vec<GroupedRow>>>,
{
    in_passes(query.limit(), query.bucket_ms(), 1, run).await
}

/// The passes of an aggregation whose record times count `per_ms` units in a
/// millisecond.
async fn in_passes<F, Fut>(
    limit: u32,
    bucket_ms: Option<u64>,
    per_ms: i64,
    mut run: F,
) -> Result<AggregateResult>
where
    F: FnMut(Pass) -> Fut,
    Fut: Future<Output = Result<Vec<GroupedRow>>>,
{
    let top = run(Pass::Top {
        fetch: i64::from(limit) + 1,
    })
    .await?;
    let mut top = decode_rows(top, None)?;
    top.sort_by(|a, b| by_first_measure((&a.1.values, &a.1.group), (&b.1.values, &b.1.group)));
    let keep = usize::try_from(limit).unwrap_or(usize::MAX);
    let truncated = top.len() > keep;
    top.truncate(keep);
    let Some(bucket_ms) = bucket_ms else {
        let rows = top.into_iter().map(|(_, row)| row).collect();
        return Ok(AggregateResult { rows, truncated });
    };
    let too_wide = || Error::invalid_input("bucket_ms is too large");
    let bucket_ms = i64::try_from(bucket_ms).map_err(|err| too_wide().with_source(err))?;
    let width = bucket_ms.checked_mul(per_ms).ok_or_else(too_wide)?;
    let groups: Vec<String> = top.into_iter().map(|(key, _)| key).collect();
    let rows = if groups.is_empty() {
        Vec::new()
    } else {
        run(Pass::Buckets { width, groups }).await?
    };
    let mut rows = decode_rows(rows, Some(bucket_ms))?;
    rows.sort_by(|(_, a), (_, b)| {
        a.bucket_start_ms
            .cmp(&b.bucket_start_ms)
            .then_with(|| by_first_measure((&a.values, &a.group), (&b.values, &b.group)))
    });
    Ok(AggregateResult {
        rows: rows.into_iter().map(|(_, row)| row).collect(),
        truncated,
    })
}

/// Reads the rows of a pass back, each with its key text; `bucket_ms` sets
/// `bucket_start_ms` from the bucket index.
fn decode_rows(
    rows: Vec<GroupedRow>,
    bucket_ms: Option<i64>,
) -> Result<Vec<(String, AggregateRow)>> {
    rows.into_iter()
        .map(|r| {
            let row = AggregateRow {
                bucket_start_ms: bucket_ms.map(|ms| r.bucket.saturating_mul(ms)),
                group: decode_key(&r.key)?,
                values: r.values,
            };
            Ok((r.key, row))
        })
        .collect()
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
