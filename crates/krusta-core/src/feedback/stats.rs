//! Score analytics (RFC 0017, "Score analytics"): RFC 0013's aggregation over score
//! records instead of spans. A [`ScoreAggregateQuery`] picks records with a
//! [`ScoreFilter`] over a `created_at` range, groups them by up to three
//! [`ScoreDimension`]s, measures each group with [`ScoreMeasure`]s, and may split the range
//! into time buckets. The answer is RFC 0013's [`AggregateResult`], with its rules: at
//! most 10 000 rows, groups ranked by the first measure, exact nearest-rank percentiles.
//!
//! ```
//! use krusta_core::feedback::{ScoreAggregateQuery, ScoreDimension, ScoreFilter, ScoreMeasure};
//! use krusta_core::observe::NumericAgg;
//! use krusta_core::time::Timestamp;
//!
//! let mut filter = ScoreFilter::default();
//! filter.from = Some(Timestamp(0));
//! filter.to = Some(Timestamp(86_400_000));
//! let query = ScoreAggregateQuery::new(
//!     filter,
//!     vec![ScoreMeasure::Count, ScoreMeasure::Value { agg: NumericAgg::Avg }],
//! )?
//! .with_group_by(vec![ScoreDimension::Scorer])?
//! .with_bucket_ms(Some(3_600_000))?;
//! assert_eq!(query.limit(), 100);
//!
//! // Without both ends of the range the query would scan every score.
//! assert!(ScoreAggregateQuery::new(ScoreFilter::default(), vec![ScoreMeasure::Count]).is_err());
//! # Ok::<(), krusta_core::Error>(())
//! ```

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{ScoreFilter, ScoreRecord};
use crate::error::{Error, Result};
use crate::observe::{
    AggregateInput, AggregateResult, BoundedVec, Buckets, DEFAULT_AGGREGATE_LIMIT, GroupValue,
    MAX_AGGREGATE_LIMIT, MAX_AGGREGATE_RANGE_NANOS, MAX_AGGREGATE_ROWS, MAX_BUCKET_MS,
    MAX_DIMENSIONS, MAX_MEASURES, MIN_BUCKET_MS, NumericAgg, aggregate_inputs, closed_tagged_enum,
};

/// The longest `created_at` range a score aggregation covers: 400 days, in milliseconds
/// (RFC 0013's limit).
#[expect(
    clippy::cast_possible_wrap,
    reason = "400 days in milliseconds is far below i64::MAX"
)]
pub const MAX_SCORE_AGGREGATE_RANGE_MS: i64 = (MAX_AGGREGATE_RANGE_NANOS / 1_000_000) as i64;

/// A grouping key of a score aggregation. Tagged with `type`; request-only, so an unknown
/// one is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    remote = "Self"
)]
#[non_exhaustive]
pub enum ScoreDimension {
    /// The score's scorer (feedback name, review field).
    Scorer,
    /// The source kind (`experiment`, `online`, `feedback`, `annotation`).
    Source,
    /// The score's label; `null` for scores without one.
    Label,
    /// The author's principal key; `null` for machine scores and anonymous feedback.
    Author,
}

/// A number computed over the scores of a group. Tagged with `type`; request-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    remote = "Self"
)]
#[non_exhaustive]
pub enum ScoreMeasure {
    /// Scores in the group.
    Count,
    /// Over `score.value` (0 to 1); `Percentile { p }` gives p50, p90, p99.
    Value {
        /// How to combine.
        agg: NumericAgg,
    },
}

closed_tagged_enum!(ScoreDimension, ScoreMeasure);

impl ScoreMeasure {
    /// How the measure combines its numbers: [`NumericAgg::Sum`] of ones for
    /// [`ScoreMeasure::Count`], the chosen `agg` of the values otherwise.
    ///
    /// ```
    /// use krusta_core::feedback::ScoreMeasure;
    /// use krusta_core::observe::NumericAgg;
    ///
    /// assert_eq!(ScoreMeasure::Count.agg(), NumericAgg::Sum);
    /// assert_eq!(ScoreMeasure::Value { agg: NumericAgg::Min }.agg(), NumericAgg::Min);
    /// ```
    #[must_use]
    pub const fn agg(&self) -> NumericAgg {
        match self {
            Self::Count => NumericAgg::Sum,
            Self::Value { agg } => *agg,
        }
    }
}

/// The body of `POST /v1/scores/stats`: scores matching `filter`, grouped by `group_by`,
/// measured by `measures`, optionally split into buckets of `bucket_ms` aligned at
/// multiples of it since the Unix epoch (on `created_at`).
///
/// Built with [`ScoreAggregateQuery::new`] and its setters, or read from JSON; both check
/// RFC 0013's limits: `filter.from` and `filter.to` both set, `from` not before the Unix
/// epoch and at most 400 days before `to`,
/// 0 to 3 dimensions, 1 to 10 measures, buckets of 1 second to 31 days, a `limit` of 1 to
/// 1000 groups (default 100), and at most 10 000 rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "ScoreAggregateQueryWire", into = "ScoreAggregateQueryWire")]
pub struct ScoreAggregateQuery {
    filter: ScoreFilter,
    group_by: Vec<ScoreDimension>,
    measures: Vec<ScoreMeasure>,
    bucket_ms: Option<u64>,
    limit: u32,
}

/// Wire form of [`ScoreAggregateQuery`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "ScoreAggregateQuery")]
struct ScoreAggregateQueryWire {
    /// Which scores; `from` and `to` are required, at most 400 days apart.
    filter: ScoreFilter,
    /// 0 to 3 dimensions.
    #[serde(default, skip_serializing_if = "BoundedVec::is_empty")]
    group_by: BoundedVec<ScoreDimension, 0, MAX_DIMENSIONS>,
    /// 1 to 10 measures.
    measures: BoundedVec<ScoreMeasure, 1, MAX_MEASURES>,
    /// Bucket width in milliseconds (1 second to 31 days). Absent: one bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1000, max = 2_678_400_000_u64))]
    bucket_ms: Option<u64>,
    /// Groups returned at most, by the first measure descending (1 to 1000, default 100).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 1000))]
    limit: Option<u32>,
}

impl ScoreAggregateQuery {
    /// An aggregation of the scores matching `filter` (`from` and `to` both set, at most
    /// 400 days apart) with 1 to 10 `measures`, no grouping, one bucket and the default
    /// limit.
    ///
    /// # Errors
    ///
    /// `invalid_input` when a limit is broken.
    pub fn new(filter: ScoreFilter, measures: Vec<ScoreMeasure>) -> Result<Self> {
        Self::check(Self {
            filter,
            group_by: Vec::new(),
            measures,
            bucket_ms: None,
            limit: DEFAULT_AGGREGATE_LIMIT,
        })
    }

    /// Groups by 0 to 3 dimensions.
    ///
    /// # Errors
    ///
    /// `invalid_input` for more than 3, or above 10 000 rows.
    pub fn with_group_by(self, group_by: Vec<ScoreDimension>) -> Result<Self> {
        Self::check(Self { group_by, ..self })
    }

    /// Splits into buckets of `bucket_ms` milliseconds, or one bucket for `None`.
    ///
    /// # Errors
    ///
    /// `invalid_input` outside 1 second to 31 days, or above 10 000 rows.
    pub fn with_bucket_ms(self, bucket_ms: Option<u64>) -> Result<Self> {
        Self::check(Self { bucket_ms, ..self })
    }

    /// Returns at most `limit` groups (1 to 1000), or 100 for `None`.
    ///
    /// # Errors
    ///
    /// `invalid_input` outside 1 to 1000, or above 10 000 rows.
    pub fn with_limit(self, limit: Option<u32>) -> Result<Self> {
        Self::check(Self {
            limit: limit.unwrap_or(DEFAULT_AGGREGATE_LIMIT),
            ..self
        })
    }

    /// Which scores; `from` and `to` are both set.
    #[must_use]
    pub const fn filter(&self) -> &ScoreFilter {
        &self.filter
    }

    /// The dimensions, in order.
    #[must_use]
    pub fn group_by(&self) -> &[ScoreDimension] {
        &self.group_by
    }

    /// The measures, in order.
    #[must_use]
    pub fn measures(&self) -> &[ScoreMeasure] {
        &self.measures
    }

    /// The bucket width in milliseconds, if any.
    #[must_use]
    pub const fn bucket_ms(&self) -> Option<u64> {
        self.bucket_ms
    }

    /// The most groups returned.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.limit
    }

    /// Checks every limit; the one place they are enforced.
    fn check(query: Self) -> Result<Self> {
        query.filter.validate()?;
        let (Some(from), Some(to)) = (query.filter.from, query.filter.to) else {
            return Err(Error::invalid_input(
                "a score aggregation needs both `filter.from` and `filter.to`",
            ));
        };
        // Not before the epoch, like span times: SQL backends then align buckets with a
        // plain division, and `to - from` cannot overflow.
        if from.0 < 0 {
            return Err(Error::invalid_input(
                "a score aggregation starts at or after the Unix epoch (`filter.from` >= 0)",
            ));
        }
        if to.0 - from.0 > MAX_SCORE_AGGREGATE_RANGE_MS {
            return Err(Error::invalid_input(
                "a score aggregation covers at most 400 days",
            ));
        }
        if query.group_by.len() > MAX_DIMENSIONS {
            return Err(Error::invalid_input(format!(
                "a score aggregation groups by at most {MAX_DIMENSIONS} dimensions"
            )));
        }
        if query.measures.is_empty() || query.measures.len() > MAX_MEASURES {
            return Err(Error::invalid_input(format!(
                "a score aggregation has 1 to {MAX_MEASURES} measures"
            )));
        }
        if !(1..=MAX_AGGREGATE_LIMIT).contains(&query.limit) {
            return Err(Error::invalid_input(format!(
                "a score aggregation limit is 1 to {MAX_AGGREGATE_LIMIT}"
            )));
        }
        let buckets = match query.bucket_ms {
            None => 1,
            Some(ms) if (MIN_BUCKET_MS..=MAX_BUCKET_MS).contains(&ms) => {
                bucket_count(from.0, to.0, ms)
            }
            Some(_) => {
                return Err(Error::invalid_input("a bucket is 1 second to 31 days wide"));
            }
        };
        let groups = if query.group_by.is_empty() {
            1
        } else {
            u64::from(query.limit)
        };
        if buckets.saturating_mul(groups) > MAX_AGGREGATE_ROWS {
            return Err(Error::invalid_input(format!(
                "a score aggregation returns at most {MAX_AGGREGATE_ROWS} rows; this one could return {buckets} buckets times {groups} groups"
            )));
        }
        Ok(query)
    }
}

/// Buckets aligned at multiples of `width` (milliseconds) that `[from, to)` touches;
/// `0 <= from < to` is checked before.
fn bucket_count(from: i64, to: i64, width: u64) -> u64 {
    let width = i64::try_from(width).unwrap_or(i64::MAX);
    let first = from / width;
    let last = (to - 1) / width;
    u64::try_from(last - first + 1).unwrap_or(u64::MAX)
}

impl TryFrom<ScoreAggregateQueryWire> for ScoreAggregateQuery {
    type Error = Error;
    fn try_from(wire: ScoreAggregateQueryWire) -> Result<Self> {
        Self::check(Self {
            filter: wire.filter,
            group_by: wire.group_by.into_vec(),
            measures: wire.measures.into_vec(),
            bucket_ms: wire.bucket_ms,
            limit: wire.limit.unwrap_or(DEFAULT_AGGREGATE_LIMIT),
        })
    }
}

impl From<ScoreAggregateQuery> for ScoreAggregateQueryWire {
    fn from(query: ScoreAggregateQuery) -> Self {
        Self {
            filter: query.filter,
            group_by: BoundedVec::from_vec(query.group_by),
            measures: BoundedVec::from_vec(query.measures),
            bucket_ms: query.bucket_ms,
            limit: Some(query.limit),
        }
    }
}

/// The value of `dimension` for `record`, `None` when the record has none.
fn dimension_value(dimension: ScoreDimension, record: &ScoreRecord) -> Option<GroupValue> {
    let text = match dimension {
        ScoreDimension::Scorer => record.score.scorer.as_str().to_owned(),
        ScoreDimension::Source => record.source.kind()?.as_str().to_owned(),
        ScoreDimension::Label => record.score.label.clone()?,
        ScoreDimension::Author => record.author.as_ref()?.as_str().to_owned(),
    };
    Some(GroupValue::String(text))
}

/// The number `measure` reads from `record`.
fn measure_input(measure: ScoreMeasure, record: &ScoreRecord) -> f64 {
    match measure {
        ScoreMeasure::Count => 1.0,
        ScoreMeasure::Value { .. } => record.score.value.get(),
    }
}

/// Aggregates score records as `ScoreStore::score_stats` defines it: the records that
/// match `query.filter()`, grouped by `query.group_by()`, the top `query.limit()` groups
/// by the first measure (highest first, ties by group values, bytewise), split into
/// buckets of `bucket_ms` on `created_at`. The reference every backend must agree with;
/// the caller keeps records to its tenant.
///
/// ```
/// use krusta_core::feedback::{
///     FeedbackRequest, FeedbackValue, ScoreAggregateQuery, ScoreDimension, ScoreFilter,
///     ScoreMeasure, ScoreRecord, ScoreSource, ScoreTarget, aggregate_scores,
/// };
/// use krusta_core::id::{RunId, ScorerName, TenantId};
/// use krusta_core::observe::{GroupValue, NumericAgg};
/// use krusta_core::time::Timestamp;
///
/// let record = |name: &str, up: bool| -> krusta_core::Result<ScoreRecord> {
///     let run = RunId::try_from("run_1")?;
///     let request = FeedbackRequest::new(ScorerName::try_from(name)?, FeedbackValue::Boolean { value: up })
///         .with_run(run.clone());
///     let (score, _) = request.score()?;
///     ScoreRecord::new(TenantId::local(), ScoreTarget::Run { run_id: run }, ScoreSource::Feedback, score, None, Timestamp(1_000))
/// };
/// let records = [record("thumbs", true)?, record("thumbs", false)?, record("stars", true)?];
/// let mut filter = ScoreFilter::default();
/// filter.from = Some(Timestamp(0));
/// filter.to = Some(Timestamp(86_400_000));
/// let query = ScoreAggregateQuery::new(filter, vec![ScoreMeasure::Count, ScoreMeasure::Value { agg: NumericAgg::Avg }])?
///     .with_group_by(vec![ScoreDimension::Scorer])?;
///
/// let result = aggregate_scores(&records, &query);
/// assert_eq!(result.rows[0].group, vec![Some(GroupValue::String("thumbs".into()))]);
/// assert_eq!(result.rows[0].values, vec![Some(2.0), Some(0.5)]);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[must_use]
pub fn aggregate_scores<'a>(
    records: impl IntoIterator<Item = &'a ScoreRecord>,
    query: &ScoreAggregateQuery,
) -> AggregateResult {
    let inputs = records
        .into_iter()
        .filter(|record| query.filter().matches(record))
        .filter_map(|record| {
            Some(AggregateInput {
                group: query
                    .group_by()
                    .iter()
                    .map(|d| dimension_value(*d, record))
                    .collect(),
                // Not negative: `filter.from` is at or after the epoch.
                time: u64::try_from(record.created_at.0).ok()?,
                values: query
                    .measures()
                    .iter()
                    .map(|m| Some(measure_input(*m, record)))
                    .collect(),
            })
        });
    let aggs: Vec<NumericAgg> = query.measures().iter().map(ScoreMeasure::agg).collect();
    let buckets = query.bucket_ms().map(|ms| Buckets { width: ms, ms });
    aggregate_inputs(inputs, &aggs, query.limit(), buckets)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::time::Timestamp;

    const DAY_MS: i64 = 86_400_000;

    fn day() -> ScoreFilter {
        ScoreFilter {
            from: Some(Timestamp(0)),
            to: Some(Timestamp(DAY_MS)),
            ..ScoreFilter::default()
        }
    }

    #[test]
    fn a_query_needs_a_bounded_range() {
        assert!(ScoreAggregateQuery::new(day(), vec![ScoreMeasure::Count]).is_ok());
        let mut open = day();
        open.to = None;
        assert!(ScoreAggregateQuery::new(open, vec![ScoreMeasure::Count]).is_err());
        let mut long = day();
        long.to = Some(Timestamp(MAX_SCORE_AGGREGATE_RANGE_MS + 1));
        assert!(ScoreAggregateQuery::new(long, vec![ScoreMeasure::Count]).is_err());
        let mut early = day();
        early.from = Some(Timestamp(-1));
        assert!(ScoreAggregateQuery::new(early, vec![ScoreMeasure::Count]).is_err());
        let mut extreme = day();
        extreme.from = Some(Timestamp(i64::MIN));
        extreme.to = Some(Timestamp(i64::MAX));
        assert!(ScoreAggregateQuery::new(extreme, vec![ScoreMeasure::Count]).is_err());
        let mut late = day();
        late.from = Some(Timestamp(0));
        late.to = Some(Timestamp(i64::MAX));
        assert!(ScoreAggregateQuery::new(late, vec![ScoreMeasure::Count]).is_err());
        let mut reversed = day();
        reversed.from = Some(Timestamp(DAY_MS));
        assert!(ScoreAggregateQuery::new(reversed, vec![ScoreMeasure::Count]).is_err());
    }

    #[test]
    fn a_query_keeps_rfc_0013s_limits() {
        let query = || ScoreAggregateQuery::new(day(), vec![ScoreMeasure::Count]).unwrap();
        assert!(ScoreAggregateQuery::new(day(), Vec::new()).is_err());
        assert!(
            ScoreAggregateQuery::new(day(), vec![ScoreMeasure::Count; MAX_MEASURES + 1]).is_err()
        );
        assert!(
            query()
                .with_group_by(vec![ScoreDimension::Scorer; MAX_DIMENSIONS + 1])
                .is_err()
        );
        assert!(query().with_limit(Some(0)).is_err());
        assert!(query().with_limit(Some(MAX_AGGREGATE_LIMIT + 1)).is_err());
        assert!(query().with_bucket_ms(Some(999)).is_err());
        assert!(query().with_bucket_ms(Some(MAX_BUCKET_MS + 1)).is_err());
        // 24 hourly buckets times 1000 groups is more than 10 000 rows.
        let hourly = query()
            .with_group_by(vec![ScoreDimension::Scorer])
            .unwrap()
            .with_bucket_ms(Some(3_600_000))
            .unwrap();
        assert!(hourly.clone().with_limit(Some(1000)).is_err());
        assert!(hourly.with_limit(Some(400)).is_ok());
    }

    #[test]
    fn buckets_count_partial_ones_at_both_ends() {
        assert_eq!(bucket_count(0, DAY_MS, 3_600_000), 24);
        assert_eq!(bucket_count(1, DAY_MS + 1, 3_600_000), 25);
    }

    #[test]
    fn the_wire_form_is_checked_and_closed() {
        let body = json!({
            "filter": {"from": 0, "to": DAY_MS, "source": "feedback"},
            "group_by": [{"type": "scorer"}, {"type": "label"}],
            "measures": [{"type": "count"}, {"type": "value", "agg": {"type": "percentile", "p": 90}}],
            "bucket_ms": 3_600_000,
            "limit": 10
        });
        let query: ScoreAggregateQuery = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(query.limit(), 10);
        assert_eq!(serde_json::to_value(&query).unwrap(), body);
        for bad in [
            json!({"filter": {"from": 0}, "measures": [{"type": "count"}]}),
            json!({"filter": {"from": 0, "to": 1}, "measures": []}),
            json!({"filter": {"from": 0, "to": 1}, "measures": [{"type": "count", "agg": 1}]}),
            json!({"filter": {"from": 0, "to": 1}, "measures": [{"type": "count"}], "group_by": [{"type": "model"}]}),
            json!({"filter": {"from": 0, "to": 1}, "measures": [{"type": "count"}], "extra": 1}),
            json!({"filter": {"from": 0, "to": 1, "scorer_nme": "x"}, "measures": [{"type": "count"}]}),
            json!({"filter": {"from": -1, "to": 1}, "measures": [{"type": "count"}]}),
            json!({"filter": {"from": 0, "to": i64::MAX}, "measures": [{"type": "count"}]}),
        ] {
            assert!(
                serde_json::from_value::<ScoreAggregateQuery>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }
}
