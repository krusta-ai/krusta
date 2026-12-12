//! `ScoreStore::score_stats` in SQL (RFC 0017, "Score analytics"): the query shape of
//! `TraceStore::aggregate` over `krusta_scores`, run through the shared passes of
//! [`aggregate_scores_in_passes`].
//!
//! ```text
//! WITH b0 AS (SELECT json_array('s:' || <dimension>, ...) AS g, <bucket> AS k,
//!                    <m0>, ..., <dimension> AS d0, ...
//!             FROM krusta_scores WHERE <tenant, filter>), ...
//! ```
//!
//! The scorer, source and author are columns; the label and the value are read from the
//! stored record. `d0`, `d1`, ... order groups tied on the first measure, bytewise.

use std::borrow::Cow;

use krusta_core::feedback::{ScoreAggregateQuery, ScoreDimension, ScoreMeasure};
use krusta_core::id::TenantId;
use krusta_core::observe::sql::{Pass, aggregate_scores_in_passes, known_score_source_or_null};
use krusta_core::observe::{AggregateResult, NumericAgg};
use krusta_core::{Error, ErrorCode, Result};

use super::filter_conditions;
use crate::SqliteStore;
use crate::trace::Sql;
use crate::trace::aggregate::{finish, run};

/// The stored value of a dimension, `NULL` when the record has none (or, for the
/// source, when this version does not know it).
fn dimension(dimension: ScoreDimension) -> Result<Cow<'static, str>> {
    Ok(match dimension {
        ScoreDimension::Scorer => "scorer".into(),
        ScoreDimension::Source => known_score_source_or_null("source").into(),
        ScoreDimension::Label => "json_extract(record, '$.score.label')".into(),
        ScoreDimension::Author => "author".into(),
        _ => return Err(unknown("dimension")),
    })
}

/// The number a measure reads from one record.
fn measure_input(measure: ScoreMeasure) -> Result<&'static str> {
    Ok(match measure {
        ScoreMeasure::Count => "1.0",
        ScoreMeasure::Value { .. } => "CAST(json_extract(record, '$.score.value') AS REAL)",
        _ => return Err(unknown("measure")),
    })
}

fn unknown(what: &str) -> Error {
    Error::new(
        ErrorCode::Unsupported,
        format!("this SQLite backend does not know this score aggregation {what}"),
    )
}

fn build(tenant: &TenantId, query: &ScoreAggregateQuery, pass: &Pass) -> Result<Sql> {
    let dimensions = query
        .group_by()
        .iter()
        .map(|d| dimension(*d))
        .collect::<Result<Vec<_>>>()?;
    let mut sql = Sql::default();
    let parts: Vec<String> = dimensions.iter().map(|d| format!("'s:' || {d}")).collect();
    sql.push(&format!(
        "WITH b0 AS (SELECT json_array({}) AS g, ",
        parts.join(", ")
    ));
    match pass {
        Pass::Top { .. } => {
            sql.push("0");
        }
        Pass::Buckets { width, .. } => {
            // `created_at` is not negative here: `filter.from` is at or after the epoch.
            sql.push("created_at / ").bind(*width);
        }
    }
    sql.push(" AS k");
    for (i, m) in query.measures().iter().enumerate() {
        sql.push(&format!(", {} AS m{i}", measure_input(*m)?));
    }
    for (i, d) in dimensions.iter().enumerate() {
        sql.push(&format!(", {d} AS d{i}"));
    }
    let (conditions, values) = filter_conditions(tenant, query.filter());
    sql.push(" FROM krusta_scores WHERE ").push(&conditions);
    sql.params.extend(values);
    let aggs: Vec<NumericAgg> = query.measures().iter().map(ScoreMeasure::agg).collect();
    finish(&mut sql, pass, &aggs, dimensions.len())?;
    Ok(sql)
}

/// `ScoreStore::score_stats` for [`SqliteStore`].
pub(super) async fn score_stats(
    store: &SqliteStore,
    tenant: &TenantId,
    query: &ScoreAggregateQuery,
) -> Result<AggregateResult> {
    let measures = query.measures().len();
    aggregate_scores_in_passes(query, |pass| async move {
        run(store, build(tenant, query, &pass)?, measures).await
    })
    .await
}
