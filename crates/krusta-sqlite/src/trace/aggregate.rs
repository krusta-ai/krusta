//! `TraceStore::aggregate` in SQL (RFC 0013, "Aggregation"), and the query shape that
//! `ScoreStore::score_stats` (RFC 0017) shares with it.
//!
//! One query shape serves both passes:
//!
//! ```text
//! WITH b0 AS (SELECT json_array(<group key parts>) AS g, <bucket> AS k, <m0>, <m1>, ...
//!             FROM krusta_spans s WHERE <tenant, time, filter>),
//!      b AS (SELECT * FROM b0 [WHERE g IN <chosen groups>]),
//!      p1 AS (ranks of m1 within (g, k)), q1 AS (the nearest-rank value of p1), ...
//! SELECT g, k, <aggregates> FROM b LEFT JOIN q1 ... GROUP BY g, k
//! ```
//!
//! The first pass groups the whole range (`k` = 0) and keeps the top `limit + 1` groups by
//! the first measure; the second, only with buckets, splits the chosen groups by bucket.
//! Percentiles are ranked inside the query (`ROW_NUMBER` and `COUNT(*) OVER`), never by
//! loading spans into Rust. `b` is materialized, so the spans are read once however many
//! percentiles the query has. `SUM` and `AVG` use compensated summation, so sums of
//! non-integers may differ from a plain left-to-right sum in the last bits.

use krusta_core::observe::sql::{GroupedRow, Pass, aggregate_in_passes, time_bounds};
use krusta_core::observe::{AggregateQuery, AggregateResult, Dimension, Measure, NumericAgg};
use krusta_core::trace::attr;
use krusta_core::{Error, ErrorCode, Result};
use rusqlite::params_from_iter;

use super::{Sql, json_type, json_value, span_conditions};
use crate::SqliteStore;

/// One part of the group key, as text tagged by type (`s:` string, `n:` number, `b:`
/// boolean), or `NULL`. Numbers are cast to `REAL`, so `1` and `1.0` are one group;
/// `SQLite` writes a `REAL` with enough digits to read the same `f64` back.
fn dimension(sql: &mut Sql, dimension: &Dimension) -> Result<()> {
    match dimension {
        Dimension::Kind => {
            sql.push("'s:' || s.kind");
        }
        Dimension::Status => {
            sql.push("'s:' || s.status");
        }
        Dimension::Name => {
            sql.push("'s:' || s.name");
        }
        Dimension::Agent => attribute_part(sql, attr::GEN_AI_AGENT_NAME),
        Dimension::Model => attribute_part(sql, attr::GEN_AI_REQUEST_MODEL),
        Dimension::Provider => attribute_part(sql, attr::GEN_AI_PROVIDER_NAME),
        Dimension::Tool => attribute_part(sql, attr::GEN_AI_TOOL_NAME),
        Dimension::Attribute { key } => attribute_part(sql, key.as_str()),
        _ => return Err(unknown("dimension")),
    }
    Ok(())
}

fn attribute_part(sql: &mut Sql, key: &str) {
    sql.push("CASE ");
    json_type(sql, "s", key);
    sql.push(" WHEN 'text' THEN 's:' || ");
    json_value(sql, "s", key);
    sql.push(" WHEN 'integer' THEN 'n:' || CAST(CAST(");
    json_value(sql, "s", key);
    sql.push(" AS REAL) AS TEXT) WHEN 'real' THEN 'n:' || CAST(CAST(");
    json_value(sql, "s", key);
    sql.push(" AS REAL) AS TEXT) WHEN 'true' THEN 'b:true' WHEN 'false' THEN 'b:false' END");
}

/// The attribute as `REAL` when it is a JSON number, `NULL` otherwise.
fn number(sql: &mut Sql, key: &str) {
    sql.push("CASE WHEN ");
    json_type(sql, "s", key);
    sql.push(" IN ('integer', 'real') THEN CAST(");
    json_value(sql, "s", key);
    sql.push(" AS REAL) END");
}

/// The number a measure reads from one span, `NULL` when the span does not count.
fn measure_input(sql: &mut Sql, measure: &Measure) -> Result<()> {
    match measure {
        Measure::Count => {
            sql.push("1.0");
        }
        Measure::ErrorCount => {
            sql.push("CASE WHEN s.status = 'error' THEN 1.0 ELSE 0.0 END");
        }
        Measure::Duration { .. } => {
            sql.push("CAST(s.duration_ns AS REAL)");
        }
        Measure::InputTokens { .. } => {
            sql.push("CASE WHEN s.kind = 'model' THEN ");
            number(sql, attr::GEN_AI_USAGE_INPUT_TOKENS);
            sql.push(" END");
        }
        Measure::OutputTokens { .. } => {
            sql.push("CASE WHEN s.kind = 'model' THEN ");
            number(sql, attr::GEN_AI_USAGE_OUTPUT_TOKENS);
            sql.push(" END");
        }
        Measure::Attribute { key, .. } => number(sql, key.as_str()),
        _ => return Err(unknown("measure")),
    }
    Ok(())
}

fn unknown(what: &str) -> Error {
    Error::new(
        ErrorCode::Unsupported,
        format!("this SQLite backend does not know this aggregation {what}"),
    )
}

/// `, p{i} AS (...), q{i} AS (...)` for each percentile measure `i`: the value at the
/// nearest rank, `ceil(p * n / 100)`, among the measure's numbers in each group and bucket.
fn percentiles(sql: &mut Sql, aggs: &[NumericAgg]) {
    for (i, agg) in aggs.iter().enumerate() {
        if let NumericAgg::Percentile { p } = agg {
            sql.push(&format!(
                ", p{i} AS (SELECT g, k, m{i} AS v, \
                 ROW_NUMBER() OVER (PARTITION BY g, k ORDER BY m{i}) AS rn, \
                 COUNT(*) OVER (PARTITION BY g, k) AS n FROM b WHERE m{i} IS NOT NULL), \
                 q{i} AS (SELECT g, k, MAX(CASE WHEN rn = ("
            ))
            .bind(i64::from(p.get()))
            .push(&format!(
                " * n + 99) / 100 THEN v END) AS v FROM p{i} GROUP BY g, k)"
            ));
        }
    }
}

/// `SELECT b.g, b.k, <one aggregate per measure> FROM b <percentile joins>`.
fn select(sql: &mut Sql, aggs: &[NumericAgg]) -> Result<()> {
    sql.push(" SELECT b.g, b.k");
    for (i, agg) in aggs.iter().enumerate() {
        let column = match agg {
            NumericAgg::Sum => format!("SUM(b.m{i})"),
            NumericAgg::Avg => format!("AVG(b.m{i})"),
            NumericAgg::Min => format!("MIN(b.m{i})"),
            NumericAgg::Max => format!("MAX(b.m{i})"),
            NumericAgg::Percentile { .. } => format!("MAX(q{i}.v)"),
            _ => return Err(unknown("aggregate")),
        };
        sql.push(", ").push(&column);
    }
    sql.push(" FROM b");
    for (i, agg) in aggs.iter().enumerate() {
        if matches!(agg, NumericAgg::Percentile { .. }) {
            sql.push(&format!(" LEFT JOIN q{i} ON q{i}.g = b.g AND q{i}.k = b.k"));
        }
    }
    Ok(())
}

fn build(tenant: &str, query: &AggregateQuery, pass: &Pass) -> Result<Sql> {
    let mut sql = Sql::default();
    sql.push("WITH b0 AS (SELECT json_array(");
    for (i, d) in query.group_by().iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        dimension(&mut sql, d)?;
    }
    sql.push(") AS g, ");
    match pass {
        Pass::Top { .. } => {
            sql.push("0");
        }
        Pass::Buckets { width, .. } => {
            sql.push("s.start_ns / ").bind(*width);
        }
    }
    sql.push(" AS k");
    for (i, m) in query.measures().iter().enumerate() {
        sql.push(", ");
        measure_input(&mut sql, m)?;
        sql.push(&format!(" AS m{i}"));
    }
    sql.push(" FROM krusta_spans s WHERE s.tenant_id = ")
        .bind(tenant.to_owned());
    let (start, end) = time_bounds(query)?;
    sql.push(" AND s.start_ns >= ")
        .bind(start)
        .push(" AND s.start_ns < ")
        .bind(end);
    span_conditions(&mut sql, "s", query.filter())?;
    let aggs: Vec<NumericAgg> = query.measures().iter().map(Measure::agg).collect();
    finish(&mut sql, pass, &aggs, 0)?;
    Ok(sql)
}

/// Ends a query whose `b0` the caller opened (`WITH b0 AS (SELECT <g> AS g, <k> AS k,
/// <m0> AS m0, ..., <d0> AS d0, ... FROM ... WHERE ...`): closes it, keeps the chosen
/// groups in a [`Pass::Buckets`], aggregates `aggs` by group and bucket, and in a
/// [`Pass::Top`] keeps the first `fetch` groups. The first `ties` dimensions, `d0`,
/// `d1`, ..., order groups tied on the first measure, bytewise with `NULL` last.
pub(crate) fn finish(sql: &mut Sql, pass: &Pass, aggs: &[NumericAgg], ties: usize) -> Result<()> {
    sql.push("), b AS MATERIALIZED (SELECT * FROM b0");
    if let Pass::Buckets { groups, .. } = pass {
        let groups = serde_json::to_string(groups).map_err(|err| {
            Error::new(ErrorCode::Internal, "cannot encode aggregation groups").with_source(err)
        })?;
        sql.push(" WHERE g IN (SELECT value FROM json_each(")
            .bind(groups)
            .push("))");
    }
    sql.push(")");
    percentiles(sql, aggs);
    select(sql, aggs)?;
    sql.push(" GROUP BY b.g, b.k");
    if let Pass::Top { fetch } = pass {
        sql.push(" ORDER BY 3 DESC NULLS LAST");
        for i in 0..ties {
            // One value per group: `d{i}` is part of the group key.
            sql.push(&format!(", MIN(b.d{i}) COLLATE BINARY NULLS LAST"));
        }
        sql.push(" LIMIT ").bind(*fetch);
    }
    Ok(())
}

/// Runs a query from [`finish`] and reads its rows, with `measures` values each.
pub(crate) async fn run(store: &SqliteStore, sql: Sql, measures: usize) -> Result<Vec<GroupedRow>> {
    store
        .call(move |conn| {
            let mut stmt = conn.prepare(&sql.text).map_err(Error::backend)?;
            let rows = stmt
                .query_map(params_from_iter(sql.params.iter()), |row| {
                    let values = (0..measures)
                        .map(|i| row.get::<_, Option<f64>>(i + 2))
                        .collect::<rusqlite::Result<_>>()?;
                    Ok(GroupedRow {
                        key: row.get(0)?,
                        bucket: row.get(1)?,
                        values,
                    })
                })
                .map_err(Error::backend)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(Error::backend)
        })
        .await
}

/// `TraceStore::aggregate` for [`SqliteStore`].
pub(super) async fn aggregate(
    store: &SqliteStore,
    tenant: &str,
    query: &AggregateQuery,
) -> Result<AggregateResult> {
    query.filter().check()?;
    let measures = query.measures().len();
    aggregate_in_passes(query, |pass| async move {
        run(store, build(tenant, query, &pass)?, measures).await
    })
    .await
}
