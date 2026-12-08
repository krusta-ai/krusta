//! `TraceStore::aggregate` in SQL (RFC 0013, "Aggregation"), with the passes, ranking
//! and group keys of [`krusta_core::observe::sql`], and the query shape that
//! `ScoreStore::score_stats` (RFC 0017) shares with it.
//!
//! One query shape serves both passes:
//!
//! ```text
//! WITH b0 AS (SELECT jsonb_build_array(<group key parts>)::text AS g, <bucket> AS k,
//!                    <m0>, <m1>, ... FROM krusta_spans s WHERE <tenant, time, filter>),
//!      b AS MATERIALIZED (SELECT * FROM b0 [WHERE g = ANY(<chosen groups>)]),
//!      p1 AS (ranks of m1 within (g, k)), q1 AS (the nearest-rank value of p1), ...
//! SELECT g, k, <aggregates> FROM b LEFT JOIN q1 ... GROUP BY g, k
//! ```
//!
//! Percentiles are ranked with `ROW_NUMBER` and `COUNT(*) OVER` and the integer rank
//! `(p * n + 99) / 100`, not with `percentile_disc`: its fraction is a `float8`, so a rank
//! such as `0.07 * 100` lands just above 7 and picks the 8th value. `b` is materialized,
//! so the spans are read once however many percentiles the query has. `SUM` and `AVG`
//! add in scan order, so sums of non-integers may differ from the Rust reference in the
//! last bits.

use krusta_core::observe::sql::{GroupedRow, Pass, aggregate_in_passes, time_bounds};
use krusta_core::observe::{AggregateQuery, AggregateResult, Dimension, Measure, NumericAgg};
use krusta_core::trace::attr;
use krusta_core::{Error, ErrorCode, Result};

use super::{Sql, json_type, number, span_conditions};
use crate::{PostgresStore, db_error, get, pool_error};

/// One part of the group key, as text tagged by type (`s:` string, `n:` number, `b:`
/// boolean), or `NULL`. Numbers go through `float8`, so `1` and `1.0` are one group;
/// with `extra_float_digits` above 0 (set in [`run`]), Postgres writes a `float8` with
/// the fewest digits that read the same value back.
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
    sql.push("(CASE ");
    json_type(sql, "s", key);
    sql.push(" WHEN 'string' THEN 's:' || (s.attributes ->> ")
        .bind(key.to_owned(), "text")
        .push(") WHEN 'number' THEN 'n:' || ((s.attributes ->> ")
        .bind(key.to_owned(), "text")
        .push(")::float8)::text WHEN 'boolean' THEN 'b:' || (s.attributes ->> ")
        .bind(key.to_owned(), "text")
        .push(") END)");
}

/// The number a measure reads from one span, `NULL` when the span does not count.
fn measure_input(sql: &mut Sql, measure: &Measure) -> Result<()> {
    match measure {
        Measure::Count => {
            sql.push("1.0::float8");
        }
        Measure::ErrorCount => {
            sql.push("(CASE WHEN s.status = 'error' THEN 1.0 ELSE 0.0 END)::float8");
        }
        Measure::Duration { .. } => {
            sql.push("s.duration_ns::float8");
        }
        Measure::InputTokens { .. } => {
            sql.push("(CASE WHEN s.kind = 'model' THEN ");
            number(sql, "s", attr::GEN_AI_USAGE_INPUT_TOKENS);
            sql.push(" END)");
        }
        Measure::OutputTokens { .. } => {
            sql.push("(CASE WHEN s.kind = 'model' THEN ");
            number(sql, "s", attr::GEN_AI_USAGE_OUTPUT_TOKENS);
            sql.push(" END)");
        }
        Measure::Attribute { key, .. } => number(sql, "s", key.as_str()),
        _ => return Err(unknown("measure")),
    }
    Ok(())
}

fn unknown(what: &str) -> Error {
    Error::new(
        ErrorCode::Unsupported,
        format!("this Postgres backend does not know this aggregation {what}"),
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
            .bind(i64::from(p.get()), "bigint")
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
    sql.push("WITH b0 AS (SELECT jsonb_build_array(");
    for (i, d) in query.group_by().iter().enumerate() {
        if i > 0 {
            sql.push(", ");
        }
        dimension(&mut sql, d)?;
    }
    sql.push(")::text AS g, ");
    match pass {
        Pass::Top { .. } => {
            sql.push("0::bigint");
        }
        Pass::Buckets { width, .. } => {
            sql.push("s.start_ns / ").bind(*width, "bigint");
        }
    }
    sql.push(" AS k");
    for (i, m) in query.measures().iter().enumerate() {
        sql.push(", ");
        measure_input(&mut sql, m)?;
        sql.push(&format!(" AS m{i}"));
    }
    sql.push(" FROM krusta_spans s WHERE s.tenant_id = ")
        .bind(tenant.to_owned(), "text");
    let (start, end) = time_bounds(query)?;
    sql.push(" AND s.start_ns >= ")
        .bind(start, "bigint")
        .push(" AND s.start_ns < ")
        .bind(end, "bigint");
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
        sql.push(" WHERE g = ANY(")
            .bind(groups.clone(), "text[]")
            .push(")");
    }
    sql.push(")");
    percentiles(sql, aggs);
    select(sql, aggs)?;
    sql.push(" GROUP BY b.g, b.k");
    if let Pass::Top { fetch } = pass {
        sql.push(" ORDER BY 3 DESC NULLS LAST");
        for i in 0..ties {
            // One value per group: `d{i}` is part of the group key.
            sql.push(&format!(", MIN(b.d{i}) COLLATE \"C\" NULLS LAST"));
        }
        sql.push(" LIMIT ").bind(*fetch, "bigint");
    }
    Ok(())
}

/// Runs a query from [`finish`] and reads its rows, with `measures` values each.
pub(crate) async fn run(
    store: &PostgresStore,
    sql: Sql,
    measures: usize,
) -> Result<Vec<GroupedRow>> {
    let mut client = store.pool().get().await.map_err(pool_error)?;
    let tx = client.transaction().await.map_err(db_error)?;
    // Number groups are `float8` texts that must read back to the same value, which
    // takes `extra_float_digits` above 0 (the default, but a server or role may lower it).
    tx.batch_execute("SET LOCAL extra_float_digits = 1")
        .await
        .map_err(db_error)?;
    let rows = tx.query(&sql.text, &sql.params()).await.map_err(db_error)?;
    tx.commit().await.map_err(db_error)?;
    rows.iter()
        .map(|row| {
            Ok(GroupedRow {
                key: get(row, 0)?,
                bucket: get(row, 1)?,
                values: (0..measures)
                    .map(|i| get::<Option<f64>>(row, i + 2))
                    .collect::<Result<_>>()?,
            })
        })
        .collect()
}

/// `TraceStore::aggregate` for [`PostgresStore`].
pub(super) async fn aggregate(
    store: &PostgresStore,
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
