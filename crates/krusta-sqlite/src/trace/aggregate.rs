//! `TraceStore::aggregate` in SQL (RFC 0013, "Aggregation").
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

use std::cmp::Ordering;

use krusta_core::observe::{
    AggregateQuery, AggregateResult, AggregateRow, Dimension, GroupValue, Measure, NumericAgg,
};
use krusta_core::trace::attr;
use krusta_core::{Error, ErrorCode, Result};
use rusqlite::params_from_iter;

use super::{Sql, json_type, json_value, ns, span_conditions};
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

/// How a measure combines its numbers.
fn agg(measure: &Measure) -> Result<NumericAgg> {
    match measure {
        Measure::Count | Measure::ErrorCount => Ok(NumericAgg::Sum),
        Measure::Duration { agg }
        | Measure::InputTokens { agg }
        | Measure::OutputTokens { agg }
        | Measure::Attribute { agg, .. } => Ok(*agg),
        _ => Err(unknown("measure")),
    }
}

fn unknown(what: &str) -> Error {
    Error::new(
        ErrorCode::Unsupported,
        format!("this SQLite backend does not know this aggregation {what}"),
    )
}

/// Which pass a query is.
enum Pass<'a> {
    /// Groups over the whole range, the top `limit` of them (plus one, to tell whether
    /// more exist).
    Top { limit: u32 },
    /// The chosen groups (key texts), split into buckets of `width_ns`.
    Buckets { width_ns: i64, groups: &'a [String] },
}

/// `, p{i} AS (...), q{i} AS (...)` for each percentile measure `i`: the value at the
/// nearest rank, `ceil(p * n / 100)`, among the measure's numbers in each group and bucket.
fn percentiles(sql: &mut Sql, measures: &[Measure]) -> Result<()> {
    for (i, m) in measures.iter().enumerate() {
        if let NumericAgg::Percentile { p } = agg(m)? {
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
    Ok(())
}

/// `SELECT b.g, b.k, <one aggregate per measure> FROM b <percentile joins>`.
fn select(sql: &mut Sql, measures: &[Measure]) -> Result<()> {
    sql.push(" SELECT b.g, b.k");
    for (i, m) in measures.iter().enumerate() {
        let column = match agg(m)? {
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
    for (i, m) in measures.iter().enumerate() {
        if matches!(agg(m)?, NumericAgg::Percentile { .. }) {
            sql.push(&format!(" LEFT JOIN q{i} ON q{i}.g = b.g AND q{i}.k = b.k"));
        }
    }
    Ok(())
}

fn build(tenant: &str, query: &AggregateQuery, pass: &Pass<'_>) -> Result<Sql> {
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
        Pass::Buckets { width_ns, .. } => {
            sql.push("s.start_ns / ").bind(*width_ns);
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
    let (Some(start), Some(end)) = (query.time().start(), query.time().end()) else {
        // `AggregateQuery` refuses an open range, so this is a bug.
        return Err(Error::new(
            ErrorCode::Internal,
            "an aggregation query has an open time range",
        ));
    };
    sql.push(" AND s.start_ns >= ")
        .bind(ns(start)?)
        .push(" AND s.start_ns < ")
        .bind(ns(end)?);
    span_conditions(&mut sql, "s", query.filter())?;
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
    percentiles(&mut sql, query.measures())?;
    select(&mut sql, query.measures())?;
    sql.push(" GROUP BY b.g, b.k");
    if let Pass::Top { limit } = pass {
        sql.push(" ORDER BY 3 DESC NULLS LAST LIMIT ")
            .bind(i64::from(*limit) + 1);
    }
    Ok(sql)
}

/// A row as read: the group key text, the bucket index and the values.
struct Raw {
    key: String,
    bucket: i64,
    values: Vec<Option<f64>>,
}

async fn run(store: &SqliteStore, sql: Sql, measures: usize) -> Result<Vec<Raw>> {
    store
        .call(move |conn| {
            let mut stmt = conn.prepare(&sql.text).map_err(Error::backend)?;
            let rows = stmt
                .query_map(params_from_iter(sql.params.iter()), |row| {
                    let values = (0..measures)
                        .map(|i| row.get::<_, Option<f64>>(i + 2))
                        .collect::<rusqlite::Result<_>>()?;
                    Ok(Raw {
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

/// Reads a group key back: a JSON array of tagged texts or `null`.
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
                return Ok(Some(GroupValue::Number(number_value(f).ok_or_else(bad)?)));
            }
            match part.as_str() {
                "b:true" => Ok(Some(GroupValue::Bool(true))),
                "b:false" => Ok(Some(GroupValue::Bool(false))),
                _ => Err(bad()),
            }
        })
        .collect()
}

/// A number as groups carry it: an integer when it is integral and exact in an `f64`
/// (`1`, not `1.0`), as `krusta_core::observe::aggregate` writes it.
fn number_value(f: f64) -> Option<serde_json::Number> {
    if f.fract() == 0.0 && f.abs() < 9.0e15 {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "integral and below 2^53, so exact"
        )]
        let i = f as i64;
        return Some(i.into());
    }
    serde_json::Number::from_f64(f)
}

/// Highest first measure first, `null` last, then by key text (an order among ties that
/// is not part of the contract).
fn by_first_measure(a: &Raw, b: &Raw) -> Ordering {
    let first = |r: &Raw| r.values.first().copied().flatten();
    match (first(a), first(b)) {
        (Some(x), Some(y)) => y.total_cmp(&x),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
    .then_with(|| a.key.cmp(&b.key))
}

/// `TraceStore::aggregate` for [`SqliteStore`].
pub(super) async fn aggregate(
    store: &SqliteStore,
    tenant: &str,
    query: &AggregateQuery,
) -> Result<AggregateResult> {
    query.filter().check()?;
    let measures = query.measures().len();
    let limit = query.limit();
    let mut top = run(store, build(tenant, query, &Pass::Top { limit })?, measures).await?;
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
    let bucket_ms = i64::try_from(bucket_ms)
        .map_err(|err| Error::invalid_input("bucket_ms is too large").with_source(err))?;
    let width_ns = bucket_ms
        .checked_mul(1_000_000)
        .ok_or_else(|| Error::invalid_input("bucket_ms is too large"))?;
    let groups: Vec<String> = top.into_iter().map(|r| r.key).collect();
    let mut rows = if groups.is_empty() {
        Vec::new()
    } else {
        let pass = Pass::Buckets {
            width_ns,
            groups: &groups,
        };
        run(store, build(tenant, query, &pass)?, measures).await?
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
