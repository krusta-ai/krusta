//! [`TraceStore`] for [`SqliteStore`] (RFC 0013): spans in `krusta_spans`, one summary row
//! per trace in `krusta_traces`.
//!
//! Summaries are computed in Rust with [`krusta_core::observe::summarize`] on every write
//! to a trace, so they follow the shared rules exactly. Filters are translated to SQL
//! (attribute keys and values are always bound as parameters), and so is aggregation
//! (see `aggregate`).

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use async_trait::async_trait;
use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::{MAX_TRACE_SPANS, TraceStore};
use krusta_core::id::{AgentId, RunId, TenantId, ThreadId, ToolName};
use krusta_core::observe::{
    AggregateQuery, AggregateResult, AttributeFilter, FilterOp, FilterText, ScalarValue,
    SpanFilter, StatusFilter, TraceFilter, check_write, summarize, trace_root,
};
use krusta_core::page::{Page, PageRequest, SpanCursor, TraceCursor};
use krusta_core::trace::{SpanId, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use krusta_core::{Error, ErrorCode, Result};
use rusqlite::types::Value as SqlValue;
use rusqlite::{OptionalExtension, Transaction, params, params_from_iter};
use serde_json::{Map, Value};

use crate::SqliteStore;

pub(crate) mod aggregate;

/// Attribute holding the project of a span (RFC 0011).
const PROJECT_ID: &str = "krusta.project.id";

/// A SQL fragment and its parameters, in order (`?` placeholders).
#[derive(Default)]
pub(crate) struct Sql {
    pub(crate) text: String,
    pub(crate) params: Vec<SqlValue>,
}

impl Sql {
    pub(crate) fn push(&mut self, text: &str) -> &mut Self {
        self.text.push_str(text);
        self
    }

    pub(crate) fn bind(&mut self, value: impl Into<SqlValue>) -> &mut Self {
        self.text.push('?');
        self.params.push(value.into());
        self
    }
}

/// A time as `SQLite` stores it. `check_write`, `TimeRange` and the cursors keep every time
/// at or below `i64::MAX`, so this only fails on a bug.
fn ns(t: UnixNanos) -> Result<i64> {
    i64::try_from(t.0).map_err(|err| {
        Error::new(ErrorCode::Internal, format!("time {t} is above i64::MAX")).with_source(err)
    })
}

fn status_name(status: &SpanStatus) -> &'static str {
    match status {
        SpanStatus::Unset => "unset",
        SpanStatus::Ok => "ok",
        SpanStatus::Error { .. } => "error",
    }
}

/// The stored name of a status, or `None` for a status this backend does not know yet
/// (it then matches nothing rather than everything).
const fn status_filter_name(status: StatusFilter) -> Option<&'static str> {
    match status {
        StatusFilter::Unset => Some("unset"),
        StatusFilter::Ok => Some("ok"),
        StatusFilter::Error => Some("error"),
        _ => None,
    }
}

/// The JSON path of a flat attribute key, bound as a parameter: `$."<key>"`. Keys hold
/// only `[A-Za-z0-9_.-]`, so the quotes cannot be escaped out of.
fn path(sql: &mut Sql, alias: &str, key: &str, f: &str) {
    sql.push(f)
        .push("(")
        .push(alias)
        .push(".attributes, '$.\"' || ")
        .bind(key.to_owned())
        .push(" || '\"')");
}

fn json_type(sql: &mut Sql, alias: &str, key: &str) {
    path(sql, alias, key, "json_type");
}

fn json_value(sql: &mut Sql, alias: &str, key: &str) {
    path(sql, alias, key, "json_extract");
}

/// Type-strict equality with a scalar; numbers compare as `REAL`.
fn scalar_eq(sql: &mut Sql, alias: &str, key: &str, value: &ScalarValue) {
    sql.push("(");
    match value {
        ScalarValue::Bool(b) => {
            json_type(sql, alias, key);
            sql.push(" = ")
                .bind(if *b { "true" } else { "false" }.to_owned());
        }
        ScalarValue::Number(n) => {
            json_type(sql, alias, key);
            sql.push(" IN ('integer', 'real') AND CAST(");
            json_value(sql, alias, key);
            sql.push(" AS REAL) = ")
                .bind(n.as_f64().unwrap_or(f64::NAN));
        }
        ScalarValue::String(text) => {
            json_type(sql, alias, key);
            sql.push(" = 'text' AND ");
            json_value(sql, alias, key);
            sql.push(" = ").bind(text.as_str().to_owned());
        }
    }
    sql.push(")");
}

fn present(sql: &mut Sql, alias: &str, key: &str) {
    sql.push("COALESCE(");
    json_type(sql, alias, key);
    sql.push(", 'null') != 'null'");
}

fn numeric(sql: &mut Sql, alias: &str, key: &str, op: &str, value: f64) {
    sql.push("(");
    json_type(sql, alias, key);
    sql.push(" IN ('integer', 'real') AND CAST(");
    json_value(sql, alias, key);
    sql.push(" AS REAL) ")
        .push(op)
        .push(" ")
        .bind(value)
        .push(")");
}

/// Appends ` AND <condition>` for one attribute filter.
fn attribute_condition(sql: &mut Sql, alias: &str, filter: &AttributeFilter) {
    let key = filter.key.as_str();
    sql.push(" AND ");
    match &filter.op {
        FilterOp::Exists => present(sql, alias, key),
        FilterOp::Missing => {
            sql.push("NOT (");
            present(sql, alias, key);
            sql.push(")");
        }
        FilterOp::Eq { value } => scalar_eq(sql, alias, key, value),
        FilterOp::Ne { value } => {
            sql.push("(");
            present(sql, alias, key);
            sql.push(" AND NOT ");
            scalar_eq(sql, alias, key, value);
            sql.push(")");
        }
        FilterOp::In { values } => {
            sql.push("(");
            for (i, value) in values.iter().enumerate() {
                if i > 0 {
                    sql.push(" OR ");
                }
                scalar_eq(sql, alias, key, value);
            }
            sql.push(")");
        }
        FilterOp::Gt { value } => numeric(sql, alias, key, ">", *value),
        FilterOp::Gte { value } => numeric(sql, alias, key, ">=", *value),
        FilterOp::Lt { value } => numeric(sql, alias, key, "<", *value),
        FilterOp::Lte { value } => numeric(sql, alias, key, "<=", *value),
        FilterOp::Contains { text } => {
            sql.push("(");
            json_type(sql, alias, key);
            sql.push(" = 'text' AND instr(");
            json_value(sql, alias, key);
            sql.push(", ").bind(text.as_str().to_owned()).push(") > 0)");
        }
        // A filter added to krusta-core that this backend does not know yet matches
        // nothing rather than everything.
        _ => {
            sql.push("0");
        }
    }
}

/// Appends ` AND <condition>` for each set field of `filter`, on the spans table `alias`.
fn span_conditions(sql: &mut Sql, alias: &str, filter: &SpanFilter) -> Result<()> {
    let column = |sql: &mut Sql, name: &str| {
        sql.push(" AND ")
            .push(alias)
            .push(".")
            .push(name)
            .push(" = ");
    };
    if let Some(start) = filter.time.start() {
        sql.push(" AND ")
            .push(alias)
            .push(".start_ns >= ")
            .bind(ns(start)?);
    }
    if let Some(end) = filter.time.end() {
        sql.push(" AND ")
            .push(alias)
            .push(".start_ns < ")
            .bind(ns(end)?);
    }
    if !filter.kinds.is_empty() {
        sql.push(" AND ").push(alias).push(".kind IN (");
        for (i, kind) in filter.kinds.iter().enumerate() {
            if i > 0 {
                sql.push(", ");
            }
            sql.bind(kind.as_str().to_owned());
        }
        sql.push(")");
    }
    if let Some(status) = filter.status {
        match status_filter_name(status) {
            Some(name) => {
                column(sql, "status");
                sql.bind(name.to_owned());
            }
            None => {
                sql.push(" AND 0");
            }
        }
    }
    let text_columns: [(&str, Option<&str>); 8] = [
        ("name", filter.name.as_ref().map(FilterText::as_str)),
        ("trace_id", filter.trace_id.as_ref().map(TraceId::as_str)),
        ("agent_id", filter.agent_id.as_ref().map(AgentId::as_str)),
        ("model", filter.model.as_ref().map(FilterText::as_str)),
        ("provider", filter.provider.as_ref().map(FilterText::as_str)),
        ("tool", filter.tool.as_ref().map(ToolName::as_str)),
        ("run_id", filter.run_id.as_ref().map(RunId::as_str)),
        ("thread_id", filter.thread_id.as_ref().map(ThreadId::as_str)),
    ];
    for (name, value) in text_columns {
        if let Some(value) = value {
            column(sql, name);
            sql.bind(value.to_owned());
        }
    }
    if let Some(min) = filter.min_duration_nano {
        // Stored durations are at most `i64::MAX`, so a larger minimum matches nothing.
        match i64::try_from(min.0) {
            Ok(min) => {
                sql.push(" AND ")
                    .push(alias)
                    .push(".duration_ns >= ")
                    .bind(min);
            }
            Err(_) => {
                sql.push(" AND 0");
            }
        }
    }
    for attribute in &filter.attributes {
        attribute_condition(sql, alias, attribute);
    }
    Ok(())
}

fn attr_text<'a>(attributes: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    attributes.get(key).and_then(Value::as_str)
}

fn json<T: serde::Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|err| {
        Error::new(ErrorCode::Internal, "cannot serialize a trace record").with_source(err)
    })
}

/// Reads back a stored JSON column; a value that does not parse is bad stored data.
fn parse<T: serde::de::DeserializeOwned>(text: &str, what: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|err| {
        Error::new(ErrorCode::Backend, format!("stored {what} does not parse")).with_source(err)
    })
}

fn span_count(tx: &Transaction<'_>, tenant: &TenantId, trace: &str) -> Result<i64> {
    tx.query_row(
        "SELECT COUNT(*) FROM krusta_spans WHERE tenant_id = ?1 AND trace_id = ?2",
        params![tenant.as_str(), trace],
        |row| row.get(0),
    )
    .map_err(Error::backend)
}

/// Inserts or replaces one span; a new span of a trace that already holds
/// [`MAX_TRACE_SPANS`] is dropped and the trace marked truncated. `counts` caches the
/// number of spans per trace during one write.
fn upsert_span(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    span: &SpanRecord,
    counts: &mut HashMap<TraceId, (i64, bool)>,
) -> Result<()> {
    let trace = span.trace_id.as_str();
    let existing: Option<i64> = tx
        .query_row(
            "SELECT seq FROM krusta_spans WHERE tenant_id = ?1 AND trace_id = ?2 AND span_id = ?3",
            params![tenant.as_str(), trace, span.span_id.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(Error::backend)?;
    let seq = if let Some(seq) = existing {
        seq
    } else {
        let entry = match counts.entry(span.trace_id.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert((span_count(tx, tenant, trace)?, false)),
        };
        if usize::try_from(entry.0).unwrap_or(usize::MAX) >= MAX_TRACE_SPANS {
            entry.1 = true;
            return Ok(());
        }
        entry.0 += 1;
        entry.0 - 1
    };
    let a = &span.attributes;
    tx.execute(
        "INSERT INTO krusta_spans (tenant_id, trace_id, span_id, seq, parent_span_id, name, kind,
             status, start_ns, end_ns, duration_ns, agent_id, model, provider, tool, run_id,
             thread_id, project_id, input_tokens, output_tokens, attributes, record)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18,
             ?19, ?20, ?21, ?22)
         ON CONFLICT (tenant_id, trace_id, span_id) DO UPDATE SET
             parent_span_id = excluded.parent_span_id, name = excluded.name,
             kind = excluded.kind, status = excluded.status, start_ns = excluded.start_ns,
             end_ns = excluded.end_ns, duration_ns = excluded.duration_ns,
             agent_id = excluded.agent_id, model = excluded.model,
             provider = excluded.provider, tool = excluded.tool, run_id = excluded.run_id,
             thread_id = excluded.thread_id, project_id = excluded.project_id,
             input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens,
             attributes = excluded.attributes, record = excluded.record",
        params![
            tenant.as_str(),
            trace,
            span.span_id.as_str(),
            seq,
            span.parent_span_id.as_ref().map(SpanId::as_str),
            span.name,
            span.kind.as_str(),
            status_name(&span.status),
            ns(span.start_time_unix_nano)?,
            ns(span.end_time_unix_nano)?,
            ns(UnixNanos(
                span.end_time_unix_nano
                    .0
                    .saturating_sub(span.start_time_unix_nano.0)
            ))?,
            attr_text(a, attr::GEN_AI_AGENT_NAME),
            attr_text(a, attr::GEN_AI_REQUEST_MODEL),
            attr_text(a, attr::GEN_AI_PROVIDER_NAME),
            attr_text(a, attr::GEN_AI_TOOL_NAME),
            attr_text(a, attr::KRUSTA_RUN_ID),
            attr_text(a, attr::GEN_AI_CONVERSATION_ID),
            attr_text(a, PROJECT_ID),
            a.get(attr::GEN_AI_USAGE_INPUT_TOKENS)
                .and_then(Value::as_i64),
            a.get(attr::GEN_AI_USAGE_OUTPUT_TOKENS)
                .and_then(Value::as_i64),
            json(a)?,
            json(span)?,
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// Every span of a trace, in the order they were first written.
fn spans_in_write_order(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    trace: &TraceId,
) -> Result<Vec<SpanRecord>> {
    let mut stmt = tx
        .prepare_cached(
            "SELECT record FROM krusta_spans WHERE tenant_id = ?1 AND trace_id = ?2 ORDER BY seq",
        )
        .map_err(Error::backend)?;
    let rows = stmt
        .query_map(params![tenant.as_str(), trace.as_str()], |row| {
            row.get::<_, String>(0)
        })
        .map_err(Error::backend)?;
    rows.map(|row| parse(&row.map_err(Error::backend)?, "span"))
        .collect()
}

/// Recomputes the summary row of a trace from its spans.
fn refresh_summary(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    trace: &TraceId,
    truncated: bool,
) -> Result<()> {
    let spans = spans_in_write_order(tx, tenant, trace)?;
    let (Some(root), Some(summary)) = (trace_root(&spans), summarize(&spans)) else {
        return Ok(());
    };
    tx.execute(
        "INSERT INTO krusta_traces (tenant_id, trace_id, root_span_id, start_ns, summary, truncated)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT (tenant_id, trace_id) DO UPDATE SET
             root_span_id = excluded.root_span_id, start_ns = excluded.start_ns,
             summary = excluded.summary,
             truncated = MAX(krusta_traces.truncated, excluded.truncated)",
        params![
            tenant.as_str(),
            trace.as_str(),
            root.span_id.as_str(),
            ns(root.start_time_unix_nano)?,
            json(&summary)?,
            i64::from(truncated),
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

fn check_limit(page: &PageRequest) -> Result<()> {
    if page.limit == 0 {
        return Err(Error::invalid_input("a page limit must be at least 1"));
    }
    Ok(())
}

#[async_trait]
impl TraceStore for SqliteStore {
    async fn write_spans(&self, tenant: &TenantId, spans: &[SpanRecord]) -> Result<()> {
        check_write(tenant, spans)?;
        if spans.is_empty() {
            return Ok(());
        }
        let tenant = tenant.clone();
        let spans = spans.to_vec();
        self.write(move |tx| {
            let mut counts: HashMap<TraceId, (i64, bool)> = HashMap::new();
            let mut touched: Vec<TraceId> = Vec::new();
            for span in &spans {
                upsert_span(tx, &tenant, span, &mut counts)?;
                if !touched.contains(&span.trace_id) {
                    touched.push(span.trace_id.clone());
                }
            }
            for trace in &touched {
                let truncated = counts.get(trace).is_some_and(|(_, t)| *t);
                refresh_summary(tx, &tenant, trace, truncated)?;
            }
            Ok(())
        })
        .await
    }

    async fn get_trace(
        &self,
        tenant: &TenantId,
        trace_id: &TraceId,
    ) -> Result<Option<TraceDetail>> {
        let tenant = tenant.clone();
        let trace_id = trace_id.clone();
        self.call(move |conn| {
            let truncated: Option<i64> = conn
                .query_row(
                    "SELECT truncated FROM krusta_traces WHERE tenant_id = ?1 AND trace_id = ?2",
                    params![tenant.as_str(), trace_id.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(Error::backend)?;
            let Some(truncated) = truncated else {
                return Ok(None);
            };
            let mut stmt = conn
                .prepare_cached(
                    "SELECT record FROM krusta_spans WHERE tenant_id = ?1 AND trace_id = ?2
                     ORDER BY start_ns, span_id LIMIT ?3",
                )
                .map_err(Error::backend)?;
            let limit = i64::try_from(MAX_TRACE_SPANS).unwrap_or(i64::MAX);
            let spans = stmt
                .query_map(params![tenant.as_str(), trace_id.as_str(), limit], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(Error::backend)?
                .map(|row| parse(&row.map_err(Error::backend)?, "span"))
                .collect::<Result<Vec<SpanRecord>>>()?;
            Ok(Some(TraceDetail {
                trace_id,
                spans,
                truncated: truncated != 0,
            }))
        })
        .await
    }

    async fn query_traces(
        &self,
        tenant: &TenantId,
        filter: &TraceFilter,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>> {
        filter.check()?;
        check_limit(page)?;
        let after = page
            .cursor
            .as_deref()
            .map(TraceCursor::try_from)
            .transpose()?;
        let mut sql = Sql::default();
        sql.push(
            "SELECT t.summary FROM krusta_traces t JOIN krusta_spans r
               ON r.tenant_id = t.tenant_id AND r.trace_id = t.trace_id
              AND r.span_id = t.root_span_id
             WHERE t.tenant_id = ",
        )
        .bind(tenant.as_str().to_owned());
        span_conditions(&mut sql, "r", &filter.root)?;
        if let Some(has) = &filter.has_span {
            sql.push(
                " AND EXISTS (SELECT 1 FROM krusta_spans s
                   WHERE s.tenant_id = t.tenant_id AND s.trace_id = t.trace_id",
            );
            span_conditions(&mut sql, "s", has)?;
            sql.push(")");
        }
        if let Some(cursor) = &after {
            let start = ns(cursor.start)?;
            sql.push(" AND (t.start_ns < ")
                .bind(start)
                .push(" OR (t.start_ns = ")
                .bind(start)
                .push(" AND t.trace_id > ")
                .bind(cursor.trace_id.as_str().to_owned())
                .push("))");
        }
        sql.push(" ORDER BY t.start_ns DESC, t.trace_id LIMIT ")
            .bind(page.limit_plus_one());
        let request = page.clone();
        let rows: Vec<TraceSummary> = self
            .call(move |conn| {
                let mut stmt = conn.prepare(&sql.text).map_err(Error::backend)?;
                let rows = stmt
                    .query_map(params_from_iter(sql.params.iter()), |row| {
                        row.get::<_, String>(0)
                    })
                    .map_err(Error::backend)?;
                rows.map(|row| parse(&row.map_err(Error::backend)?, "trace summary"))
                    .collect()
            })
            .await?;
        let (items, next_cursor) = request.split_overfetch(rows, |summary: &TraceSummary| {
            TraceCursor {
                start: summary.start_time_unix_nano,
                trace_id: summary.trace_id.clone(),
            }
            .to_string()
        });
        Ok(Page { items, next_cursor })
    }

    async fn query_spans(
        &self,
        tenant: &TenantId,
        filter: &SpanFilter,
        page: &PageRequest,
    ) -> Result<Page<SpanRecord>> {
        filter.check()?;
        check_limit(page)?;
        let after = page
            .cursor
            .as_deref()
            .map(SpanCursor::try_from)
            .transpose()?;
        let mut sql = Sql::default();
        sql.push("SELECT s.record FROM krusta_spans s WHERE s.tenant_id = ")
            .bind(tenant.as_str().to_owned());
        span_conditions(&mut sql, "s", filter)?;
        if let Some(cursor) = &after {
            let start = ns(cursor.start)?;
            let trace = cursor.trace_id.as_str().to_owned();
            sql.push(" AND (s.start_ns < ")
                .bind(start)
                .push(" OR (s.start_ns = ")
                .bind(start)
                .push(" AND (s.trace_id > ")
                .bind(trace.clone())
                .push(" OR (s.trace_id = ")
                .bind(trace)
                .push(" AND s.span_id > ")
                .bind(cursor.span_id.as_str().to_owned())
                .push("))))");
        }
        sql.push(" ORDER BY s.start_ns DESC, s.trace_id, s.span_id LIMIT ")
            .bind(page.limit_plus_one());
        let request = page.clone();
        let rows: Vec<SpanRecord> = self
            .call(move |conn| {
                let mut stmt = conn.prepare(&sql.text).map_err(Error::backend)?;
                let rows = stmt
                    .query_map(params_from_iter(sql.params.iter()), |row| {
                        row.get::<_, String>(0)
                    })
                    .map_err(Error::backend)?;
                rows.map(|row| parse(&row.map_err(Error::backend)?, "span"))
                    .collect()
            })
            .await?;
        let (items, next_cursor) = request.split_overfetch(rows, |span: &SpanRecord| {
            SpanCursor {
                start: span.start_time_unix_nano,
                trace_id: span.trace_id.clone(),
                span_id: span.span_id.clone(),
            }
            .to_string()
        });
        Ok(Page { items, next_cursor })
    }

    async fn aggregate(
        &self,
        tenant: &TenantId,
        query: &AggregateQuery,
    ) -> Result<AggregateResult> {
        aggregate::aggregate(self, tenant.as_str(), query).await
    }

    async fn prune(&self, before: UnixNanos, limit: u32) -> Result<u64> {
        if limit == 0 {
            return Err(Error::invalid_input("a prune limit must be at least 1"));
        }
        // Stored starts are at most `i64::MAX`: a larger `before` prunes every trace. The
        // two queries differ in text, not in a `?1 IS NULL` test, so the common one keeps
        // its index range scan.
        let before: Option<i64> = i64::try_from(before.0).ok();
        let limit = i64::from(limit);
        self.write(move |tx| {
            let old: Vec<(String, String)> = {
                let (sql, params) = match before {
                    Some(before) => (
                        "SELECT tenant_id, trace_id FROM krusta_traces WHERE start_ns < ?1
                         ORDER BY start_ns, tenant_id, trace_id LIMIT ?2",
                        vec![before, limit],
                    ),
                    None => (
                        "SELECT tenant_id, trace_id FROM krusta_traces
                         ORDER BY start_ns, tenant_id, trace_id LIMIT ?1",
                        vec![limit],
                    ),
                };
                let mut stmt = tx.prepare_cached(sql).map_err(Error::backend)?;
                stmt.query_map(params_from_iter(params), |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .map_err(Error::backend)?
                .collect::<rusqlite::Result<_>>()
                .map_err(Error::backend)?
            };
            for (tenant, trace) in &old {
                tx.execute(
                    "DELETE FROM krusta_spans WHERE tenant_id = ?1 AND trace_id = ?2",
                    params![tenant, trace],
                )
                .map_err(Error::backend)?;
                tx.execute(
                    "DELETE FROM krusta_traces WHERE tenant_id = ?1 AND trace_id = ?2",
                    params![tenant, trace],
                )
                .map_err(Error::backend)?;
            }
            Ok(u64::try_from(old.len()).unwrap_or(u64::MAX))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use krusta_core::connector::TraceStore;
    use krusta_core::id::TenantId;
    use krusta_core::observe::{DurationNanos, SpanFilter, TraceFilter};
    use krusta_core::page::PageRequest;
    use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos};
    use krusta_core::{Error, ErrorCode};
    use serde_json::Map;

    use crate::SqliteStore;

    fn span(trace: u128, start: u64) -> SpanRecord {
        span_until(trace, start, start + 1)
    }

    fn span_until(trace: u128, start: u64, end: u64) -> SpanRecord {
        SpanRecord {
            trace_id: TraceId::from_u128(trace),
            span_id: SpanId::from_u64(1),
            parent_span_id: None,
            name: "root".to_owned(),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(end),
            status: SpanStatus::Unset,
            attributes: Map::new(),
        }
    }

    #[tokio::test]
    async fn corrupt_stored_spans_and_summaries_are_backend_errors() {
        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        store.write_spans(&tenant, &[span(1, 10)]).await.unwrap();
        store
            .call(|conn| {
                conn.execute_batch(
                    "UPDATE krusta_spans SET record = 'not json';
                     UPDATE krusta_traces SET summary = '{';",
                )
                .map_err(Error::backend)
            })
            .await
            .unwrap();
        let err = store
            .get_trace(&tenant, &TraceId::from_u128(1))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());
        let err = store
            .query_traces(&tenant, &TraceFilter::default(), &PageRequest::first(10))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }

    #[tokio::test]
    async fn times_above_i64_match_like_the_memory_store() {
        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let last = u64::try_from(i64::MAX).unwrap();
        store.write_spans(&tenant, &[span(1, 10)]).await.unwrap();
        store
            .write_spans(&tenant, &[span_until(2, last, last)])
            .await
            .unwrap();
        let filter = SpanFilter {
            min_duration_nano: Some(DurationNanos(u64::MAX)),
            ..SpanFilter::default()
        };
        let page = store
            .query_spans(&tenant, &filter, &PageRequest::first(10))
            .await
            .unwrap();
        assert_eq!(page.items, []);
        // A root at exactly `i64::MAX` is not before `i64::MAX`, but is before anything
        // larger.
        assert_eq!(store.prune(UnixNanos(last), 10).await.unwrap(), 1);
        assert_eq!(store.prune(UnixNanos(u64::MAX), 10).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn prune_breaks_start_ties_by_tenant_then_trace() {
        let store = SqliteStore::in_memory().unwrap();
        let a = TenantId::try_from("a").unwrap();
        let b = TenantId::try_from("b").unwrap();
        store.write_spans(&b, &[span(2, 10)]).await.unwrap();
        store.write_spans(&a, &[span(3, 10)]).await.unwrap();
        store.write_spans(&a, &[span(2, 10)]).await.unwrap();
        let left = |tenant: TenantId| {
            let store = store.clone();
            async move {
                store
                    .query_traces(&tenant, &TraceFilter::default(), &PageRequest::first(10))
                    .await
                    .unwrap()
                    .items
                    .into_iter()
                    .map(|t| t.trace_id)
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(store.prune(UnixNanos(11), 1).await.unwrap(), 1);
        assert_eq!(left(a.clone()).await, [TraceId::from_u128(3)]);
        assert_eq!(store.prune(UnixNanos(11), 1).await.unwrap(), 1);
        assert_eq!(left(a).await, []);
        assert_eq!(left(b).await, [TraceId::from_u128(2)]);
    }
}
