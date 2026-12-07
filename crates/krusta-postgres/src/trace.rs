//! [`TraceStore`] for [`PostgresStore`] (RFC 0013): spans in `krusta_spans`, one summary
//! row per trace in `krusta_traces`.
//!
//! Summaries are computed in Rust with [`krusta_core::observe::summarize`] on every write
//! to a trace, so they follow the shared rules exactly. Filters are translated to SQL
//! (attribute keys and values are always bound as parameters). Aggregation is not
//! implemented yet and answers `unsupported` (issue #57 tracks aggregation in SQL).

use std::collections::BTreeMap;

use async_trait::async_trait;
use deadpool_postgres::Transaction;
use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::{MAX_TRACE_SPANS, TraceStore};
use krusta_core::id::{AgentId, RunId, TenantId, ThreadId, ToolName};
use krusta_core::observe::{
    AttributeFilter, FilterOp, FilterText, ScalarValue, SpanFilter, StatusFilter, TraceFilter,
    check_write, summarize, trace_root,
};
use krusta_core::page::{Page, PageRequest, SpanCursor, TraceCursor};
use krusta_core::trace::{SpanId, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Map, Value};
use tokio_postgres::types::{Json, ToSql};

use crate::{PostgresStore, db_error, get, pool_error};

/// Attribute holding the project of a span (RFC 0011).
const PROJECT_ID: &str = "krusta.project.id";

/// A SQL fragment and its parameters, numbered `$1`, `$2`, ... in order.
#[derive(Default)]
struct Sql {
    text: String,
    params: Vec<Box<dyn ToSql + Sync + Send>>,
}

impl Sql {
    fn push(&mut self, text: &str) -> &mut Self {
        self.text.push_str(text);
        self
    }

    /// Appends `$n::<cast>` and binds `value` to it. The cast tells Postgres the type,
    /// which it cannot always infer (inside `->` or `strpos`, for example).
    fn bind(&mut self, value: impl ToSql + Sync + Send + 'static, cast: &str) -> &mut Self {
        self.params.push(Box::new(value));
        self.text.push('$');
        self.text.push_str(&self.params.len().to_string());
        self.text.push_str("::");
        self.text.push_str(cast);
        self
    }

    fn params(&self) -> Vec<&(dyn ToSql + Sync)> {
        self.params
            .iter()
            .map(|p| &**p as &(dyn ToSql + Sync))
            .collect()
    }
}

/// A time as Postgres stores it. `check_write`, `TimeRange` and the cursors keep every
/// time at or below `i64::MAX`, so this only fails on a bug.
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

/// `<alias>.attributes -> $n`: the attribute as `jsonb` (SQL `NULL` when absent).
fn value(sql: &mut Sql, alias: &str, key: &str) {
    sql.push("(")
        .push(alias)
        .push(".attributes -> ")
        .bind(key.to_owned(), "text")
        .push(")");
}

fn json_type(sql: &mut Sql, alias: &str, key: &str) {
    sql.push("jsonb_typeof");
    value(sql, alias, key);
}

/// The attribute as `float8` when it is a JSON number, `NULL` otherwise. `CASE` makes
/// sure the cast never runs on a string.
fn number(sql: &mut Sql, alias: &str, key: &str) {
    sql.push("(CASE WHEN ");
    json_type(sql, alias, key);
    sql.push(" = 'number' THEN (")
        .push(alias)
        .push(".attributes ->> ")
        .bind(key.to_owned(), "text")
        .push(")::float8 END)");
}

/// Type-strict equality with a scalar; numbers compare as `float8`.
fn scalar_eq(sql: &mut Sql, alias: &str, key: &str, scalar: &ScalarValue) {
    sql.push("(");
    match scalar {
        ScalarValue::Bool(b) => {
            value(sql, alias, key);
            sql.push(" = to_jsonb(").bind(*b, "boolean").push(")");
        }
        ScalarValue::Number(n) => {
            number(sql, alias, key);
            sql.push(" = ")
                .bind(n.as_f64().unwrap_or(f64::NAN), "float8");
        }
        ScalarValue::String(text) => {
            value(sql, alias, key);
            sql.push(" = to_jsonb(")
                .bind(text.as_str().to_owned(), "text")
                .push(")");
        }
    }
    sql.push(")");
}

/// Present and not JSON `null`.
fn present(sql: &mut Sql, alias: &str, key: &str) {
    sql.push("COALESCE(");
    json_type(sql, alias, key);
    sql.push(", 'null') <> 'null'");
}

fn numeric(sql: &mut Sql, alias: &str, key: &str, op: &str, bound: f64) {
    sql.push("(");
    number(sql, alias, key);
    sql.push(" ")
        .push(op)
        .push(" ")
        .bind(bound, "float8")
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
            sql.push(" AND NOT COALESCE(");
            scalar_eq(sql, alias, key, value);
            sql.push(", false))");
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
            sql.push(" = 'string' AND strpos(")
                .push(alias)
                .push(".attributes ->> ")
                .bind(key.to_owned(), "text")
                .push(", ")
                .bind(text.as_str().to_owned(), "text")
                .push(") > 0)");
        }
        // A filter added to krusta-core that this backend does not know yet matches
        // nothing rather than everything.
        _ => {
            sql.push("false");
        }
    }
}

/// Appends ` AND <condition>` for each set field of `filter`, on the spans table `alias`.
fn span_conditions(sql: &mut Sql, alias: &str, filter: &SpanFilter) -> Result<()> {
    let column = |sql: &mut Sql, name: &str, op: &str| {
        sql.push(" AND ")
            .push(alias)
            .push(".")
            .push(name)
            .push(" ")
            .push(op)
            .push(" ");
    };
    if let Some(start) = filter.time.start() {
        column(sql, "start_ns", ">=");
        sql.bind(ns(start)?, "bigint");
    }
    if let Some(end) = filter.time.end() {
        column(sql, "start_ns", "<");
        sql.bind(ns(end)?, "bigint");
    }
    if !filter.kinds.is_empty() {
        let kinds: Vec<String> = filter.kinds.iter().map(|k| k.as_str().to_owned()).collect();
        column(sql, "kind", "=");
        sql.push("ANY(").bind(kinds, "text[]").push(")");
    }
    if let Some(status) = filter.status {
        match status_filter_name(status) {
            Some(name) => {
                column(sql, "status", "=");
                sql.bind(name.to_owned(), "text");
            }
            None => {
                sql.push(" AND false");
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
            column(sql, name, "=");
            sql.bind(value.to_owned(), "text");
        }
    }
    if let Some(min) = filter.min_duration_nano {
        // Stored durations are at most `i64::MAX`, so a larger minimum matches nothing.
        match i64::try_from(min.0) {
            Ok(min) => {
                column(sql, "duration_ns", ">=");
                sql.bind(min, "bigint");
            }
            Err(_) => {
                sql.push(" AND false");
            }
        }
    }
    for attribute in &filter.attributes {
        attribute_condition(sql, alias, attribute);
    }
    Ok(())
}

fn attr_text(attributes: &Map<String, Value>, key: &str) -> Option<String> {
    attributes
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Inserts or replaces one span; a new span of a trace that already holds
/// [`MAX_TRACE_SPANS`] is dropped. `count` is the number of spans the trace holds, kept
/// up to date; returns whether the span was dropped.
async fn upsert_span(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    span: &SpanRecord,
    count: &mut i64,
) -> Result<bool> {
    let trace = span.trace_id.as_str();
    let existing = tx
        .query_opt(
            "SELECT seq FROM krusta_spans
             WHERE tenant_id = $1 AND trace_id = $2 AND span_id = $3",
            &[&tenant.as_str(), &trace, &span.span_id.as_str()],
        )
        .await
        .map_err(db_error)?;
    let seq: i64 = if let Some(row) = existing {
        get(&row, 0)?
    } else {
        if usize::try_from(*count).unwrap_or(usize::MAX) >= MAX_TRACE_SPANS {
            return Ok(true);
        }
        *count += 1;
        *count - 1
    };
    let a = &span.attributes;
    let duration = span
        .end_time_unix_nano
        .0
        .saturating_sub(span.start_time_unix_nano.0);
    let params: [&(dyn ToSql + Sync); 22] = [
        &tenant.as_str(),
        &trace,
        &span.span_id.as_str(),
        &seq,
        &span.parent_span_id.as_ref().map(SpanId::as_str),
        &span.name,
        &span.kind.as_str(),
        &status_name(&span.status),
        &ns(span.start_time_unix_nano)?,
        &ns(span.end_time_unix_nano)?,
        &ns(UnixNanos(duration))?,
        &attr_text(a, attr::GEN_AI_AGENT_NAME),
        &attr_text(a, attr::GEN_AI_REQUEST_MODEL),
        &attr_text(a, attr::GEN_AI_PROVIDER_NAME),
        &attr_text(a, attr::GEN_AI_TOOL_NAME),
        &attr_text(a, attr::KRUSTA_RUN_ID),
        &attr_text(a, attr::GEN_AI_CONVERSATION_ID),
        &attr_text(a, PROJECT_ID),
        &a.get(attr::GEN_AI_USAGE_INPUT_TOKENS)
            .and_then(Value::as_i64),
        &a.get(attr::GEN_AI_USAGE_OUTPUT_TOKENS)
            .and_then(Value::as_i64),
        &Json(a),
        &Json(span),
    ];
    tx.execute(
        "INSERT INTO krusta_spans (tenant_id, trace_id, span_id, seq, parent_span_id, name,
             kind, status, start_ns, end_ns, duration_ns, agent_id, model, provider, tool,
             run_id, thread_id, project_id, input_tokens, output_tokens, attributes, record)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
             $18, $19, $20, $21, $22)
         ON CONFLICT (tenant_id, trace_id, span_id) DO UPDATE SET
             parent_span_id = EXCLUDED.parent_span_id, name = EXCLUDED.name,
             kind = EXCLUDED.kind, status = EXCLUDED.status, start_ns = EXCLUDED.start_ns,
             end_ns = EXCLUDED.end_ns, duration_ns = EXCLUDED.duration_ns,
             agent_id = EXCLUDED.agent_id, model = EXCLUDED.model,
             provider = EXCLUDED.provider, tool = EXCLUDED.tool, run_id = EXCLUDED.run_id,
             thread_id = EXCLUDED.thread_id, project_id = EXCLUDED.project_id,
             input_tokens = EXCLUDED.input_tokens, output_tokens = EXCLUDED.output_tokens,
             attributes = EXCLUDED.attributes, record = EXCLUDED.record",
        &params,
    )
    .await
    .map_err(db_error)?;
    Ok(false)
}

/// Writes the spans of one trace and recomputes its summary row. The caller holds the
/// trace's lock.
async fn write_trace(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    trace: &TraceId,
    spans: &[&SpanRecord],
) -> Result<()> {
    let row = tx
        .query_one(
            "SELECT COUNT(*) FROM krusta_spans WHERE tenant_id = $1 AND trace_id = $2",
            &[&tenant.as_str(), &trace.as_str()],
        )
        .await
        .map_err(db_error)?;
    let mut count: i64 = get(&row, 0)?;
    let mut truncated = false;
    for span in spans {
        truncated |= upsert_span(tx, tenant, span, &mut count).await?;
    }
    let rows = tx
        .query(
            "SELECT record FROM krusta_spans WHERE tenant_id = $1 AND trace_id = $2
             ORDER BY seq",
            &[&tenant.as_str(), &trace.as_str()],
        )
        .await
        .map_err(db_error)?;
    let all = rows
        .iter()
        .map(|row| get::<Json<SpanRecord>>(row, 0).map(|Json(span)| span))
        .collect::<Result<Vec<_>>>()?;
    let (Some(root), Some(summary)) = (trace_root(&all), summarize(&all)) else {
        return Ok(());
    };
    tx.execute(
        "INSERT INTO krusta_traces (tenant_id, trace_id, root_span_id, start_ns, summary,
             truncated)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (tenant_id, trace_id) DO UPDATE SET
             root_span_id = EXCLUDED.root_span_id, start_ns = EXCLUDED.start_ns,
             summary = EXCLUDED.summary,
             truncated = krusta_traces.truncated OR EXCLUDED.truncated",
        &[
            &tenant.as_str(),
            &trace.as_str(),
            &root.span_id.as_str(),
            &ns(root.start_time_unix_nano)?,
            &Json(&summary),
            &truncated,
        ],
    )
    .await
    .map_err(db_error)?;
    Ok(())
}

fn check_limit(page: &PageRequest) -> Result<()> {
    if page.limit == 0 {
        return Err(Error::invalid_input("a page limit must be at least 1"));
    }
    Ok(())
}

impl PostgresStore {
    /// Runs `sql` and reads column 0 of every row as JSON.
    async fn query_json<T>(&self, sql: &Sql) -> Result<Vec<T>>
    where
        Json<T>: for<'a> tokio_postgres::types::FromSql<'a>,
    {
        let client = self.pool().get().await.map_err(pool_error)?;
        let rows = client
            .query(&sql.text, &sql.params())
            .await
            .map_err(db_error)?;
        rows.iter()
            .map(|row| get::<Json<T>>(row, 0).map(|Json(value)| value))
            .collect()
    }
}

#[async_trait]
impl TraceStore for PostgresStore {
    async fn write_spans(&self, tenant: &TenantId, spans: &[SpanRecord]) -> Result<()> {
        check_write(tenant, spans)?;
        if spans.is_empty() {
            return Ok(());
        }
        // Sorted by trace id, so concurrent writers take the trace locks in one order and
        // never deadlock.
        let mut by_trace: BTreeMap<&TraceId, Vec<&SpanRecord>> = BTreeMap::new();
        for span in spans {
            by_trace.entry(&span.trace_id).or_default().push(span);
        }
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        for (trace, spans) in &by_trace {
            // Serializes writers of one trace until commit: `seq` and the summary are
            // computed from the spans already there.
            tx.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1 || '/' || $2, 0))",
                &[&tenant.as_str(), &trace.as_str()],
            )
            .await
            .map_err(db_error)?;
            write_trace(&tx, tenant, trace, spans).await?;
        }
        tx.commit().await.map_err(db_error)
    }

    async fn get_trace(
        &self,
        tenant: &TenantId,
        trace_id: &TraceId,
    ) -> Result<Option<TraceDetail>> {
        let client = self.pool().get().await.map_err(pool_error)?;
        let Some(row) = client
            .query_opt(
                "SELECT truncated FROM krusta_traces WHERE tenant_id = $1 AND trace_id = $2",
                &[&tenant.as_str(), &trace_id.as_str()],
            )
            .await
            .map_err(db_error)?
        else {
            return Ok(None);
        };
        let truncated: bool = get(&row, 0)?;
        let limit = i64::try_from(MAX_TRACE_SPANS).unwrap_or(i64::MAX);
        let rows = client
            .query(
                "SELECT record FROM krusta_spans WHERE tenant_id = $1 AND trace_id = $2
                 ORDER BY start_ns, span_id LIMIT $3",
                &[&tenant.as_str(), &trace_id.as_str(), &limit],
            )
            .await
            .map_err(db_error)?;
        let spans = rows
            .iter()
            .map(|row| get::<Json<SpanRecord>>(row, 0).map(|Json(span)| span))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(TraceDetail {
            trace_id: trace_id.clone(),
            spans,
            truncated,
        }))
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
        .bind(tenant.as_str().to_owned(), "text");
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
            // A row comparison cannot mix directions (start descending, id ascending), so
            // the tie is spelled out.
            let start = ns(cursor.start)?;
            sql.push(" AND (t.start_ns < ")
                .bind(start, "bigint")
                .push(" OR (t.start_ns = ")
                .bind(start, "bigint")
                .push(" AND t.trace_id > ")
                .bind(cursor.trace_id.as_str().to_owned(), "text")
                .push("))");
        }
        sql.push(" ORDER BY t.start_ns DESC, t.trace_id LIMIT ")
            .bind(page.limit_plus_one(), "bigint");
        let rows: Vec<TraceSummary> = self.query_json(&sql).await?;
        let (items, next_cursor) = page.split_overfetch(rows, |summary| {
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
            .bind(tenant.as_str().to_owned(), "text");
        span_conditions(&mut sql, "s", filter)?;
        if let Some(cursor) = &after {
            let start = ns(cursor.start)?;
            let trace = cursor.trace_id.as_str().to_owned();
            sql.push(" AND (s.start_ns < ")
                .bind(start, "bigint")
                .push(" OR (s.start_ns = ")
                .bind(start, "bigint")
                .push(" AND (s.trace_id, s.span_id) > (")
                .bind(trace, "text")
                .push(", ")
                .bind(cursor.span_id.as_str().to_owned(), "text")
                .push(")))");
        }
        sql.push(" ORDER BY s.start_ns DESC, s.trace_id, s.span_id LIMIT ")
            .bind(page.limit_plus_one(), "bigint");
        let rows: Vec<SpanRecord> = self.query_json(&sql).await?;
        let (items, next_cursor) = page.split_overfetch(rows, |span| {
            SpanCursor {
                start: span.start_time_unix_nano,
                trace_id: span.trace_id.clone(),
                span_id: span.span_id.clone(),
            }
            .to_string()
        });
        Ok(Page { items, next_cursor })
    }

    async fn prune(&self, before: UnixNanos, limit: u32) -> Result<u64> {
        if limit == 0 {
            return Err(Error::invalid_input("a prune limit must be at least 1"));
        }
        let limit = i64::from(limit);
        // Stored starts are at most `i64::MAX`: a larger `before` prunes every trace. The
        // two queries differ in text, so the common one keeps its index range scan.
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        let rows = match i64::try_from(before.0) {
            Ok(before) => {
                tx.query(
                    "SELECT tenant_id, trace_id FROM krusta_traces WHERE start_ns < $1
                     ORDER BY start_ns, tenant_id, trace_id LIMIT $2
                     FOR UPDATE SKIP LOCKED",
                    &[&before, &limit],
                )
                .await
            }
            Err(_) => {
                tx.query(
                    "SELECT tenant_id, trace_id FROM krusta_traces
                     ORDER BY start_ns, tenant_id, trace_id LIMIT $1
                     FOR UPDATE SKIP LOCKED",
                    &[&limit],
                )
                .await
            }
        }
        .map_err(db_error)?;
        let mut tenants: Vec<String> = Vec::with_capacity(rows.len());
        let mut traces: Vec<String> = Vec::with_capacity(rows.len());
        for row in &rows {
            tenants.push(get(row, 0)?);
            traces.push(get(row, 1)?);
        }
        tx.execute(
            "DELETE FROM krusta_spans s USING unnest($1::text[], $2::text[]) AS o(tenant_id, trace_id)
             WHERE s.tenant_id = o.tenant_id AND s.trace_id = o.trace_id",
            &[&tenants, &traces],
        )
        .await
        .map_err(db_error)?;
        let deleted = tx
            .execute(
                "DELETE FROM krusta_traces t USING unnest($1::text[], $2::text[]) AS o(tenant_id, trace_id)
                 WHERE t.tenant_id = o.tenant_id AND t.trace_id = o.trace_id",
                &[&tenants, &traces],
            )
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(deleted)
    }
}
