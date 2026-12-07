//! [`TraceStore`] for [`PostgresStore`] (RFC 0013): spans in `krusta_spans`, one summary
//! row per trace in `krusta_traces`.
//!
//! Summaries are computed in Rust with [`krusta_core::observe::summarize`] on every write
//! to a trace, so they follow the shared rules exactly. Filters are translated to SQL
//! (attribute keys and values are always bound as parameters). Aggregation is not
//! implemented yet and answers `unsupported` (issue #57 tracks aggregation in SQL).

use std::collections::{BTreeMap, HashMap};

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
use krusta_core::trace::{SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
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
        // Postgres stores no NUL character, so a value holding one equals nothing (and
        // binding it would fail).
        ScalarValue::String(text) if text.as_str().contains('\0') => {
            sql.push("false");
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
        FilterOp::Contains { text } if text.as_str().contains('\0') => {
            sql.push("false");
        }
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
        match value {
            // Postgres stores no NUL character: nothing matches.
            Some(value) if value.contains('\0') => {
                sql.push(" AND false");
            }
            Some(value) => {
                column(sql, name, "=");
                sql.bind(value.to_owned(), "text");
            }
            None => {}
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

/// Most spans one `INSERT` writes (RFC 0013).
const INSERT_CHUNK: usize = 500;

/// Whether `value` holds U+0000 anywhere, which Postgres `text` and `jsonb` cannot store.
fn has_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(has_nul),
        Value::Object(map) => map.iter().any(|(k, v)| k.contains('\0') || has_nul(v)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

/// Refuses spans Postgres cannot store: a NUL character in the name, the status message
/// or an attribute (RFC 0003: a backend that cannot follow the contract says so).
fn check_storable(spans: &[SpanRecord]) -> Result<()> {
    let nul = spans.iter().any(|span| {
        span.name.contains('\0')
            || matches!(&span.status, SpanStatus::Error { message } if message.contains('\0'))
            || span
                .attributes
                .iter()
                .any(|(k, v)| k.contains('\0') || has_nul(v))
    });
    if nul {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Postgres cannot store a NUL character in a span name, status or attribute",
        ));
    }
    Ok(())
}

/// The columns of the spans of one `INSERT`, one array per column.
#[derive(Default)]
struct SpanColumns {
    span_id: Vec<String>,
    seq: Vec<i64>,
    parent_span_id: Vec<Option<String>>,
    name: Vec<String>,
    kind: Vec<String>,
    status: Vec<String>,
    start_ns: Vec<i64>,
    end_ns: Vec<i64>,
    duration_ns: Vec<i64>,
    agent_id: Vec<Option<String>>,
    model: Vec<Option<String>>,
    provider: Vec<Option<String>>,
    tool: Vec<Option<String>>,
    run_id: Vec<Option<String>>,
    thread_id: Vec<Option<String>>,
    project_id: Vec<Option<String>>,
    input_tokens: Vec<Option<i64>>,
    output_tokens: Vec<Option<i64>>,
    attributes: Vec<Json<Map<String, Value>>>,
    record: Vec<Json<SpanRecord>>,
}

impl SpanColumns {
    fn push(&mut self, span: &SpanRecord, seq: i64) -> Result<()> {
        let a = &span.attributes;
        let duration = span
            .end_time_unix_nano
            .0
            .saturating_sub(span.start_time_unix_nano.0);
        self.span_id.push(span.span_id.as_str().to_owned());
        self.seq.push(seq);
        self.parent_span_id
            .push(span.parent_span_id.as_ref().map(|p| p.as_str().to_owned()));
        self.name.push(span.name.clone());
        self.kind.push(span.kind.as_str().to_owned());
        self.status.push(status_name(&span.status).to_owned());
        self.start_ns.push(ns(span.start_time_unix_nano)?);
        self.end_ns.push(ns(span.end_time_unix_nano)?);
        self.duration_ns.push(ns(UnixNanos(duration))?);
        self.agent_id.push(attr_text(a, attr::GEN_AI_AGENT_NAME));
        self.model.push(attr_text(a, attr::GEN_AI_REQUEST_MODEL));
        self.provider.push(attr_text(a, attr::GEN_AI_PROVIDER_NAME));
        self.tool.push(attr_text(a, attr::GEN_AI_TOOL_NAME));
        self.run_id.push(attr_text(a, attr::KRUSTA_RUN_ID));
        self.thread_id
            .push(attr_text(a, attr::GEN_AI_CONVERSATION_ID));
        self.project_id.push(attr_text(a, PROJECT_ID));
        self.input_tokens.push(
            a.get(attr::GEN_AI_USAGE_INPUT_TOKENS)
                .and_then(Value::as_i64),
        );
        self.output_tokens.push(
            a.get(attr::GEN_AI_USAGE_OUTPUT_TOKENS)
                .and_then(Value::as_i64),
        );
        self.attributes.push(Json(a.clone()));
        self.record.push(Json(span.clone()));
        Ok(())
    }
}

/// Upserts `columns` (spans of one trace, each span id once) in one statement.
async fn insert_spans(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    trace: &TraceId,
    c: &SpanColumns,
) -> Result<()> {
    let statement = tx
        .prepare_cached(
            "INSERT INTO krusta_spans (tenant_id, trace_id, span_id, seq, parent_span_id, name,
                 kind, status, start_ns, end_ns, duration_ns, agent_id, model, provider, tool,
                 run_id, thread_id, project_id, input_tokens, output_tokens, attributes, record)
             SELECT $1::text, $2::text, u.* FROM unnest($3::text[], $4::bigint[], $5::text[],
                 $6::text[], $7::text[], $8::text[], $9::bigint[], $10::bigint[], $11::bigint[],
                 $12::text[], $13::text[], $14::text[], $15::text[], $16::text[], $17::text[],
                 $18::text[], $19::bigint[], $20::bigint[], $21::jsonb[], $22::json[]) AS u
             ON CONFLICT (tenant_id, trace_id, span_id) DO UPDATE SET
                 parent_span_id = EXCLUDED.parent_span_id, name = EXCLUDED.name,
                 kind = EXCLUDED.kind, status = EXCLUDED.status, start_ns = EXCLUDED.start_ns,
                 end_ns = EXCLUDED.end_ns, duration_ns = EXCLUDED.duration_ns,
                 agent_id = EXCLUDED.agent_id, model = EXCLUDED.model,
                 provider = EXCLUDED.provider, tool = EXCLUDED.tool, run_id = EXCLUDED.run_id,
                 thread_id = EXCLUDED.thread_id, project_id = EXCLUDED.project_id,
                 input_tokens = EXCLUDED.input_tokens, output_tokens = EXCLUDED.output_tokens,
                 attributes = EXCLUDED.attributes, record = EXCLUDED.record",
        )
        .await
        .map_err(db_error)?;
    tx.execute(
        &statement,
        &[
            &tenant.as_str(),
            &trace.as_str(),
            &c.span_id,
            &c.seq,
            &c.parent_span_id,
            &c.name,
            &c.kind,
            &c.status,
            &c.start_ns,
            &c.end_ns,
            &c.duration_ns,
            &c.agent_id,
            &c.model,
            &c.provider,
            &c.tool,
            &c.run_id,
            &c.thread_id,
            &c.project_id,
            &c.input_tokens,
            &c.output_tokens,
            &c.attributes,
            &c.record,
        ],
    )
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Writes the spans of one trace and recomputes its summary row.
///
/// It first creates or locks the trace's `krusta_traces` row (a placeholder for a new
/// trace, replaced before commit): writers of one trace, and `prune` (which skips locked
/// rows), are serialized on that row lock, which lives on the row rather than in the
/// shared lock table. Callers lock traces in trace id order, so writers never deadlock.
async fn write_trace(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    trace: &TraceId,
    spans: &[&SpanRecord],
) -> Result<()> {
    let ids = (&tenant.as_str(), &trace.as_str());
    tx.execute(
        "INSERT INTO krusta_traces (tenant_id, trace_id, root_span_id, start_ns, summary,
             truncated)
         VALUES ($1, $2, '', 0, 'null'::jsonb, false)
         ON CONFLICT (tenant_id, trace_id) DO UPDATE SET truncated = krusta_traces.truncated",
        &[ids.0, ids.1],
    )
    .await
    .map_err(db_error)?;
    let latest = last_copies(spans);
    let span_ids: Vec<&str> = latest.iter().map(|s| s.span_id.as_str()).collect();
    let existing: HashMap<String, i64> = tx
        .query(
            "SELECT span_id, seq FROM krusta_spans
             WHERE tenant_id = $1 AND trace_id = $2 AND span_id = ANY($3::text[])",
            &[ids.0, ids.1, &span_ids],
        )
        .await
        .map_err(db_error)?
        .iter()
        .map(|row| Ok((get(row, 0)?, get(row, 1)?)))
        .collect::<Result<_>>()?;
    let row = tx
        .query_one(
            "SELECT COUNT(*) FROM krusta_spans WHERE tenant_id = $1 AND trace_id = $2",
            &[ids.0, ids.1],
        )
        .await
        .map_err(db_error)?;
    let mut count: i64 = get(&row, 0)?;
    let mut truncated = false;
    let mut chunk = SpanColumns::default();
    for span in latest {
        let seq = if let Some(&seq) = existing.get(span.span_id.as_str()) {
            seq
        } else if usize::try_from(count).unwrap_or(usize::MAX) >= MAX_TRACE_SPANS {
            truncated = true;
            continue;
        } else {
            count += 1;
            count - 1
        };
        chunk.push(span, seq)?;
        if chunk.span_id.len() == INSERT_CHUNK {
            insert_spans(tx, tenant, trace, &chunk).await?;
            chunk = SpanColumns::default();
        }
    }
    if !chunk.span_id.is_empty() {
        insert_spans(tx, tenant, trace, &chunk).await?;
    }
    refresh_summary(tx, tenant, trace, truncated).await
}

/// Each span id once, at its first position, holding its last copy: a rewrite in the
/// same batch replaces the span, as in the reference store.
fn last_copies<'a>(spans: &[&'a SpanRecord]) -> Vec<&'a SpanRecord> {
    let mut latest: Vec<&SpanRecord> = Vec::with_capacity(spans.len());
    let mut position: HashMap<&str, usize> = HashMap::with_capacity(spans.len());
    for span in spans {
        if let Some(&i) = position.get(span.span_id.as_str()) {
            latest[i] = span;
        } else {
            position.insert(span.span_id.as_str(), latest.len());
            latest.push(span);
        }
    }
    latest
}

/// Recomputes the summary row of a trace from its spans (the row is locked).
async fn refresh_summary(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    trace: &TraceId,
    truncated: bool,
) -> Result<()> {
    let ids = (&tenant.as_str(), &trace.as_str());
    let rows = tx
        .query(
            "SELECT record FROM krusta_spans WHERE tenant_id = $1 AND trace_id = $2
             ORDER BY seq",
            &[ids.0, ids.1],
        )
        .await
        .map_err(db_error)?;
    let all = rows
        .iter()
        .map(|row| get::<Json<SpanRecord>>(row, 0).map(|Json(span)| span))
        .collect::<Result<Vec<_>>>()?;
    let (Some(root), Some(summary)) = (trace_root(&all), summarize(&all)) else {
        // The trace holds at least the spans just written, so this is a bug; the error
        // rolls back the placeholder row.
        return Err(Error::new(
            ErrorCode::Internal,
            "a written trace has no spans to summarize",
        ));
    };
    tx.execute(
        "UPDATE krusta_traces SET root_span_id = $3, start_ns = $4, summary = $5,
             truncated = truncated OR $6
         WHERE tenant_id = $1 AND trace_id = $2",
        &[
            ids.0,
            ids.1,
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
        check_storable(spans)?;
        if spans.is_empty() {
            return Ok(());
        }
        // Sorted by trace id, so concurrent writers lock traces in one order and never
        // deadlock.
        let mut by_trace: BTreeMap<&TraceId, Vec<&SpanRecord>> = BTreeMap::new();
        for span in spans {
            by_trace.entry(&span.trace_id).or_default().push(span);
        }
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        for (trace, spans) in &by_trace {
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
            // The first bound alone lets the index skip earlier pages.
            sql.push(" AND t.start_ns <= ")
                .bind(start, "bigint")
                .push(" AND (t.start_ns < ")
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
            // The first bound alone lets the index skip earlier pages.
            sql.push(" AND s.start_ns <= ")
                .bind(start, "bigint")
                .push(" AND (s.start_ns < ")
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
