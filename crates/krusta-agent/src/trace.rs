//! Trace spans of a run, with the OpenTelemetry GenAI conventions (RFC 0004, Tracing).
//!
//! A [`RunTracer`] exists only when the agent has a
//! [`TraceExporter`](krusta_core::connector::TraceExporter). It opens the root
//! `invoke_agent` span when the run starts, records one `chat` span per model call and one
//! `execute_tool` span per tool call, buffers finished spans and exports them in one batch
//! when the run ends ([`RunTracer::end`]). A run that is dropped before it ends (a dropped
//! stream or `generate` future) closes its open spans with the error `cancelled` and
//! exports them from `Drop`, on the current Tokio runtime if there is one.

use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use krusta_core::Error;
use krusta_core::connector::{ModelInfo, TraceExporter};
use krusta_core::id::{AgentId, TenantId, ToolCallId, ToolName};
use krusta_core::run::{Run, Usage};
use krusta_core::trace::{
    SamplingContext, SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr,
};
use serde_json::{Map, Value};

/// Why a span failed, as [`span_error_status`] turns it into a status.
#[derive(Clone, Copy)]
pub(crate) enum SpanError<'a> {
    /// A model call failed.
    Model(&'a Error),
    /// A tool call failed or was rejected.
    Tool(&'a Error),
    /// The run failed.
    Run(&'a Error),
    /// `generate_as`'s final answer does not match the output schema; parsing stopped at
    /// `line` and `column`.
    InvalidOutput {
        /// Line where parsing stopped.
        line: usize,
        /// Column where parsing stopped.
        column: usize,
    },
    /// The run was dropped before it ended.
    Cancelled,
}

/// The single place where a span's error status is built. Spans carry error codes only,
/// never an error's message: messages can quote model output (a tool's invalid-arguments
/// error quotes the arguments, a provider may echo the request) or internals (hosts,
/// paths, queries).
fn span_error_status(error: SpanError<'_>) -> SpanStatus {
    let message = match error {
        SpanError::Model(err) => format!("model call failed: {}", err.code().as_str()),
        SpanError::Tool(err) => format!("tool failed: {}", err.code().as_str()),
        SpanError::Run(err) => format!("run failed: {}", err.code().as_str()),
        SpanError::InvalidOutput { line, column } => format!(
            "the model's answer does not match the output schema (line {line}, column {column})"
        ),
        SpanError::Cancelled => "cancelled".to_owned(),
    };
    SpanStatus::Error { message }
}

/// A span that started and has not ended yet.
struct OpenSpan {
    span_id: SpanId,
    parent_span_id: Option<SpanId>,
    name: String,
    kind: SpanKind,
    start: UnixNanos,
    attributes: Map<String, Value>,
}

impl OpenSpan {
    fn close(self, trace_id: &TraceId, status: SpanStatus) -> SpanRecord {
        SpanRecord {
            trace_id: trace_id.clone(),
            span_id: self.span_id,
            parent_span_id: self.parent_span_id,
            name: self.name,
            kind: self.kind,
            start_time_unix_nano: self.start,
            end_time_unix_nano: now(),
            status,
            attributes: self.attributes,
        }
    }
}

#[derive(Default)]
struct Spans {
    open: Vec<OpenSpan>,
    finished: Vec<SpanRecord>,
    /// Sum of the usage of every model call, reported on the root span.
    usage: Usage,
    /// `true` once [`RunTracer::end`] ran: `Drop` has nothing left to do.
    ended: bool,
}

/// Records the spans of one run. Shared (`Arc`) between the run state and the entry point
/// that ends the run, since `RunState::finish` consumes the state.
pub(crate) struct RunTracer {
    exporter: Arc<dyn TraceExporter>,
    trace_id: TraceId,
    root: SpanId,
    /// The run's tenant, put on every span so that trace readers can filter by it.
    tenant: TenantId,
    spans: Mutex<Spans>,
}

impl RunTracer {
    /// Opens the root `invoke_agent <agent>` span of `run`.
    pub(crate) fn start(exporter: Arc<dyn TraceExporter>, agent: &AgentId, run: &Run) -> Self {
        let root = span_id();
        let mut attributes = base_attributes("invoke_agent", SpanKind::Agent);
        attributes.insert(attr::GEN_AI_AGENT_NAME.into(), agent.as_str().into());
        attributes.insert(attr::KRUSTA_RUN_ID.into(), run.id.as_str().into());
        attributes.insert(attr::KRUSTA_TENANT_ID.into(), run.tenant_id.as_str().into());
        if let Some(thread) = &run.thread_id {
            attributes.insert(attr::GEN_AI_CONVERSATION_ID.into(), thread.as_str().into());
        }
        let open = OpenSpan {
            span_id: root.clone(),
            parent_span_id: None,
            name: format!("invoke_agent {agent}"),
            kind: SpanKind::Agent,
            start: now(),
            attributes,
        };
        Self {
            exporter,
            trace_id: trace_id(),
            root,
            tenant: run.tenant_id.clone(),
            spans: Mutex::new(Spans {
                open: vec![open],
                ..Spans::default()
            }),
        }
    }

    /// The trace's id.
    pub(crate) fn trace_id(&self) -> &TraceId {
        &self.trace_id
    }

    /// The root `invoke_agent` span's id.
    pub(crate) fn root_span_id(&self) -> &SpanId {
        &self.root
    }

    fn lock(&self) -> MutexGuard<'_, Spans> {
        self.spans.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Opens a child of the root span.
    fn open(&self, name: String, kind: SpanKind, mut attributes: Map<String, Value>) -> SpanId {
        attributes.insert(attr::KRUSTA_TENANT_ID.into(), self.tenant.as_str().into());
        let span_id = span_id();
        self.lock().open.push(OpenSpan {
            span_id: span_id.clone(),
            parent_span_id: Some(self.root.clone()),
            name,
            kind,
            start: now(),
            attributes,
        });
        span_id
    }

    /// Closes an open span with `status`, adding `attributes`. Does nothing for an unknown
    /// (already closed) span.
    fn close(&self, span_id: &SpanId, status: SpanStatus, attributes: Map<String, Value>) {
        let mut spans = self.lock();
        if let Some(index) = spans.open.iter().position(|s| s.span_id == *span_id) {
            let mut open = spans.open.swap_remove(index);
            open.attributes.extend(attributes);
            let record = open.close(&self.trace_id, status);
            spans.finished.push(record);
        }
    }

    /// Opens a `chat <model>` span for one model call.
    pub(crate) fn start_chat(&self, info: &ModelInfo) -> SpanId {
        let mut attributes = base_attributes("chat", SpanKind::Model);
        attributes.insert(
            attr::GEN_AI_PROVIDER_NAME.into(),
            info.provider.clone().into(),
        );
        attributes.insert(attr::GEN_AI_REQUEST_MODEL.into(), info.model.clone().into());
        self.open(format!("chat {}", info.model), SpanKind::Model, attributes)
    }

    /// Closes a `chat` span: `Ok` with the call's usage (also added to the run's total), or
    /// the error's code (see [`span_error_status`]).
    pub(crate) fn end_chat(&self, span_id: &SpanId, result: std::result::Result<Usage, &Error>) {
        match result {
            Ok(usage) => {
                self.lock().usage += usage;
                self.close(span_id, SpanStatus::Ok, usage_attributes(usage));
            }
            Err(err) => self.close(
                span_id,
                span_error_status(SpanError::Model(err)),
                Map::new(),
            ),
        }
    }

    /// Opens an `execute_tool <name>` span for one tool call.
    pub(crate) fn start_tool(&self, name: &ToolName, call_id: &ToolCallId) -> SpanId {
        let mut attributes = base_attributes("execute_tool", SpanKind::Tool);
        attributes.insert(attr::GEN_AI_TOOL_NAME.into(), name.as_str().into());
        attributes.insert(attr::GEN_AI_TOOL_CALL_ID.into(), call_id.as_str().into());
        self.open(format!("execute_tool {name}"), SpanKind::Tool, attributes)
    }

    /// Closes an `execute_tool` span: `Ok`, or the error's code (see
    /// [`span_error_status`]). The model's tool result keeps the full message.
    pub(crate) fn end_tool(&self, span_id: &SpanId, error: Option<&Error>) {
        let status = error.map_or(SpanStatus::Ok, |err| {
            span_error_status(SpanError::Tool(err))
        });
        self.close(span_id, status, Map::new());
    }

    /// Marks the root span of a `generate_as` run that completed with its fallback value
    /// (`krusta.output.fallback=true`). The attribute carries no answer text.
    pub(crate) fn record_output_fallback(&self) {
        let mut spans = self.lock();
        if let Some(root) = spans.open.iter_mut().find(|open| open.span_id == self.root) {
            root.attributes
                .insert(attr::KRUSTA_OUTPUT_FALLBACK.into(), Value::Bool(true));
        }
    }

    /// Ends the run: closes the root span with the run's outcome (see
    /// [`span_error_status`]; any span still open gets `cancelled`), then exports every
    /// span in one batch, which it returns. An export error is ignored: tracing never fails
    /// a run.
    pub(crate) async fn end(&self, error: Option<SpanError<'_>>) -> Vec<SpanRecord> {
        let status = error.map_or(SpanStatus::Ok, span_error_status);
        let batch = {
            let mut spans = self.lock();
            spans.ended = true;
            let usage = usage_attributes(spans.usage);
            close_all(&mut spans, &self.trace_id, &self.root, status, usage)
        };
        let _ = self.exporter.export(&batch).await;
        batch
    }

    /// Whether the exporter keeps this trace (RFC 0017, online scoring), asked with the
    /// root span as exported in `batch`, the batch [`end`](Self::end) returned.
    pub(crate) fn keeps(&self, batch: &[SpanRecord]) -> bool {
        let root = batch.iter().find(|span| span.span_id == self.root);
        self.exporter
            .keeps(&SamplingContext::new(&self.trace_id, root))
    }
}

impl Drop for RunTracer {
    /// A run dropped before [`end`](Self::end): closes every open span with `cancelled` and
    /// exports them on the current Tokio runtime, if any (otherwise they are dropped).
    fn drop(&mut self) {
        let spans = self.spans.get_mut().unwrap_or_else(PoisonError::into_inner);
        if spans.ended {
            return;
        }
        let usage = usage_attributes(spans.usage);
        let batch = close_all(
            spans,
            &self.trace_id,
            &self.root,
            span_error_status(SpanError::Cancelled),
            usage,
        );
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let exporter = Arc::clone(&self.exporter);
            drop(handle.spawn(async move {
                let _ = exporter.export(&batch).await;
            }));
        }
    }
}

/// Closes the root with `root_status` and `root_attributes`, every other open span with
/// `cancelled`, and returns all finished spans.
fn close_all(
    spans: &mut Spans,
    trace_id: &TraceId,
    root: &SpanId,
    root_status: SpanStatus,
    root_attributes: Map<String, Value>,
) -> Vec<SpanRecord> {
    let mut batch = std::mem::take(&mut spans.finished);
    let mut root_span = None;
    for open in spans.open.drain(..) {
        if open.span_id == *root {
            root_span = Some(open);
        } else {
            batch.push(open.close(trace_id, span_error_status(SpanError::Cancelled)));
        }
    }
    if let Some(mut open) = root_span {
        open.attributes.extend(root_attributes);
        batch.push(open.close(trace_id, root_status));
    }
    batch
}

fn base_attributes(operation: &str, kind: SpanKind) -> Map<String, Value> {
    let mut attributes = Map::new();
    attributes.insert(attr::GEN_AI_OPERATION_NAME.into(), operation.into());
    attributes.insert(attr::KRUSTA_SPAN_KIND.into(), kind.as_str().into());
    attributes
}

fn usage_attributes(usage: Usage) -> Map<String, Value> {
    let mut attributes = Map::new();
    attributes.insert(
        attr::GEN_AI_USAGE_INPUT_TOKENS.into(),
        usage.input_tokens.into(),
    );
    attributes.insert(
        attr::GEN_AI_USAGE_OUTPUT_TOKENS.into(),
        usage.output_tokens.into(),
    );
    attributes
}

/// The current time.
fn now() -> UnixNanos {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    UnixNanos(nanos)
}

/// 64 random-enough bits, never 0 (an invalid id in OpenTelemetry).
///
/// Same approach as `krusta_core`'s ids: `RandomState` is randomly seeded by the standard
/// library, and a process-wide counter plus the clock make each value distinct. Not a
/// secret.
fn random_u64() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    hasher.write_u64(now().0);
    hasher.finish().max(1)
}

/// A new random trace id.
fn trace_id() -> TraceId {
    TraceId::from_u128(u128::from(random_u64()) << 64 | u128::from(random_u64()))
}

/// A new random span id.
fn span_id() -> SpanId {
    SpanId::from_u64(random_u64())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_ids_are_distinct() {
        let traces: Vec<String> = (0..100).map(|_| trace_id().into()).collect();
        let spans: Vec<String> = (0..100).map(|_| span_id().into()).collect();
        let distinct: std::collections::HashSet<_> = traces.iter().chain(&spans).collect();
        assert_eq!(distinct.len(), 200);
    }
}
