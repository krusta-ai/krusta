//! Reading traces for `GET /v1/traces`: the [`TraceQuery`] trait and [`MemoryTraces`].

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::TraceExporter;
use krusta_core::id::{AgentId, RunId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::trace::{SpanRecord, TraceId, attr};
use krusta_core::{Error, Result};

/// Reads stored traces.
///
/// # Contract
///
/// - `list_traces` returns traces newest first (by root span start), filtered by the
///   `gen_ai.agent.name` attribute of any span when `agent` is set.
/// - `get_trace` returns `Ok(None)` for unknown ids, and spans ordered by start time.
#[async_trait]
pub trait TraceQuery: Send + Sync {
    /// Lists traces, newest first.
    async fn list_traces(
        &self,
        agent: Option<&AgentId>,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>>;
    /// Reads every span of a trace.
    async fn get_trace(&self, trace_id: &TraceId) -> Result<Option<TraceDetail>>;
}

/// In-process trace buffer: a [`TraceExporter`] that keeps the latest traces and a
/// [`TraceQuery`] that reads them. For `krusta dev` and the Studio.
///
/// ```
/// use krusta_server::MemoryTraces;
///
/// let traces = MemoryTraces::new(1000)?;
/// assert!(MemoryTraces::new(0).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub struct MemoryTraces {
    capacity: usize,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    /// Trace ids in arrival order of their first span; the oldest is evicted first.
    order: VecDeque<TraceId>,
    traces: HashMap<TraceId, StoredTrace>,
}

/// One trace's spans with its summary, kept up to date by `export` so that listing
/// traces never rescans spans.
struct StoredTrace {
    spans: Vec<SpanRecord>,
    summary: TraceSummary,
    /// Whether the span the summary was built from has a parent. A span without a
    /// parent always replaces one with a parent as the root.
    root_has_parent: bool,
}

impl StoredTrace {
    fn new(first: &SpanRecord) -> Self {
        let mut trace = Self {
            spans: Vec::new(),
            summary: TraceSummary {
                trace_id: first.trace_id.clone(),
                name: first.name.clone(),
                start_time_unix_nano: first.start_time_unix_nano,
                end_time_unix_nano: first.end_time_unix_nano,
                status: first.status.clone(),
                span_count: 0,
                agent_id: None,
                run_id: None,
            },
            root_has_parent: first.parent_span_id.is_some(),
        };
        trace.push(first);
        trace
    }

    /// Stores `span` and folds it into the summary. The root is the earliest span
    /// without a parent, or the earliest span when every span has one; on a tie the
    /// span that arrived first stays.
    fn push(&mut self, span: &SpanRecord) {
        if self.spans.len() >= MAX_SPANS_PER_TRACE {
            return;
        }
        let summary = &mut self.summary;
        let has_parent = span.parent_span_id.is_some();
        if (has_parent, span.start_time_unix_nano)
            < (self.root_has_parent, summary.start_time_unix_nano)
        {
            self.root_has_parent = has_parent;
            summary.name.clone_from(&span.name);
            summary.start_time_unix_nano = span.start_time_unix_nano;
            summary.end_time_unix_nano = span.end_time_unix_nano;
            summary.status = span.status.clone();
        }
        if summary.agent_id.is_none() {
            summary.agent_id =
                attr_str(span, attr::GEN_AI_AGENT_NAME).and_then(|a| AgentId::try_from(a).ok());
        }
        if summary.run_id.is_none() {
            summary.run_id =
                attr_str(span, attr::KRUSTA_RUN_ID).and_then(|r| RunId::try_from(r).ok());
        }
        self.spans.push(span.clone());
        summary.span_count = u32::try_from(self.spans.len()).unwrap_or(u32::MAX);
    }
}

impl std::fmt::Debug for MemoryTraces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryTraces")
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

impl MemoryTraces {
    /// Keeps at most `capacity` traces.
    ///
    /// # Errors
    ///
    /// `invalid_input` when `capacity` is zero.
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(Error::invalid_input(
                "the trace capacity must be at least 1",
            ));
        }
        Ok(Self::with_capacity(capacity))
    }

    /// Keeps at most `capacity` traces; `capacity` is not zero.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for MemoryTraces {
    /// Keeps at most 1000 traces.
    fn default() -> Self {
        Self::with_capacity(1000)
    }
}

/// Spans per trace kept at most, so one runaway trace cannot exhaust memory.
const MAX_SPANS_PER_TRACE: usize = 10_000;

#[async_trait]
impl TraceExporter for MemoryTraces {
    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        let mut inner = self.lock();
        for span in spans {
            if let Some(trace) = inner.traces.get_mut(&span.trace_id) {
                trace.push(span);
                continue;
            }
            inner.order.push_back(span.trace_id.clone());
            inner
                .traces
                .insert(span.trace_id.clone(), StoredTrace::new(span));
            while inner.order.len() > self.capacity {
                if let Some(old) = inner.order.pop_front() {
                    inner.traces.remove(&old);
                }
            }
        }
        Ok(())
    }
}

fn attr_str<'a>(span: &'a SpanRecord, key: &str) -> Option<&'a str> {
    span.attributes.get(key).and_then(serde_json::Value::as_str)
}

#[async_trait]
impl TraceQuery for MemoryTraces {
    async fn list_traces(
        &self,
        agent: Option<&AgentId>,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>> {
        let offset = match &page.cursor {
            Some(cursor) => cursor
                .parse::<usize>()
                .map_err(|err| Error::invalid_input("invalid cursor").with_source(err))?,
            None => 0,
        };
        // Only the cheap summary clones happen under the lock; sorting happens after it.
        let mut all: Vec<TraceSummary> = self
            .lock()
            .traces
            .values()
            .map(|t| &t.summary)
            .filter(|t| agent.is_none_or(|a| t.agent_id.as_ref() == Some(a)))
            .cloned()
            .collect();
        all.sort_by(|a, b| {
            b.start_time_unix_nano
                .cmp(&a.start_time_unix_nano)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
        });
        let limit = page.effective_limit();
        let total = all.len();
        let items: Vec<_> = all.into_iter().skip(offset).take(limit).collect();
        let end = offset.saturating_add(items.len());
        let next_cursor = (end < total).then(|| end.to_string());
        Ok(Page { items, next_cursor })
    }

    async fn get_trace(&self, trace_id: &TraceId) -> Result<Option<TraceDetail>> {
        let Some(mut spans) = self.lock().traces.get(trace_id).map(|t| t.spans.clone()) else {
            return Ok(None);
        };
        spans.sort_by_key(|s| s.start_time_unix_nano);
        Ok(Some(TraceDetail {
            trace_id: trace_id.clone(),
            spans,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::trace::{SpanId, SpanKind, SpanStatus, UnixNanos};
    use serde_json::Map;

    fn span(trace: &TraceId, id: u64, parent: Option<u64>, start: u64) -> SpanRecord {
        let mut attributes = Map::new();
        attributes.insert(attr::GEN_AI_AGENT_NAME.into(), "support".into());
        SpanRecord {
            trace_id: trace.clone(),
            span_id: SpanId::from_u64(id),
            parent_span_id: parent.map(SpanId::from_u64),
            name: format!("span {id}"),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(start + 10),
            status: SpanStatus::Ok,
            attributes,
        }
    }

    #[tokio::test]
    async fn passes_the_trace_exporter_suite() {
        krusta_testkit::trace::run_all(MemoryTraces::default).await;
    }

    #[tokio::test]
    async fn lists_newest_first_and_evicts_oldest() {
        let traces = MemoryTraces::new(2).unwrap();
        let a = TraceId::from_u128(0xa);
        let b = TraceId::from_u128(0xb);
        let c = TraceId::from_u128(0xc);
        traces
            .export(&[span(&a, 1, None, 1), span(&a, 2, Some(1), 2)])
            .await
            .unwrap();
        traces.export(&[span(&b, 3, None, 5)]).await.unwrap();
        traces.export(&[span(&c, 4, None, 9)]).await.unwrap();
        let page = traces
            .list_traces(None, &PageRequest::first(1))
            .await
            .unwrap();
        assert_eq!(page.items[0].trace_id, c);
        let next = PageRequest {
            limit: 10,
            cursor: page.next_cursor,
        };
        let rest = traces.list_traces(None, &next).await.unwrap();
        assert_eq!(rest.items.len(), 1);
        assert_eq!(rest.items[0].trace_id, b);
        assert!(traces.get_trace(&a).await.unwrap().is_none(), "evicted");
        let other = AgentId::try_from("other").unwrap();
        let none = traces
            .list_traces(Some(&other), &PageRequest::default())
            .await
            .unwrap();
        assert_eq!(none.items, vec![]);
    }

    #[test]
    fn a_zero_capacity_is_invalid_input() {
        let err = MemoryTraces::new(0).unwrap_err();
        assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
    }

    #[tokio::test]
    async fn summary_follows_spans_exported_out_of_order() {
        let traces = MemoryTraces::default();
        let t = TraceId::from_u128(0xd);
        let mut child = span(&t, 2, Some(1), 5);
        child
            .attributes
            .insert(attr::KRUSTA_RUN_ID.into(), "run_1".into());
        traces.export(&[child]).await.unwrap();
        let only_child = traces
            .list_traces(None, &PageRequest::default())
            .await
            .unwrap();
        assert_eq!(
            only_child.items[0].name, "span 2",
            "earliest span until a root arrives"
        );
        traces
            .export(&[span(&t, 1, None, 7), span(&t, 3, Some(1), 1)])
            .await
            .unwrap();
        let page = traces
            .list_traces(None, &PageRequest::default())
            .await
            .unwrap();
        let summary = &page.items[0];
        assert_eq!(
            summary.name, "span 1",
            "the span without a parent is the root"
        );
        assert_eq!(summary.start_time_unix_nano, UnixNanos(7));
        assert_eq!(summary.span_count, 3);
        assert_eq!(
            summary.agent_id,
            Some(AgentId::try_from("support").unwrap())
        );
        assert_eq!(summary.run_id, Some(RunId::try_from("run_1").unwrap()));
    }

    #[tokio::test]
    async fn the_first_root_stays_on_a_start_time_tie() {
        let traces = MemoryTraces::default();
        let t = TraceId::from_u128(0xe);
        traces
            .export(&[span(&t, 1, None, 3), span(&t, 2, None, 3)])
            .await
            .unwrap();
        let page = traces
            .list_traces(None, &PageRequest::default())
            .await
            .unwrap();
        assert_eq!(page.items[0].name, "span 1");
    }
}
