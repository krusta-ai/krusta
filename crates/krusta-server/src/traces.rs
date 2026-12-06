//! Reading traces for `GET /v1/traces`: the [`TraceQuery`] trait and [`MemoryTraces`].

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::TraceExporter;
use krusta_core::id::{AgentId, RunId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::trace::{SpanRecord, attr};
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
    async fn get_trace(&self, trace_id: &str) -> Result<Option<TraceDetail>>;
}

/// In-process trace buffer: a [`TraceExporter`] that keeps the latest traces and a
/// [`TraceQuery`] that reads them. For `krusta dev` and the Studio.
///
/// ```
/// use krusta_server::MemoryTraces;
///
/// let traces = MemoryTraces::new(1000);
/// ```
pub struct MemoryTraces {
    capacity: usize,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    /// Trace ids in arrival order of their first span; the oldest is evicted first.
    order: VecDeque<String>,
    spans: HashMap<String, Vec<SpanRecord>>,
}

impl std::fmt::Debug for MemoryTraces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryTraces")
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

impl MemoryTraces {
    /// Keeps at most `capacity` traces (at least 1).
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for MemoryTraces {
    fn default() -> Self {
        Self::new(1000)
    }
}

/// Spans per trace kept at most, so one runaway trace cannot exhaust memory.
const MAX_SPANS_PER_TRACE: usize = 10_000;

#[async_trait]
impl TraceExporter for MemoryTraces {
    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        let mut inner = self.lock();
        for span in spans {
            if !inner.spans.contains_key(&span.trace_id) {
                inner.order.push_back(span.trace_id.clone());
                while inner.order.len() > self.capacity {
                    if let Some(old) = inner.order.pop_front() {
                        inner.spans.remove(&old);
                    }
                }
            }
            let list = inner.spans.entry(span.trace_id.clone()).or_default();
            if list.len() < MAX_SPANS_PER_TRACE {
                list.push(span.clone());
            }
        }
        Ok(())
    }
}

fn attr_str<'a>(spans: &'a [SpanRecord], key: &str) -> Option<&'a str> {
    spans
        .iter()
        .find_map(|s| s.attributes.get(key).and_then(serde_json::Value::as_str))
}

fn summarize(trace_id: &str, spans: &[SpanRecord]) -> Option<TraceSummary> {
    let root = spans
        .iter()
        .filter(|s| s.parent_span_id.is_none())
        .chain(spans.iter())
        .min_by_key(|s| (s.parent_span_id.is_some(), s.start_time_unix_nano))?;
    Some(TraceSummary {
        trace_id: trace_id.to_owned(),
        name: root.name.clone(),
        start_time_unix_nano: root.start_time_unix_nano,
        end_time_unix_nano: root.end_time_unix_nano,
        status: root.status.clone(),
        span_count: u32::try_from(spans.len()).unwrap_or(u32::MAX),
        agent_id: attr_str(spans, attr::GEN_AI_AGENT_NAME).and_then(|a| AgentId::try_from(a).ok()),
        run_id: attr_str(spans, attr::KRUSTA_RUN_ID).and_then(|r| RunId::try_from(r).ok()),
    })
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
                .map_err(|_| Error::invalid_input("invalid cursor"))?,
            None => 0,
        };
        let inner = self.lock();
        let mut all: Vec<TraceSummary> = inner
            .spans
            .iter()
            .filter_map(|(id, spans)| summarize(id, spans))
            .filter(|t| agent.is_none_or(|a| t.agent_id.as_ref() == Some(a)))
            .collect();
        drop(inner);
        all.sort_by(|a, b| {
            b.start_time_unix_nano
                .cmp(&a.start_time_unix_nano)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
        });
        let limit = page.effective_limit();
        let items: Vec<_> = all.iter().skip(offset).take(limit).cloned().collect();
        let end = offset.saturating_add(items.len());
        let next_cursor = (end < all.len()).then(|| end.to_string());
        Ok(Page { items, next_cursor })
    }

    async fn get_trace(&self, trace_id: &str) -> Result<Option<TraceDetail>> {
        let Some(mut spans) = self.lock().spans.get(trace_id).cloned() else {
            return Ok(None);
        };
        spans.sort_by_key(|s| s.start_time_unix_nano);
        Ok(Some(TraceDetail {
            trace_id: trace_id.to_owned(),
            spans,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::trace::{SpanKind, SpanStatus, UnixNanos};
    use serde_json::Map;

    fn span(trace: &str, id: &str, parent: Option<&str>, start: u64) -> SpanRecord {
        let mut attributes = Map::new();
        attributes.insert(attr::GEN_AI_AGENT_NAME.into(), "support".into());
        SpanRecord {
            trace_id: trace.into(),
            span_id: id.into(),
            parent_span_id: parent.map(Into::into),
            name: format!("span {id}"),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(start + 10),
            status: SpanStatus::Ok,
            attributes,
        }
    }

    #[tokio::test]
    async fn lists_newest_first_and_evicts_oldest() {
        let traces = MemoryTraces::new(2);
        let a = "a".repeat(32);
        let b = "b".repeat(32);
        let c = "c".repeat(32);
        traces
            .export(&[span(&a, "1", None, 1), span(&a, "2", Some("1"), 2)])
            .await
            .unwrap();
        traces.export(&[span(&b, "3", None, 5)]).await.unwrap();
        traces.export(&[span(&c, "4", None, 9)]).await.unwrap();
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
}
