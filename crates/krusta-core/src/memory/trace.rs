//! [`MemoryTraceStore`]: a bounded [`TraceStore`] in process memory (RFC 0013).

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Mutex;

use async_trait::async_trait;

use super::lock;
use crate::api::{TraceDetail, TraceSummary};
use crate::connector::{MAX_TRACE_SPANS, TraceStore};
use crate::error::{Error, Result};
use crate::id::TenantId;
use crate::observe::{
    AggregateQuery, AggregateResult, SpanFilter, TraceFilter, aggregate, check_write, summarize,
};
use crate::page::{Page, PageRequest, SpanCursor, TraceCursor};
use crate::trace::{SpanId, SpanRecord, TraceId, UnixNanos};

/// Traces a [`MemoryTraceStore`] keeps by default.
pub const DEFAULT_MEMORY_TRACES: usize = 1000;

type Key = (TenantId, TraceId);

/// One trace: its spans in the order they were first written, and its summary.
struct StoredTrace {
    spans: Vec<SpanRecord>,
    /// Position of each span in `spans`, so a rewrite does not scan the trace.
    index: HashMap<SpanId, usize>,
    summary: TraceSummary,
    /// Whether spans were dropped because the trace reached [`MAX_TRACE_SPANS`].
    truncated: bool,
}

impl StoredTrace {
    fn root_start(&self) -> UnixNanos {
        self.summary.start_time_unix_nano
    }
}

#[derive(Default)]
struct Inner {
    /// Keys in the order their trace first arrived; the oldest is evicted first.
    order: VecDeque<Key>,
    traces: HashMap<Key, StoredTrace>,
}

/// A [`TraceStore`] in process memory: keeps the latest `capacity` traces of all tenants
/// together and evicts the oldest first. Data is lost on exit. For `krusta dev`, tests
/// and the Studio; production uses `krusta-sqlite` or `krusta-postgres`.
///
/// Every query scans the traces it holds, which `capacity` bounds.
///
/// ```
/// use krusta_core::memory::MemoryTraceStore;
///
/// let store = MemoryTraceStore::new(1000)?;
/// assert!(MemoryTraceStore::new(0).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub struct MemoryTraceStore {
    capacity: usize,
    inner: Mutex<Inner>,
}

impl fmt::Debug for MemoryTraceStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryTraceStore")
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

impl Default for MemoryTraceStore {
    /// Keeps at most [`DEFAULT_MEMORY_TRACES`] traces.
    fn default() -> Self {
        Self {
            capacity: DEFAULT_MEMORY_TRACES,
            inner: Mutex::default(),
        }
    }
}

impl MemoryTraceStore {
    /// Keeps at most `capacity` traces.
    ///
    /// # Errors
    ///
    /// `invalid_input` when `capacity` is zero.
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(Error::invalid_input(
                "a memory trace store keeps at least 1 trace",
            ));
        }
        Ok(Self {
            capacity,
            inner: Mutex::default(),
        })
    }
}

/// Upserts `span` into `trace`; a new span beyond [`MAX_TRACE_SPANS`] is dropped and marks
/// the trace truncated.
fn upsert(trace: &mut StoredTrace, span: &SpanRecord) {
    if let Some(old) = trace
        .index
        .get(&span.span_id)
        .and_then(|&i| trace.spans.get_mut(i))
    {
        old.clone_from(span);
    } else if trace.spans.len() < MAX_TRACE_SPANS {
        trace.index.insert(span.span_id.clone(), trace.spans.len());
        trace.spans.push(span.clone());
    } else {
        trace.truncated = true;
    }
}

fn check_limit(page: &PageRequest) -> Result<usize> {
    if page.limit == 0 {
        return Err(Error::invalid_input("a page limit must be at least 1"));
    }
    Ok(page.effective_limit())
}

#[async_trait]
impl TraceStore for MemoryTraceStore {
    async fn write_spans(&self, tenant: &TenantId, spans: &[SpanRecord]) -> Result<()> {
        check_write(tenant, spans)?;
        let mut inner = lock(&self.inner)?;
        let mut touched: Vec<Key> = Vec::new();
        for span in spans {
            let key = (tenant.clone(), span.trace_id.clone());
            if !inner.traces.contains_key(&key) {
                inner.order.push_back(key.clone());
                inner.traces.insert(
                    key.clone(),
                    StoredTrace {
                        spans: Vec::new(),
                        index: HashMap::new(),
                        // Replaced below, once the trace holds its spans.
                        summary: placeholder_summary(span),
                        truncated: false,
                    },
                );
            }
            if let Some(trace) = inner.traces.get_mut(&key) {
                upsert(trace, span);
            }
            if !touched.contains(&key) {
                touched.push(key);
            }
        }
        for key in &touched {
            if let Some(trace) = inner.traces.get_mut(key)
                && let Some(summary) = summarize(&trace.spans)
            {
                trace.summary = summary;
            }
        }
        while inner.order.len() > self.capacity {
            if let Some(old) = inner.order.pop_front() {
                inner.traces.remove(&old);
            }
        }
        Ok(())
    }

    async fn get_trace(
        &self,
        tenant: &TenantId,
        trace_id: &TraceId,
    ) -> Result<Option<TraceDetail>> {
        let inner = lock(&self.inner)?;
        let Some(trace) = inner.traces.get(&(tenant.clone(), trace_id.clone())) else {
            return Ok(None);
        };
        let mut spans = trace.spans.clone();
        spans.sort_by(|a, b| {
            (a.start_time_unix_nano, &a.span_id).cmp(&(b.start_time_unix_nano, &b.span_id))
        });
        Ok(Some(TraceDetail {
            trace_id: trace_id.clone(),
            spans,
            truncated: trace.truncated,
        }))
    }

    async fn query_traces(
        &self,
        tenant: &TenantId,
        filter: &TraceFilter,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>> {
        filter.check()?;
        let limit = check_limit(page)?;
        let after = page
            .cursor
            .as_deref()
            .map(TraceCursor::try_from)
            .transpose()?;
        let inner = lock(&self.inner)?;
        let mut matching: Vec<&StoredTrace> = inner
            .traces
            .iter()
            .filter(|((t, _), trace)| {
                t == tenant
                    && after
                        .as_ref()
                        .is_none_or(|c| c.is_before(trace.root_start(), &trace.summary.trace_id))
                    && filter.matches(&trace.spans)
            })
            .map(|(_, trace)| trace)
            .collect();
        matching.sort_by(|a, b| {
            b.root_start()
                .cmp(&a.root_start())
                .then_with(|| a.summary.trace_id.cmp(&b.summary.trace_id))
        });
        let more = matching.len() > limit;
        matching.truncate(limit);
        let next_cursor = more.then(|| matching.last()).flatten().map(|t| {
            TraceCursor {
                start: t.root_start(),
                trace_id: t.summary.trace_id.clone(),
            }
            .to_string()
        });
        Ok(Page {
            items: matching.into_iter().map(|t| t.summary.clone()).collect(),
            next_cursor,
        })
    }

    async fn query_spans(
        &self,
        tenant: &TenantId,
        filter: &SpanFilter,
        page: &PageRequest,
    ) -> Result<Page<SpanRecord>> {
        filter.check()?;
        let limit = check_limit(page)?;
        let after = page
            .cursor
            .as_deref()
            .map(SpanCursor::try_from)
            .transpose()?;
        let inner = lock(&self.inner)?;
        let mut matching: Vec<&SpanRecord> = inner
            .traces
            .iter()
            .filter(|((t, _), _)| t == tenant)
            .flat_map(|(_, trace)| &trace.spans)
            .filter(|s| {
                after
                    .as_ref()
                    .is_none_or(|c| c.is_before(s.start_time_unix_nano, &s.trace_id, &s.span_id))
                    && filter.matches(s)
            })
            .collect();
        matching.sort_by(|a, b| span_order(a).cmp(&span_order(b)));
        let more = matching.len() > limit;
        matching.truncate(limit);
        let next_cursor = more.then(|| matching.last()).flatten().map(|s| {
            SpanCursor {
                start: s.start_time_unix_nano,
                trace_id: s.trace_id.clone(),
                span_id: s.span_id.clone(),
            }
            .to_string()
        });
        Ok(Page {
            items: matching.into_iter().cloned().collect(),
            next_cursor,
        })
    }

    async fn aggregate(
        &self,
        tenant: &TenantId,
        query: &AggregateQuery,
    ) -> Result<AggregateResult> {
        query.filter().check()?;
        // Copy the tenant's matching spans under the lock and aggregate after releasing it,
        // so writers wait only for the copy (rule 13).
        let spans: Vec<SpanRecord> = {
            let inner = lock(&self.inner)?;
            inner
                .traces
                .iter()
                .filter(|((t, _), _)| t == tenant)
                .flat_map(|(_, trace)| &trace.spans)
                .filter(|s| query.time().contains(s.start_time_unix_nano))
                .cloned()
                .collect()
        };
        Ok(aggregate(&spans, query))
    }

    async fn prune(&self, before: UnixNanos, limit: u32) -> Result<u64> {
        if limit == 0 {
            return Err(Error::invalid_input("a prune limit must be at least 1"));
        }
        let mut inner = lock(&self.inner)?;
        let mut old: Vec<(UnixNanos, Key)> = inner
            .traces
            .iter()
            .filter(|(_, trace)| trace.root_start() < before)
            .map(|(key, trace)| (trace.root_start(), key.clone()))
            .collect();
        old.sort();
        old.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        for (_, key) in &old {
            inner.traces.remove(key);
        }
        let Inner { order, traces } = &mut *inner;
        order.retain(|key| traces.contains_key(key));
        Ok(u64::try_from(old.len()).unwrap_or(u64::MAX))
    }
}

/// Listing order of spans: newest first, then by trace id and span id.
fn span_order(s: &SpanRecord) -> (std::cmp::Reverse<UnixNanos>, &TraceId, &SpanId) {
    (
        std::cmp::Reverse(s.start_time_unix_nano),
        &s.trace_id,
        &s.span_id,
    )
}

/// A summary for a trace that has no spans yet; replaced as soon as its first span is in.
fn placeholder_summary(span: &SpanRecord) -> TraceSummary {
    TraceSummary {
        trace_id: span.trace_id.clone(),
        name: span.name.clone(),
        start_time_unix_nano: span.start_time_unix_nano,
        end_time_unix_nano: span.end_time_unix_nano,
        status: span.status.clone(),
        span_count: 0,
        agent_id: None,
        run_id: None,
        run_ids: Vec::new(),
        run_ids_complete: true,
        thread_id: None,
        error_count: 0,
        input_tokens: 0,
        output_tokens: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::{SpanKind, SpanStatus};

    fn span(trace: u128, id: u64, start: u64) -> SpanRecord {
        SpanRecord {
            trace_id: TraceId::from_u128(trace),
            span_id: SpanId::from_u64(id),
            parent_span_id: (id != 1).then(|| SpanId::from_u64(1)),
            name: format!("s{id}"),
            kind: SpanKind::Custom,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(start + 1),
            status: SpanStatus::Ok,
            attributes: serde_json::Map::new(),
        }
    }

    async fn ids(store: &MemoryTraceStore, tenant: &TenantId) -> Vec<TraceId> {
        store
            .query_traces(tenant, &TraceFilter::default(), &PageRequest::first(100))
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|t| t.trace_id)
            .collect()
    }

    #[tokio::test]
    async fn evicts_the_oldest_trace_beyond_capacity() {
        let store = MemoryTraceStore::new(2).unwrap();
        let tenant = TenantId::local();
        for t in 1..=3 {
            store
                .write_spans(&tenant, &[span(t, 1, 10 * u64::try_from(t).unwrap())])
                .await
                .unwrap();
        }
        assert_eq!(
            ids(&store, &tenant).await,
            vec![TraceId::from_u128(3), TraceId::from_u128(2)]
        );
        // Rewriting an evicted trace's span stores it again as the newest.
        store.write_spans(&tenant, &[span(1, 1, 10)]).await.unwrap();
        assert_eq!(
            ids(&store, &tenant).await,
            vec![TraceId::from_u128(3), TraceId::from_u128(1)]
        );
    }

    #[tokio::test]
    async fn prune_keeps_the_eviction_order() {
        let store = MemoryTraceStore::new(2).unwrap();
        let tenant = TenantId::local();
        store.write_spans(&tenant, &[span(1, 1, 10)]).await.unwrap();
        store.write_spans(&tenant, &[span(2, 1, 20)]).await.unwrap();
        assert_eq!(store.prune(UnixNanos(15), 10).await.unwrap(), 1);
        store.write_spans(&tenant, &[span(3, 1, 30)]).await.unwrap();
        // Capacity 2 holds traces 2 and 3: the pruned trace left no stale order entry.
        assert_eq!(
            ids(&store, &tenant).await,
            vec![TraceId::from_u128(3), TraceId::from_u128(2)]
        );
    }

    #[tokio::test]
    async fn spans_beyond_the_cap_are_dropped_and_marked() {
        let store = MemoryTraceStore::default();
        let tenant = TenantId::local();
        let spans: Vec<_> = (1..=MAX_TRACE_SPANS as u64)
            .map(|i| span(1, i, i))
            .collect();
        store.write_spans(&tenant, &spans).await.unwrap();
        let full = store
            .get_trace(&tenant, &TraceId::from_u128(1))
            .await
            .unwrap()
            .unwrap();
        assert!(!full.truncated);
        // A rewrite of a kept span still fits; a new one does not.
        store.write_spans(&tenant, &[span(1, 1, 1)]).await.unwrap();
        let extra = span(1, MAX_TRACE_SPANS as u64 + 1, 0);
        store.write_spans(&tenant, &[extra]).await.unwrap();
        let cut = store
            .get_trace(&tenant, &TraceId::from_u128(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cut.spans.len(), MAX_TRACE_SPANS);
        assert!(cut.truncated);
    }
}
