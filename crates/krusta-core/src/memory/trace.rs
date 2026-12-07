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
    if let Some(old) = trace.spans.iter_mut().find(|s| s.span_id == span.span_id) {
        old.clone_from(span);
    } else if trace.spans.len() < MAX_TRACE_SPANS {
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
        let inner = lock(&self.inner)?;
        let spans = inner
            .traces
            .iter()
            .filter(|((t, _), _)| t == tenant)
            .flat_map(|(_, trace)| &trace.spans);
        Ok(aggregate(spans, query))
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
