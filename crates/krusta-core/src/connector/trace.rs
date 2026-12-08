use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;

use crate::api::{TraceDetail, TraceSummary};
use crate::error::{Error, ErrorCode, Result};
use crate::id::TenantId;
use crate::observe::{AggregateQuery, AggregateResult, SpanFilter, TraceFilter};
use crate::page::{Page, PageRequest};
use crate::trace::{Sampler, SamplingContext, SpanRecord, TraceId, UnixNanos, attr};

/// Sends finished spans somewhere (Krusta Observe, any OTLP endpoint, Langfuse, ...).
///
/// The agent calls it once per run, awaited at the end of the run (or from a spawned task
/// for a cancelled run, RFC 0004); implementations must not retry forever, because a slow
/// exporter delays the end of every run.
///
/// Contract (checked by `krusta_testkit::trace`):
///
/// - Exporting an empty batch succeeds.
/// - One trace may arrive over several batches (the late spans of a cancelled run).
/// - `shutdown` may be called more than once; each call succeeds.
/// - `keeps` depends only on its context and agrees with what `export` keeps for a batch
///   with that trace's closed root span; a wrapper answers for its inner exporter, and an
///   exporter that fans out to several answers whether any of them keeps the trace.
#[async_trait]
pub trait TraceExporter: Send + Sync {
    /// Exports a batch of spans.
    async fn export(&self, spans: &[SpanRecord]) -> Result<()>;

    /// Whether [`export`](Self::export) keeps the trace in `context`, as far as this
    /// exporter decides. Online scoring (RFC 0017) skips a run whose trace is not kept,
    /// since its score would point at nothing. Provided: `true`.
    /// [`SampledExporter`] answers its sampler's decision; a wrapper answers its inner
    /// exporter's. The answer matches `export` when `context` carries the root span as
    /// exported (closed, with its status and usage), since a sampler may read them.
    fn keeps(&self, context: &SamplingContext<'_>) -> bool {
        let _ = context;
        true
    }

    /// Flushes buffers before the process exits.
    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

/// Most spans [`TraceStore::write_spans`] takes in one call.
pub const MAX_WRITE_SPANS: usize = 10_000;

/// Most spans [`TraceStore::get_trace`] returns; a longer trace comes back with
/// `truncated` set.
pub const MAX_TRACE_SPANS: usize = 10_000;

/// Durable trace storage for Krusta Observe (RFC 0013): writes spans by tenant, reads a
/// trace, queries traces and spans, aggregates and prunes.
///
/// Contract (checked by `krusta_testkit::trace_store`):
///
/// - Every read takes a tenant and never returns a span of another tenant, even with the
///   same trace id.
/// - `write_spans` fails with `internal` and writes nothing when a span carries a
///   `krusta.tenant.id` attribute that differs from `tenant`, is not a string or is not a
///   valid tenant id, as every tenant mismatch on a write (RFC 0011). A span without it
///   is stored under `tenant`. It takes at most [`MAX_WRITE_SPANS`] spans per call
///   (`invalid_input` above), and a span time above `i64::MAX` nanoseconds is
///   `invalid_input`.
/// - Writing a span whose `(tenant, trace_id, span_id)` exists replaces it, and the trace
///   summary reflects the new span. One trace may arrive over several writes.
/// - The summary's root is the earliest span without a parent, or the earliest span when
///   every span has one; on a tie the first span written stays.
/// - `get_trace` returns `Ok(None)` for unknown ids and at most [`MAX_TRACE_SPANS`] spans
///   ordered by start time, then span id, with `truncated` set when it cut the trace.
/// - `query_traces` lists newest root first, then by trace id; `query_spans` newest first,
///   then by trace id and span id. Cursors survive writes between two pages; a malformed
///   cursor or one of the wrong kind is `invalid_input`.
/// - Attribute comparisons are type-strict, numbers compare as `f64`.
/// - `aggregate` answers `unsupported` unless the store implements it.
/// - `prune` deletes whole traces of any tenant whose root started before `before`, at
///   most `limit` per call, and returns how many it deleted. `limit` 0 is `invalid_input`.
///   It is for the retention task, never for a route.
/// - A numeric comparison in a filter with a value that is not finite is `invalid_input`.
#[async_trait]
pub trait TraceStore: Send + Sync {
    /// Writes a batch of spans of one tenant.
    async fn write_spans(&self, tenant: &TenantId, spans: &[SpanRecord]) -> Result<()>;

    /// Reads every span of a trace (up to [`MAX_TRACE_SPANS`]).
    async fn get_trace(&self, tenant: &TenantId, trace_id: &TraceId)
    -> Result<Option<TraceDetail>>;

    /// Lists the summaries of the traces that match `filter`.
    async fn query_traces(
        &self,
        tenant: &TenantId,
        filter: &TraceFilter,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>>;

    /// Lists the spans that match `filter`, across traces.
    async fn query_spans(
        &self,
        tenant: &TenantId,
        filter: &SpanFilter,
        page: &PageRequest,
    ) -> Result<Page<SpanRecord>>;

    /// Aggregates spans. The default answers `unsupported`.
    async fn aggregate(
        &self,
        tenant: &TenantId,
        query: &AggregateQuery,
    ) -> Result<AggregateResult> {
        let _ = (tenant, query);
        Err(Error::unsupported("this trace store cannot aggregate"))
    }

    /// Deletes up to `limit` traces, of any tenant, whose root started before `before`.
    async fn prune(&self, before: UnixNanos, limit: u32) -> Result<u64>;
}

/// A [`TraceExporter`] that writes to a [`TraceStore`] (RFC 0013): groups each batch by
/// the `krusta.tenant.id` attribute of its spans (`default` when absent) and writes each
/// group under its tenant, in chunks of at most [`MAX_WRITE_SPANS`].
///
/// A span whose tenant attribute is not a string or not a valid tenant id fails the
/// export with `backend` (the agent recorded bad data; it is not the caller's input) and
/// nothing of the batch is written. Once the batch is checked, groups are written one
/// after another: a store error on a later group leaves the earlier groups written.
///
/// ```
/// use std::sync::Arc;
/// use krusta_core::connector::{StoreExporter, TraceExporter, TraceStore};
/// use krusta_core::memory::MemoryTraceStore;
///
/// let store = Arc::new(MemoryTraceStore::default());
/// let exporter: Arc<dyn TraceExporter> = Arc::new(StoreExporter::new(store.clone()));
/// ```
pub struct StoreExporter<S: ?Sized> {
    store: Arc<S>,
}

impl<S: ?Sized> fmt::Debug for StoreExporter<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreExporter").finish_non_exhaustive()
    }
}

impl<S: TraceStore + ?Sized> StoreExporter<S> {
    /// Exports to `store`.
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }

    /// The store.
    #[must_use]
    pub fn store(&self) -> &Arc<S> {
        &self.store
    }
}

/// The tenant a span was recorded under: its `krusta.tenant.id`, or `default`.
fn span_tenant(span: &SpanRecord) -> Result<TenantId> {
    match span.attributes.get(attr::KRUSTA_TENANT_ID) {
        None => Ok(TenantId::local()),
        Some(serde_json::Value::String(t)) => TenantId::try_from(t.as_str()).map_err(|err| {
            Error::new(
                ErrorCode::Backend,
                format!("span {} carries an invalid tenant id", span.span_id),
            )
            .with_source(err)
        }),
        Some(_) => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "span {} carries a tenant id that is not a string",
                span.span_id
            ),
        )),
    }
}

#[async_trait]
impl<S: TraceStore + ?Sized> TraceExporter for StoreExporter<S> {
    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        // Check every span before writing any, so a bad span writes nothing.
        let mut groups: Vec<(TenantId, Vec<SpanRecord>)> = Vec::new();
        for span in spans {
            let tenant = span_tenant(span)?;
            match groups.iter_mut().find(|(t, _)| *t == tenant) {
                Some((_, group)) => group.push(span.clone()),
                None => groups.push((tenant, vec![span.clone()])),
            }
        }
        for (tenant, group) in &groups {
            for chunk in group.chunks(MAX_WRITE_SPANS) {
                self.store.write_spans(tenant, chunk).await?;
            }
        }
        Ok(())
    }
}

/// Wraps a [`TraceExporter`] and forwards only the spans of the traces its
/// [`Sampler`] keeps.
///
/// Spans are grouped by trace id; each trace is decided once per batch, with its root span
/// (the span without a parent) in the [`SamplingContext`] when the batch holds it. Agents
/// export each run in one batch, root included. A batch with nothing kept sends nothing.
///
/// Unsampled runs are still recorded by the agent (a few small allocations per span) and
/// dropped here, so sampling saves the export, not the recording.
///
/// ```
/// use std::sync::{Arc, Mutex};
/// use krusta_core::connector::{SampledExporter, TraceExporter};
/// use krusta_core::trace::{Sampler, SpanRecord};
///
/// #[derive(Default)]
/// struct Count(Mutex<usize>);
///
/// #[krusta_core::async_trait]
/// impl TraceExporter for Count {
///     async fn export(&self, spans: &[SpanRecord]) -> krusta_core::Result<()> {
///         *self.0.lock().unwrap() += spans.len();
///         Ok(())
///     }
/// }
///
/// // Keep 10% of the runs: wrap the real exporter and give the wrapper to the agent.
/// let exporter: Arc<dyn TraceExporter> =
///     Arc::new(SampledExporter::new(Count::default(), Sampler::ratio(0.1)?));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug)]
pub struct SampledExporter<E> {
    inner: E,
    sampler: Sampler,
}

impl<E: TraceExporter> SampledExporter<E> {
    /// Forwards to `inner` the traces `sampler` keeps.
    pub fn new(inner: E, sampler: Sampler) -> Self {
        Self { inner, sampler }
    }

    /// The wrapped exporter.
    #[must_use]
    pub fn inner(&self) -> &E {
        &self.inner
    }

    /// The sampler.
    #[must_use]
    pub fn sampler(&self) -> &Sampler {
        &self.sampler
    }

    /// The decision for each trace of `spans`, made once per trace with its root, if any.
    fn decide<'a>(&self, spans: &'a [SpanRecord]) -> HashMap<&'a TraceId, bool> {
        let mut roots: HashMap<&TraceId, Option<&SpanRecord>> = HashMap::new();
        for span in spans {
            let root = roots.entry(&span.trace_id).or_default();
            if span.parent_span_id.is_none() {
                *root = Some(span);
            }
        }
        roots
            .into_iter()
            .map(|(trace_id, root)| {
                let keep = self
                    .sampler
                    .should_sample(&SamplingContext::new(trace_id, root));
                (trace_id, keep)
            })
            .collect()
    }
}

#[async_trait]
impl<E: TraceExporter> TraceExporter for SampledExporter<E> {
    fn keeps(&self, context: &SamplingContext<'_>) -> bool {
        self.sampler.should_sample(context) && self.inner.keeps(context)
    }

    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        if spans.is_empty() {
            return Ok(());
        }
        if matches!(self.sampler, Sampler::AlwaysOn) {
            return self.inner.export(spans).await;
        }
        let decisions = self.decide(spans);
        if decisions.values().all(|keep| *keep) {
            // Nothing dropped: forward without copying.
            return self.inner.export(spans).await;
        }
        let kept: Vec<SpanRecord> = spans
            .iter()
            .filter(|span| decisions.get(&span.trace_id).copied().unwrap_or(false))
            .cloned()
            .collect();
        if kept.is_empty() {
            return Ok(());
        }
        self.inner.export(&kept).await
    }

    async fn shutdown(&self) -> Result<()> {
        self.inner.shutdown().await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SampledExporter<std::sync::Arc<dyn TraceExporter>>>();
};

#[cfg(test)]
#[cfg(feature = "memory")]
mod store_exporter_tests {
    use super::*;
    use crate::memory::MemoryTraceStore;
    use crate::trace::{SpanId, SpanKind, SpanStatus};
    use serde_json::json;

    fn span(trace: u128, tenant: Option<serde_json::Value>) -> SpanRecord {
        let mut attributes = serde_json::Map::new();
        if let Some(t) = tenant {
            attributes.insert(attr::KRUSTA_TENANT_ID.into(), t);
        }
        SpanRecord {
            trace_id: TraceId::from_u128(trace),
            span_id: SpanId::from_u64(1),
            parent_span_id: None,
            name: "root".into(),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(1),
            end_time_unix_nano: UnixNanos(2),
            status: SpanStatus::Ok,
            attributes,
        }
    }

    async fn has(store: &MemoryTraceStore, tenant: &str, trace: u128) -> bool {
        let tenant = TenantId::try_from(tenant).unwrap();
        store
            .get_trace(&tenant, &TraceId::from_u128(trace))
            .await
            .unwrap()
            .is_some()
    }

    #[tokio::test]
    async fn writes_each_span_under_its_tenant() {
        let store = Arc::new(MemoryTraceStore::default());
        let exporter = StoreExporter::new(store.clone());
        exporter
            .export(&[span(1, Some(json!("acme"))), span(2, None)])
            .await
            .unwrap();
        assert!(has(&store, "acme", 1).await);
        assert!(!has(&store, "default", 1).await);
        assert!(has(&store, "default", 2).await);
    }

    #[tokio::test]
    async fn a_bad_tenant_writes_nothing() {
        let store = Arc::new(MemoryTraceStore::default());
        let exporter = StoreExporter::new(store.clone());
        for bad in [json!(7), json!("")] {
            let err = exporter
                .export(&[span(1, None), span(2, Some(bad))])
                .await
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::Backend);
            assert!(
                !has(&store, "default", 1).await,
                "nothing of the batch is written"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, PoisonError};

    use super::*;
    use crate::trace::{SpanId, SpanKind, SpanStatus, UnixNanos};

    #[derive(Default)]
    struct Recorder(Mutex<Vec<Vec<SpanRecord>>>);

    #[async_trait]
    impl TraceExporter for Recorder {
        async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(spans.to_vec());
            Ok(())
        }
    }

    fn span(trace: u128, id: u64, parent: Option<u64>, agent: &str) -> SpanRecord {
        let mut attributes = serde_json::Map::new();
        attributes.insert("gen_ai.agent.name".into(), agent.into());
        SpanRecord {
            trace_id: TraceId::from_u128(trace),
            span_id: SpanId::from_u64(id),
            parent_span_id: parent.map(SpanId::from_u64),
            name: format!("span {id}"),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(1),
            end_time_unix_nano: UnixNanos(2),
            status: SpanStatus::Ok,
            attributes,
        }
    }

    fn batches(recorder: &Recorder) -> Vec<Vec<SpanRecord>> {
        recorder
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    #[tokio::test]
    async fn custom_sampler_keeps_whole_traces_by_their_root() {
        let recorder = Arc::new(Recorder::default());
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let sampler = Sampler::custom(move |ctx: &SamplingContext<'_>| {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            ctx.root
                .and_then(|root| root.attributes.get("gen_ai.agent.name"))
                .and_then(serde_json::Value::as_str)
                == Some("billing")
        });
        let exporter = SampledExporter::new(Arc::clone(&recorder), sampler);
        // Children before their root, two traces interleaved.
        let spans = [
            span(1, 2, Some(1), "billing"),
            span(2, 2, Some(1), "support"),
            span(1, 1, None, "billing"),
            span(2, 1, None, "support"),
        ];
        exporter.export(&spans).await.unwrap();
        let sent = batches(&recorder);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0], [spans[0].clone(), spans[2].clone()]);
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "decided once per trace"
        );
    }

    #[test]
    fn keeps_answers_the_samplers_decision_through_wrappers() {
        let root = span(1, 1, None, "billing");
        let context = SamplingContext::new(&root.trace_id, Some(&root));
        let recorder = Arc::new(Recorder::default());
        assert!(
            recorder.keeps(&context),
            "a plain exporter keeps everything"
        );
        let billing = || {
            Sampler::custom(|ctx: &SamplingContext<'_>| {
                ctx.root
                    .and_then(|root| root.attributes.get("gen_ai.agent.name"))
                    .and_then(serde_json::Value::as_str)
                    == Some("billing")
            })
        };
        let off: Arc<dyn TraceExporter> = Arc::new(SampledExporter::new(
            Arc::clone(&recorder),
            Sampler::AlwaysOff,
        ));
        assert!(!off.keeps(&context), "through Arc<dyn TraceExporter>");
        let kept = SampledExporter::new(Arc::clone(&recorder), billing());
        assert!(kept.keeps(&context));
        // Nested: both samplers must keep the trace.
        let nested = SampledExporter::new(off, billing());
        assert!(!nested.keeps(&context));
    }

    #[tokio::test]
    async fn nothing_kept_sends_nothing_and_always_on_forwards_all() {
        let recorder = Arc::new(Recorder::default());
        let spans = [span(1, 1, None, "a"), span(2, 1, None, "b")];
        let off = SampledExporter::new(Arc::clone(&recorder), Sampler::AlwaysOff);
        off.export(&spans).await.unwrap();
        assert_eq!(batches(&recorder).len(), 0);
        let on = SampledExporter::new(Arc::clone(&recorder), Sampler::default());
        on.export(&spans).await.unwrap();
        assert_eq!(batches(&recorder), [spans.to_vec()]);
        on.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn ratio_decides_each_trace_the_same_way_in_every_batch() {
        let recorder = Arc::new(Recorder::default());
        let sampler = Sampler::ratio(0.5).unwrap();
        let exporter = SampledExporter::new(Arc::clone(&recorder), sampler.clone());
        let traces: Vec<u128> = (0..64_u128)
            .map(|n| n.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835))
            .collect();
        for trace in &traces {
            exporter
                .export(&[span(*trace, 2, Some(1), "a")])
                .await
                .unwrap();
            exporter
                .export(&[span(*trace, 1, None, "a")])
                .await
                .unwrap();
        }
        let sent = batches(&recorder);
        let kept: Vec<&u128> = traces
            .iter()
            .filter(|t| {
                sampler.should_sample(&SamplingContext::new(&TraceId::from_u128(**t), None))
            })
            .collect();
        assert!(
            !kept.is_empty() && kept.len() < traces.len(),
            "{}",
            kept.len()
        );
        assert_eq!(
            sent.len(),
            kept.len() * 2,
            "both batches of a kept trace, nothing else"
        );
    }
}
