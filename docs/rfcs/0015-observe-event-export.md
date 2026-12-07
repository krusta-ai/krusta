# RFC 0015: Observability event export, OTLP ingestion, logs and metrics

- Status: Proposed
- Phase: 3
- Issues: #711, #441, #55, #159, #438, #439

## Summary

Today an exporter receives finished spans, once per run (`TraceExporter`, RFC 0003 and
RFC 0004). This RFC turns export into a **stream of observability events** and adds the
two signals Krusta does not have yet:

- **`ObserveEvent`**, a wire type: span started, span updated, span ended, log, metric,
  and (once RFC 0017 defines their records) score and feedback.
- **`EventExporter`**, the new connector trait. Every `TraceExporter` keeps working
  through an adapter; `TraceExporter` itself does not change.
- **`ObservePipeline`** (new crate `krusta-observe`): one bounded queue and one worker per
  exporter, batching, bounded retries with backoff, an `on_dropped` callback, `flush`,
  named exporter sets chosen per trace, and a console exporter.
- **Write strategies** for the storage exporter: realtime, batched, insert-only and
  event-sourced, so in-progress spans can be shown.
- **Logs** (`LogRecord`, `LogStore`) and a `tracing` layer that tags each event with the
  current trace and span.
- **Custom metrics** (`MetricPoint`, `MetricsContext`, `MetricStore`) with a cardinality
  limit.
- **OTLP ingestion** (HTTP, protobuf and JSON) on `krusta-server`, mapping the GenAI
  semantic conventions, so apps that are not built with Krusta appear in Observe.
- **Vendor presets** for Langfuse, LangSmith and Datadog on top of `krusta-otlp`.

Storage follows RFC 0013: the tenant is an argument of every store call, and the shared
query types (`TimeRange`, `AttributeKey`, `AttributeFilter`, `AggregateResult`,
`RetentionPolicy`) are reused.

## Motivation

- **Only finished spans leave the process.** A run that takes minutes shows nothing in
  Studio until it ends, and a crashed process loses its spans.
- **Other signals have no path.** Scores, feedback, logs and metrics cannot reach
  Langfuse, Datadog or an OTLP backend (#441, #159).
- **Export behaviour is left to each exporter.** `krusta-otlp` does not retry, on
  purpose, because the agent awaits the export at the end of each run. Retries, batching
  and back-pressure belong in one place, off the run's path, with a report of what was
  dropped.
- **Logs are not linked to runs** (#438). Going from an error log to its trace is manual.
- **Business metrics have no API** (#439), and nothing stops a label like `user_id` from
  creating one series per user.
- **Observe only sees Krusta apps** (#55). Many teams already instrument with
  OpenTelemetry in Python or TypeScript.

## Design (complete types)

### Where things live

| Item | Crate |
|---|---|
| `ObserveEvent`, `SpanStart`, `SpanUpdate`, `LogRecord`, `Severity`, `LogId`, `MetricPoint`, `MetricAggregate`, `MetricKind`, `MetricName`, `MetricsMode` | `krusta-core` (`observe`) |
| `EventExporter`, `ObserveSink`, `Signal`, `TraceExporterAdapter` | `krusta-core` (`connector::observe`) |
| `LogStore`, `MetricStore`, `LogFilter`, `MetricQuery`, `MetricAgg`, `WriteStrategy`, the strategy-aware `StoreExporter`, `TraceStore::append_span_events` | `krusta-core` (`connector::observe`, `observe`; `StoreExporter` stays in RFC 0013's `connector::trace`) |
| `HistogramBuckets`, `Exemplar`, `WriterId` | `krusta-core` (`observe`) |
| `MemoryLogStore`, `MemoryMetricStore` | `krusta-core` (`memory`) |
| `Error::never_retry`, `Error::with_retry_after`, `Error::retry_after` | `krusta-core` (`error`), additive |
| `MetricsContext` | `krusta-core` (`observe`), reachable from `ToolContext` and the other contexts |
| `ObservePipeline`, `ObservePipelineBuilder`, `ExporterName`, `BatchConfig`, `Ingested`, `DropReason`, `Dropped`, `SetContext`, `SelectSet`, `MetricsConfig`, `ConsoleExporter`, `ConsoleFormat`, `KrustaLogLayer`, `RunsOnly`, metric aggregation | `krusta-observe` (new crate, feature `observe` of `krusta`) |
| `OtlpProtocol`, `Temporality`, OTLP logs and metrics export, protobuf codec, vendor presets | `krusta-otlp` |
| OTLP ingestion routes, `IngestConfig`, `ServerBuilder::{observe, log_store, metric_store, ingest}` | `krusta-server` (feature `observe`) |
| Conformance suites | `krusta-testkit` (`observe`, `log_store`, `metric_store`) |

`krusta-observe` is not a backend (rule 21): it holds the pipeline every app uses, and
needs `tokio` for its workers, which `krusta-core` must not depend on. It uses tokio's
`io-std` feature (for the console exporter) in addition to the workspace features.

Types that hold trait objects or closures (`ObservePipeline`, `ObservePipelineBuilder`,
`KrustaLogLayer`, `MetricsContext`, `TraceExporterAdapter`) implement `Debug` by hand
with `finish_non_exhaustive` (rule 35), showing names and settings, never the
exporters or secrets. Where the blocks below write `#[derive(Debug)]` on them, read a
hand-written impl. `ObservePipeline`, `MetricsContext`, `KrustaLogLayer` and the
exporters get compile-time `Send + Sync` assertions, and the futures of
`ObservePipeline::flush` and `shutdown` (the `ObserveSink::flush` and inherent `shutdown` methods) get `Send`
ones (rule 35).

### Events (`krusta_core::observe`)

All wire types derive `Serialize`, `Deserialize`, `JsonSchema`, `Debug`, `Clone` and
follow RFC 0001: `snake_case` fields, tagged unions with `type`, nanosecond times as
decimal strings (`UnixNanos`), and a `#[serde(other)]` fallback on enums that will grow.

```rust
/// One observability event. Exporters receive batches of them.
///
/// Within one span, `SpanStarted` comes before its `SpanUpdated` events and before
/// `SpanEnded`, in the order they were emitted. Events of different spans may interleave.
/// `SpanEnded` may arrive without a `SpanStarted` (a span exported through a
/// `TraceExporter`, an ingested OTLP span, a pipeline that was started late).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ObserveEvent {
    /// A span started. Carries what is known at the start.
    SpanStarted(SpanStart),
    /// Attributes added to a span that has not ended.
    SpanUpdated(SpanUpdate),
    /// A span ended: the complete record, as `TraceExporter` receives it today.
    SpanEnded(SpanRecord),
    /// A log record.
    Log(LogRecord),
    /// One metric measurement, as recorded.
    Metric(MetricPoint),
    /// A window of measurements of one series, aggregated by the pipeline.
    MetricWindow(MetricAggregate),
    /// A score was written or replaced (RFC 0017), from any source: feedback and reviews
    /// route to `Signal::Feedback`, machine scores to `Signal::Scores`. Exporters map it
    /// as described under "Scores and feedback" below.
    Score(Box<ScoreRecord>),
    /// An event added by a newer version. Exporters ignore it.
    #[serde(other)]
    Unknown,
}

/// The part of a span known when it starts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SpanStart {
    /// The span's tenant (RFC 0011). Also written as `krusta.tenant.id` on the final
    /// `SpanRecord`, as today.
    pub tenant_id: TenantId,
    pub trace_id: TraceId,
    pub span_id: SpanId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<SpanId>,
    pub name: String,
    pub kind: SpanKind,
    pub start_time_unix_nano: UnixNanos,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
}

/// Attributes added to an open span. Later values replace earlier ones with the same key;
/// the final `SpanRecord` holds the merged set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SpanUpdate {
    pub tenant_id: TenantId,
    pub trace_id: TraceId,
    pub span_id: SpanId,
    pub attributes: Map<String, Value>,
}
```

`SpanStart` mirrors the fields of `SpanRecord` that exist at the start, plus the tenant,
so a span event is never stored under the wrong tenant: the storage exporter takes the
tenant of `SpanStarted` and `SpanUpdated` from this field, and of `SpanEnded` from the
`krusta.tenant.id` attribute (RFC 0013). When RFC 0014 adds fields to `SpanRecord` that
are known at the start (tags, metadata, trace name), the same PR adds them to
`SpanStart` as optional fields. This RFC does not change `SpanRecord`.

The new wire structs of this RFC (`SpanStart`, `SpanUpdate`, `LogRecord`, `MetricPoint`,
`MetricAggregate`, and `HistogramBuckets`, `Exemplar`, `LogFilter`, `MetricQuery` below)
are `#[non_exhaustive]` so later optional fields are not breaking
(library policy); each has a `new` constructor with its required fields and `with_*`
setters for the optional ones.

Why `SpanEnded` carries the whole record instead of only the end time and status: a
consumer that missed the start (insert-only stores, ingested spans, the adapter below)
still gets a complete span, and the existing `TraceExporter` contract maps onto it one to
one.

### The exporter contract (`krusta_core::connector::observe`)

```rust
/// A kind of observability data, used to route events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Signal {
    /// `SpanStarted`, `SpanUpdated`, `SpanEnded`.
    Spans,
    Logs,
    Metrics,
    Scores,
    Feedback,
}

impl ObserveEvent {
    /// The signal of this event; `None` for `Unknown`.
    pub fn signal(&self) -> Option<Signal>;
}

/// Sends observability events somewhere: Krusta Observe, an OTLP endpoint, Langfuse, the
/// console.
///
/// Exporters are called by [`ObservePipeline`] workers, never on a run's path. The pipeline
/// batches, retries and reports drops; an exporter does one attempt per call.
///
/// # Contract (checked by `krusta_testkit::observe::run_all`)
///
/// - Exporting an empty batch succeeds.
/// - Only events whose signal `accepts` returns `true` for are passed in.
/// - The events of one span may arrive over several batches; `SpanEnded` may arrive
///   without `SpanStarted`, and `SpanUpdated` may arrive for a span whose start was
///   never received (a `QueueFull` drop, a pipeline started late); exporters skip such
///   updates or keep them until `SpanEnded`, never fail.
/// - `ObserveEvent::Unknown` and variants the exporter does not handle are skipped, not
///   errors.
/// - One `export` call makes one attempt, bounded by the exporter's own timeouts
///   (rule 30), and never retries. Errors carry the code that tells the pipeline whether a
///   retry can help: `timeout`, `rate_limited` and `backend` are retried
///   (`Error::is_retryable`), every other code is not. An exporter can mark an error of
///   a retryable code as final with `Error::never_retry()` and pass a server's
///   `Retry-After` with `Error::with_retry_after(duration)` (both new, additive).
/// - `export` is cancel-safe (rule 33): the pipeline drops its future when
///   `export_timeout` expires, and the exporter must not leave state half-written.
/// - A batch the destination accepted with some events rejected (OTLP partial success)
///   returns `Ok`; the rejected events are logged at `warn` with their count and are not
///   retried, since sending them again would be rejected again.
/// - `flush` returns once data handed to `export` is sent (exporters that buffer
///   internally); the default does nothing.
/// - `shutdown` may be called more than once; each call succeeds. `export` after
///   `shutdown` fails with `conflict`.
#[async_trait]
pub trait EventExporter: Send + Sync {
    /// Whether this exporter takes events of `signal`. Default: every signal.
    fn accepts(&self, signal: Signal) -> bool {
        let _ = signal;
        true
    }

    /// Whether metrics reach this exporter as recorded (`Raw`) or aggregated per window
    /// (`Aggregated`, `ObserveEvent::MetricWindow`). Default: `Aggregated`. Added with
    /// `MetricsMode` in the metrics pull request; the first one leaves it out.
    fn metrics_mode(&self) -> MetricsMode {
        MetricsMode::Aggregated
    }

    /// Exports a batch of events.
    async fn export(&self, events: &[ObserveEvent]) -> Result<()>;

    /// Sends anything the exporter buffers itself.
    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    /// Flushes and releases resources before the process exits.
    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

/// Where code that records data hands events over: the agent, the `tracing` layer,
/// `MetricsContext`, the OTLP ingestion route.
///
/// `emit` never blocks, never awaits and never fails: when a queue is full the event is
/// dropped and reported through the pipeline's `on_dropped` callback. Recording must not
/// slow down or fail a run.
#[async_trait]
pub trait ObserveSink: Send + Sync {
    /// Hands one event over.
    fn emit(&self, event: ObserveEvent);

    /// Waits until every event emitted before this call is exported or dropped, at most
    /// `timeout`; answers `timeout` when time ran out (the events keep going). Closes
    /// open metric windows and calls each exporter's `flush`: for the end of a process,
    /// not of a run.
    async fn flush(&self, timeout: Duration) -> Result<()>;

    /// Waits, at most `timeout`, until the events of one trace emitted before this call
    /// are exported or dropped. Sends the partial batches that hold the trace's events
    /// at once (so a run does not wait for `schedule_delay`), but closes no metric
    /// window and calls no exporter `flush`. What the agent awaits at run end. The
    /// default returns `Ok(())` at once, so a sink that cannot wait per trace never
    /// turns each run end into a global flush.
    async fn flush_trace(&self, tenant: &TenantId, trace_id: &TraceId, timeout: Duration)
        -> Result<()> {
        let _ = (tenant, trace_id, timeout);
        Ok(())
    }
}

/// Exposes a [`TraceExporter`] as an [`EventExporter`]: forwards the spans of
/// `SpanEnded` events, in one `TraceExporter::export` call per batch, and accepts only
/// [`Signal::Spans`]. `SpanStarted` and `SpanUpdated` are skipped.
/// Keeps its own shutdown flag, so `export` after `shutdown` answers `conflict` as the
/// contract requires, whatever the wrapped exporter does.
pub struct TraceExporterAdapter<E> { inner: E, shut_down: AtomicBool } // Debug by hand, no `E: Debug` bound

impl<E: TraceExporter> TraceExporterAdapter<E> {
    pub fn new(inner: E) -> Self;
    pub fn inner(&self) -> &E;
}

#[async_trait]
impl<E: TraceExporter> EventExporter for TraceExporterAdapter<E> { /* ... */ }
```

The reverse also holds: `ObservePipeline` implements `TraceExporter`. Its `export` turns
each span into a `SpanEnded` event, queues them and returns `Ok` at once (a full queue
is a `QueueFull` drop, never an error), so an agent given `AgentBuilder::traces(pipeline)`
works today and a down collector never delays a run. Its `TraceExporter::shutdown` calls the
inherent `shutdown` with a 5 second bound; since the inherent method takes a timeout and
wins method lookup, code holding an `ObservePipeline` calls `pipeline.shutdown(timeout)`.

User `TraceExporter`s run in the pipeline through the adapter, and the
`krusta_testkit::trace` suite still applies to them. `OtlpExporter` and RFC 0013's
`StoreExporter` also run through it until their own `EventExporter` implementations land
(pull requests 3 and 4 below), which add logs and metrics.

A type that implements both traits has two `export` and two `shutdown` methods; with
both traits in scope, `exporter.export(..)` is ambiguous (E0034). Docs and examples call
`EventExporter::export(&exporter, ..)` or import only the trait they use.

Grouping keeps today's sampling right on this path: the agent sends a run in one batch
with the root last, so `export` groups the batch by trace, finds each trace's parentless
span (as `SampledExporter` does) and decides sampling and the set with it before queuing
the events.
`SampledExporter` should not be put inside the pipeline: the pipeline splits a run's
spans over several batches, so a custom sampler would see batches without the root and
decide differently. Use `ObservePipelineBuilder::sampler` instead.

Retry hints on `krusta_core::Error` (additive):

```rust
impl Error {
    /// Marks the error as final: `is_retryable` answers `false` whatever the code says.
    /// For an answer the code alone misjudges (an OTLP 400 is a `backend` error that must
    /// not be retried).
    pub fn never_retry(self) -> Self;
    /// How long the other side asked to wait before a retry (`Retry-After`).
    pub fn with_retry_after(self, after: Duration) -> Self;
    pub fn retry_after(&self) -> Option<Duration>;
    // `is_retryable` is `false` after `never_retry`, else `self.code().is_retryable()`.
}
```

The override is not serialized: the wire `ErrorBody` keeps only the code, so clients
decide as before.

### The pipeline (`krusta-observe`)

```rust
/// Name of an exporter or of an exporter set: 1 to 64 bytes of `[a-z0-9_-]`. Built with
/// `TryFrom<&str>` / `TryFrom<String>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ExporterName(String);

/// Batching, queue and retry settings of one exporter. Validated by
/// `ObservePipelineBuilder::build` (`invalid_input` for zero sizes or durations, a batch
/// larger than the queue, or `max_backoff < initial_backoff`).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchConfig {
    /// Events waiting in the exporter's queue at most. Default 2048
    /// (`OTEL_BSP_MAX_QUEUE_SIZE`'s default).
    pub max_queue: usize,
    /// Events per `export` call at most. Default 512 (`OTEL_BSP_MAX_EXPORT_BATCH_SIZE`).
    pub max_batch: usize,
    /// How long a partial batch waits before it is sent. Default 1 s. OpenTelemetry uses
    /// 5 s; Krusta shows runs in Studio, so it uses less.
    pub schedule_delay: Duration,
    /// Attempts per batch at most, the first included. Default 4.
    pub max_attempts: u32,
    /// Wait before the first retry; doubles on each retry, with jitter. Default 200 ms.
    pub initial_backoff: Duration,
    /// Longest wait between two attempts. Default 5 s.
    pub max_backoff: Duration,
    /// Time one `export` call may take before the worker gives up on it (it is dropped,
    /// so the exporter's own request stops). Default 30 s (`OTEL_BSP_EXPORT_TIMEOUT`).
    pub export_timeout: Duration,
    /// Whether events received through OTLP ingestion reach this exporter. Default
    /// `Forward`.
    pub ingested: Ingested,
    /// Share of `max_queue` that ingested events may hold at once, from 1 to 100
    /// percent. Default 50, so ingestion cannot starve the process's own telemetry.
    /// `try_emit_all` counts it with a semaphore per queue.
    pub max_ingest_percent: u8,
    /// Decoded bytes that ingested events may hold in this queue at once. Default
    /// 64 MiB. Counted with a second semaphore (the size the decoder measured), so a few
    /// very large spans cannot exhaust memory while staying under the event count.
    pub max_ingest_bytes: usize,
}

/// What an exporter does with ingested events (`krusta.ingest.source` set).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Ingested {
    #[default]
    Forward,
    Skip,
}

impl Default for BatchConfig { /* the defaults above */ }

/// Why events were dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DropReason {
    /// The exporter's queue was full when the event was emitted.
    QueueFull,
    /// Every attempt failed with a retryable error.
    RetriesExhausted,
    /// The exporter returned an error that is not retryable.
    Rejected,
    /// `shutdown` ran out of time with events still queued, or the event was emitted
    /// after `shutdown`.
    Shutdown,
}

/// A report of dropped events, given to the `on_dropped` callback.
#[derive(Debug)]
#[non_exhaustive]
pub struct Dropped {
    /// The exporter that lost them.
    pub exporter: ExporterName,
    pub reason: DropReason,
    /// How many events, per signal.
    pub counts: Vec<(Signal, u64)>,
    /// The last error, for `RetriesExhausted` and `Rejected`.
    pub error: Option<Error>,
}

/// What a set selector sees: when a trace starts, and for each log or metric outside a
/// decided trace (then `root` is `None`).
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct SetContext<'a> {
    /// The tenant of the trace (`krusta.tenant.id`, `default` when absent).
    pub tenant_id: &'a TenantId,
    /// The root span when the pipeline sees it: the whole record on the `traces()` path
    /// and for ingested batches that hold it, a provisional record built from the root
    /// `SpanStart` otherwise (the same view samplers get). `None` when the trace's events
    /// arrive without their root (late spans, ingested children sent before the root).
    pub root: Option<&'a SpanRecord>,
}

/// Picks the exporter set of a trace, or of one event outside a decided trace.
/// Implemented for every
/// `Fn(&SetContext<'_>) -> Option<ExporterName> + Send + Sync`. `None` picks the default set.
pub trait SelectSet: Send + Sync {
    fn select(&self, context: &SetContext<'_>) -> Option<ExporterName>;
}

/// Sends events to exporters in the background. Implements [`ObserveSink`] and
/// [`TraceExporter`]. Cheap to clone (an `Arc` inside).
#[derive(Debug, Clone)]
pub struct ObservePipeline { /* ... */ }

impl ObservePipeline {
    pub fn builder() -> ObservePipelineBuilder;

    /// Emits every event or none, for the OTLP ingestion route. Only the queues of
    /// exporters that take ingested events count (`Ingested::Forward`): it reserves room
    /// in each first (`tokio::sync::mpsc::Sender::try_reserve_many`) and answers
    /// `rate_limited` without emitting when one cannot take the whole request within its
    /// ingest share.
    pub fn try_emit_all(&self, events: Vec<ObserveEvent>) -> Result<()>;

    /// A handle for metrics outside any run (no trace correlation), for `tenant`.
    pub fn metrics(&self, tenant: TenantId) -> MetricsContext;

    /// Flushes every exporter, then shuts each down. Waits at most `timeout`; events
    /// still queued then are reported as `DropReason::Shutdown` and the call answers
    /// `timeout`.
    pub async fn shutdown(&self, timeout: Duration) -> Result<()>;
}

/// Builds an [`ObservePipeline`]. `build` spawns one worker task per exporter, so it
/// checks `Handle::try_current()` first and answers `conflict` outside a Tokio runtime
/// instead of panicking.
#[derive(Debug, Default)]
pub struct ObservePipelineBuilder { /* ... */ }

impl ObservePipelineBuilder {
    /// Adds an exporter to the set `set` (created on first use), with its settings.
    /// The first set named is the default set unless `default_set` says otherwise.
    pub fn exporter(
        self,
        set: ExporterName,
        name: ExporterName,
        exporter: Arc<dyn EventExporter>,
        config: BatchConfig,
    ) -> Self;
    /// The set used when the selector returns `None`.
    pub fn default_set(self, set: ExporterName) -> Self;
    /// Chooses the set of each trace. Default: always the default set.
    /// A name the selector returns that is not a registered set drops the event,
    /// reported through `on_dropped` as `Rejected` with an `internal` error naming it;
    /// it never falls back to another set, which could belong to another tenant.
    pub fn select_set(self, selector: impl SelectSet + 'static) -> Self;
    /// Keeps only the span events of the traces the sampler keeps (RFC 0004, Sampling).
    /// Logs and metrics are kept, as in OpenTelemetry. Default: `Sampler::AlwaysOn`.
    /// Decisions are keyed by `(TenantId, TraceId)`: the same trace id in two tenants is
    /// decided independently (tested), so one tenant cannot steer another's sampling or
    /// set by reusing its trace id.
    pub fn sampler(self, sampler: Sampler) -> Self;
    /// Called from the worker of the exporter that dropped events. Must not block.
    pub fn on_dropped(self, callback: impl Fn(&Dropped) + Send + Sync + 'static) -> Self;
    /// Metric aggregation settings (see "Metrics").
    pub fn metrics(self, config: MetricsConfig) -> Self;
    /// The largest OTLP ingestion request, in spans or log records. Default 1000. Must
    /// fit in the ingest share (`max_queue * max_ingest_percent / 100`) of every exporter
    /// that takes ingested events.
    pub fn max_ingest_items(self, items: usize) -> Self;
    /// Fails with `invalid_input` for an invalid `BatchConfig` or `MetricsConfig` (a
    /// window not in 10, 15, 20, 30, 60 s, zero series limits, bounds that are not finite
    /// and increasing), an unknown default set,
    /// a duplicate exporter name, a pipeline without exporters, `max_ingest_percent`
    /// outside 1 to 100, or `max_ingest_items` above the ingest share of an exporter with
    /// `Ingested::Forward`; with `conflict` outside a Tokio runtime.
    pub fn build(self) -> Result<ObservePipeline>;
}
```

Behaviour:

- **One queue per exporter.** `emit` decides the event's set, then `try_send`s it to each
  exporter of that set that `accepts` its signal. A slow exporter fills its own queue and
  drops its own events; the others are not affected. Drops from `emit` are counted in an
  atomic and reported by the worker on its next tick, so the callback never runs on the
  caller's thread.
- **Sets are chosen once per trace.** The selector runs on the root `SpanStarted`, on the
  batch holding the root for `TraceExporter::export` and ingestion (see above), or on
  the first event of a trace without either, and the choice is kept in a bounded map keyed by
  `(TenantId, TraceId)` (at most 10 000 traces, oldest evicted, evictions counted) for 5 minutes after the root
  `SpanEnded`, so late spans of a cancelled run follow their trace. A trace evicted or
  first seen without its root is decided with `root: None`.
- **Logs and metrics** use their trace's recorded decision when there is one. Otherwise
  (no trace id, a trace not decided yet or evicted, `ObservePipeline::metrics`, ingested
  logs) the selector is called with `SetContext { tenant_id, root: None }` and the
  result is used for that event only, never recorded, so a log emitted during a run
  cannot decide the run's set before its root is seen, and every event is still routed
  by its tenant. The tenant of a log is its `krusta.tenant.id` attribute and of a metric
  its `krusta.tenant.id` label (`default` when absent). The default set is only what the
  selector returns `None` for; a multi-tenant app with per-tenant sets should make its
  selector cover every tenant, as the docs show. Multiple configurations per request (#441) are sets chosen by tenant,
  agent or a root attribute such as a request header copied onto the root span by
  RFC 0014.
- **Sampling** happens at the same point and is decided once per trace, with the same
  map. It applies to span events only: logs and metrics of an unsampled trace are kept
  (as in OpenTelemetry) and go to the trace's set. `SamplingContext::root` takes a `SpanRecord`, so the pipeline passes a provisional
  record built from the root `SpanStart` (see "Storage exporter"): the root's attributes
  are what custom samplers read. Attributes set only at the end (the root's usage totals)
  are absent on this path, unlike on the `traces()` path; the sampler docs say so.
- **Retries.** A failed batch is retried while the error `is_retryable` and attempts
  remain, waiting `initial_backoff * 2^n` capped by `max_backoff`, with full jitter from
  the clock's nanoseconds (no `rand`), or the error's `retry_after` when it is set
  (waited in full up to 60 s; a longer `Retry-After` drops the batch as
  `RetriesExhausted`). New events queue meanwhile; a full queue drops
  them. A non-retryable error drops the batch at once.
- **`flush`** closes the open metric window of every series early and emits it as a
  `MetricWindow` (the next window starts at the flush; see "Metrics"), sends every partial batch now, waits for each worker to pass the sequence
  number that was current when `flush` was called, then calls each exporter's `flush`.
  `shutdown` does the same. Short-lived processes (CLI, serverless, tests) call it before
  exiting, so a 5 second process still exports its metrics.
- **Cancel safety (rule 33).** Workers are spawned tasks that do not depend on the
  caller's future. Dropping the pipeline's last handle closes the queues; each worker
  drains with a 5 second bound and then calls `shutdown`. After `shutdown`, `emit` from
  any clone drops the event and counts it as `DropReason::Shutdown`.
- **The run's guarantee changes from "exported" to "handed over".** RFC 0004 awaits the
  export before `RunFinished`, so a slow exporter delays the run. With the pipeline, a
  run's spans are queued before `RunFinished` and reach each exporter within
  `schedule_delay` when it is healthy. The agent's own `observe(Arc<dyn ObserveSink>)`
  option (emit `SpanStarted` as spans open, give tools a `MetricsContext`) is added by an
  RFC 0004 change (see "Impact on other RFCs"). It awaits `flush_trace` for the run's
  trace at run end (never the global `flush`, which would cut every metric window and
  batch on each run), bounded by
  `AgentBuilder::observe_flush_timeout` (default 2 s, zero to skip), ignoring a
  `timeout` answer, so Studio can usually read the trace when it sees `RunFinished` and
  a down collector costs a run at most that bound.

### Console exporter (`krusta-observe`)

```rust
/// Prints events for local debugging: one line per span start and end (with duration and
/// status), per log and per metric. Writes with `tokio::io::stderr` (no blocking I/O on
/// the runtime, rule 13).
#[derive(Debug)]
pub struct ConsoleExporter { format: ConsoleFormat }

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConsoleFormat {
    /// `12:00:01.234 ▶ chat my-model [model] 7f3a…/b1c2…`, indented by depth.
    #[default]
    Pretty,
    /// One `ObserveEvent` JSON object per line.
    JsonLines,
}

impl ConsoleExporter {
    pub fn new(format: ConsoleFormat) -> Self;
}
```

`krusta dev` adds it when `KRUSTA_OBSERVE_CONSOLE=1`.

### Storage exporter and write strategies

RFC 0013's `StoreExporter` writes finished spans with `TraceStore::write_spans`, which
upserts by `(tenant, trace_id, span_id)`. This RFC gives it an `EventExporter`
implementation and a strategy:

```rust
/// How the storage exporter writes span events.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum WriteStrategy {
    /// Every span event is written when its batch arrives: a start writes a provisional
    /// record, each update rewrites it, the end writes the final record. In-progress spans
    /// show at once. Most writes; for development and Studio.
    Realtime,
    /// Default. Events of one batch are merged per span and each span is written once per
    /// batch: final if it ended, provisional otherwise. In-progress spans show within
    /// `schedule_delay`.
    #[default]
    Batched,
    /// Only `SpanEnded` is written, once. In-progress spans never show. For append-only
    /// stores.
    InsertOnly,
    /// Every span event is appended as is, and the store folds them when it reads.
    /// In-progress spans show without rewriting rows. Needs a store whose
    /// `TraceStore::append_span_events` is implemented.
    EventSourced,
}

// Added to RFC 0013's `TraceStore`, with a default, so every store keeps compiling:
#[async_trait]
pub trait TraceStore: Send + Sync {
    // ... RFC 0013's methods ...

    /// Appends span events (`SpanStarted`, `SpanUpdated`, `SpanEnded`) of one tenant, to
    /// be folded into spans when read. Other events, and span events of another tenant
    /// (`SpanStart.tenant_id`, `SpanUpdate.tenant_id`, or `krusta.tenant.id` on
    /// `SpanEnded`), fail with `internal` and nothing is written. Stores that keep only
    /// whole spans keep the default.
    async fn append_span_events(&self, tenant: &TenantId, events: &[ObserveEvent])
        -> Result<()> {
        let _ = (tenant, events);
        Err(Error::unsupported("this trace store cannot append span events"))
    }
}

impl<S: TraceStore + ?Sized> StoreExporter<S> {
    /// Uses `strategy` (default `Batched`).
    pub fn with_strategy(self, strategy: WriteStrategy) -> Self;
}
```

With `EventSourced` on a store that keeps the default, the first export answers
`unsupported` (rule 22) and the pipeline drops the batch as `Rejected`, so the mistake
shows in `on_dropped` at once. `MemoryTraceStore` implements `append_span_events` (it
folds events on read), so the conformance suite and the #441 test "event-sourced shows
in-progress spans" run without ClickHouse; ClickHouse (#60) is the production target.

`Realtime` and `Batched` keep the merged state of each open span (its start plus
updates), keyed by `(TenantId, TraceId, SpanId)`, to write provisional records; that
state is bounded like the set map (10 000
open spans, oldest written as provisional and forgotten, counted). A `SpanUpdated` for a
span no longer in that state is skipped (there is no name, kind or start to write); the
`SpanEnded` that follows still writes the final record.

A **provisional record** is a `SpanRecord` with `end_time_unix_nano` equal to
`start_time_unix_nano`, status `unset` and the attribute `krusta.span.in_progress =
true`. The final record replaces it through the same upsert. Readers (Studio, trace
queries) show such a span as running. This keeps `SpanRecord` unchanged; if RFC 0014
makes the end time optional, the provisional record uses that instead and the attribute
is dropped. A process that dies leaves provisional records behind; retention removes
them with their trace, and Studio shows them as running with their start time.
RFC 0013's aggregations skip spans with `krusta.span.in_progress`, so running spans do not
count as zero-length spans. Trace summaries count them (so a trace whose spans are all
still running is listed) but leave them out of durations and mark the trace as running;
Studio's trace view shows them.

The storage exporter also writes logs (`LogStore`) and metrics (`MetricStore`) when
built with them (`with_logs(Arc<dyn LogStore>)`, `with_metrics(Arc<dyn MetricStore>)`),
grouping each batch by tenant like spans.

### Logs (#438)

```rust
/// Identifies a log record: 32 lowercase hex characters (128 bits, so random ids do not
/// collide within a tenant), made by the emitter. Makes writes idempotent (a retried
/// batch replaces, never duplicates) and cursors stable. Same derives, constructors
/// (`from_u128`, `TryFrom`) and schema as `TraceId`.
pub struct LogId(String);

/// Severity, the OpenTelemetry levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Severity {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Fatal,
    /// A level added by a newer version.
    #[serde(other)]
    Unknown,
}

impl Severity {
    /// The OpenTelemetry `SeverityNumber` of the level's lowest value: 1, 5, 9, 13, 17,
    /// 21; 0 for `Unknown`. Filters compare these numbers.
    pub const fn number(self) -> u8;
    /// The level of an OpenTelemetry `SeverityNumber` (1-4 trace, 5-8 debug, ...);
    /// `Unknown` for 0 and out-of-range numbers.
    pub const fn from_number(number: u8) -> Self;
}

/// A log record, aligned with the OpenTelemetry log data model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct LogRecord {
    pub log_id: LogId,
    /// When the event happened.
    pub time_unix_nano: UnixNanos,
    pub severity: Severity,
    /// The message. At most 16 KiB; the emitter (the layer, or the ingestion route) cuts
    /// longer messages at a character boundary and sets `krusta.log.truncated = true`.
    /// An ingested OTLP body that is not a string is stored as its JSON text (bytes as
    /// base64, as OTLP/JSON writes them, with a small hand-written encoder: no new
    /// dependency).
    pub body: String,
    /// Where it came from: the `tracing` target or the OpenTelemetry instrumentation
    /// scope name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// The span that was current when the event was emitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<SpanId>,
    /// Fields of the event, plus `krusta.tenant.id` (as on spans) and `krusta.run.id`
    /// when inside a run.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
}
```

**The `tracing` layer.** `KrustaLogLayer` (in `krusta-observe`) is a
`tracing_subscriber::Layer` that turns events at or above a minimum level into
`LogRecord`s and emits them to an `ObserveSink`:

```rust
#[derive(Debug, Clone)]
pub struct KrustaLogLayer { /* sink, min level, field limits */ }

impl KrustaLogLayer {
    /// Emits events at `Level::INFO` and above. Events emitted while an exporter runs
    /// are skipped (pipeline workers set a task-local flag around `export`), and so are
    /// events whose target starts with `krusta_observe` or `krusta_otlp` (the pipeline's
    /// own warnings, and tasks an HTTP client spawns outside the flag), so exporters
    /// cannot feed themselves.
    pub fn new(sink: Arc<dyn ObserveSink>) -> Self;
    /// The lowest level emitted.
    pub fn min_level(self, level: tracing::Level) -> Self;
    /// Whether only events inside runs (with a current Krusta span) are kept. Default
    /// `RunsOnly::No`.
    pub fn runs_only(self, runs_only: RunsOnly) -> Self;
    /// The tenant of logs emitted outside any Krusta span. Default `default`.
    pub fn tenant(self, tenant: TenantId) -> Self;
}

/// Whether the layer keeps only events inside runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunsOnly {
    /// Every event at or above the level.
    #[default]
    No,
    /// Only events with a current Krusta span.
    Yes,
}
```

The trace and span ids come from the **current Krusta span**, which RFC 0014 (#437)
defines as the bridge between Krusta spans and `tracing` spans: the agent runs each
run segment, model call and tool call inside one of three `tracing` spans of its own
(target `krusta_agent`; `krusta.agent.run`, `krusta.agent.model_call`,
`krusta.agent.tool_call`) with the fields `tenant_id`, `run_id`, `trace_id` and
`span_id`. The layer trusts only those spans, stores their ids as a `CurrentSpan`
extension, and for each event uses the nearest one whose tenant and run are set (see RFC
0014, "Correlation for logs"). Its rustdoc, and `Server::log_layer()`'s, say the
subscriber's filter must enable `krusta_agent=info`.
Until RFC 0014 lands, the layer records logs without trace ids. The tenant comes from
the current Krusta span too; a log outside any (or before the bridge exists) goes under
the layer's `tenant(TenantId)` setting, default `default`. In a multi-tenant server those
logs would be readable by `observe:read` callers of that tenant, so the layer goes into the
user's own subscriber and cannot be forced: `krusta-server` offers
`Server::log_layer()`, which returns the layer with `RunsOnly::Yes` when tenancy is
on (RFC 0011), and the docs say why. Event fields named `krusta.*` are dropped (counted),
then the layer sets `krusta.tenant.id` and `krusta.run.id` itself, so a field cannot
change a log's tenant or run. Fields become attributes
(at most 32 per event, values cut at 1 KiB); the `message` field becomes the body.

Log bodies and fields can hold personal data. The span processors of RFC 0014
(redaction) run on `LogRecord` body and attributes too, before any exporter; that RFC
defines how a processor sees a log.

`tracing::Level` and `tracing_subscriber::Layer` appear in this public API on purpose:
the layer exists to plug into the user's `tracing` subscriber, so hiding those types
would only add a wrapper.

`tracing-subscriber` is a new direct dependency of `krusta-observe` (rule 5). It is
already in the dependency tree, it is the only way to write a `Layer` that composes with
the user's own subscriber, and features stay minimal (`registry`, `std`). Approval is
asked in the PR that adds the layer.

**Storage and query.**

```rust
/// Durable log storage, with the conventions of `TraceStore` (RFC 0013).
///
/// # Contract (checked by `krusta_testkit::log_store::run_all`)
///
/// - Reads never return another tenant's records.
/// - `write_logs` fails with `internal` and writes nothing when a record's
///   `krusta.tenant.id` attribute differs from `tenant`, as `write_spans` does.
/// - Writing a record whose `(tenant, log_id)` exists replaces it.
/// - `query_logs` orders by time, newest first, then log id; cursors are opaque and stable.
/// - `prune_logs` deletes up to `limit` records older than `before` and returns how many.
#[async_trait]
pub trait LogStore: Send + Sync {
    /// Writes records of one tenant.
    async fn write_logs(&self, tenant: &TenantId, logs: &[LogRecord]) -> Result<()>;
    /// Lists records that match `filter`.
    async fn query_logs(&self, tenant: &TenantId, filter: &LogFilter, page: &PageRequest)
        -> Result<Page<LogRecord>>;
    /// Deletes old records of any tenant.
    async fn prune_logs(&self, before: UnixNanos, limit: u32) -> Result<u64>;
}

/// Conditions on log records (AND). Validated in `TryFrom` of its wire form.
/// Built through `LogFilter::new()` and `with_*` setters, which validate, or from JSON
/// through `TryFrom`. `LogStore::query_logs` validates again and answers `invalid_input`,
since public fields can be changed after building.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct LogFilter {
    #[serde(default)]
    pub time: TimeRange,
    /// This severity and above. `unknown` answers `invalid_input`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_severity: Option<Severity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<SpanId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Exact scope (target).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// The body contains this text (case-sensitive, 1 to 256 bytes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// At most 20 conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attributes: Vec<AttributeFilter>,
}
```

`GET /v1/logs` (query string: `start`, `end`, `min_severity`, `trace_id`, `run_id`,
`text`, `limit`, `cursor`) and `POST /v1/logs/query` (a `LogFilter`) answer
`Page<LogRecord>` under the 10 second store timeout. With authentication on, a caller
filtering by a `run_id` or `trace_id` it owns (RFC 0006 and RFC 0013 ownership) reads
those logs; any other query, including logs outside runs, needs the `observe:read`
scope. Retention: `RetentionPolicy` gains optional `logs_max_age`
and `metrics_max_age` (default: the same as traces). Studio gets a Logs page linking each record to its trace.

### Metrics (#439)

```rust
/// A metric name: 1 to 255 bytes, starting with an ASCII letter, then `[A-Za-z0-9_./-]`
/// (the OpenTelemetry instrument name rule). Built with `TryFrom<&str>` /
/// `TryFrom<String>`; derives and schema like `ToolName`. Any valid name parses, so
/// Krusta's own metrics (`krusta.metrics.overflow`, `krusta.metrics.dropped`,
/// `krusta.ingest.dropped_attributes`, recorded by the pipeline under the tenant whose
/// event caused them) round-trip through JSON and can be queried. The `krusta.` and
/// `gen_ai.` prefixes are reserved only for recording: `MetricsContext` rejects them.
pub struct MetricName(String);

/// Identifies who aggregated a window: one pipeline (random when it starts) and one of
/// its exporters. 16 lowercase hex characters, the first 64 bits of the SHA-256 of the
/// pipeline's random id and the `ExporterName`, so two exporters of one pipeline that
/// write to the same store (a store exporter in two sets) never share a key. Same shape
/// as `SpanId`.
pub struct WriterId(String);

/// The kind of instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MetricKind {
    /// Adds a non-negative amount (refunds issued, documents retrieved).
    Counter,
    /// Records the current value (queue depth); the last value in a window wins.
    Gauge,
    /// Records a distribution (latency, document size).
    Histogram,
    #[serde(other)]
    Unknown,
}

/// One measurement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct MetricPoint {
    pub name: MetricName,
    pub kind: MetricKind,
    /// Finite; non-negative for counters.
    pub value: f64,
    /// UCUM unit (`ms`, `By`, `{refund}`), at most 63 ASCII characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// At most 16 labels; values at most 256 bytes.
    /// `krusta.tenant.id` is set by the context; a caller label starting with `krusta.`,
    /// or `otel.metric.overflow`, answers `invalid_input`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<AttributeKey, String>,
    pub time_unix_nano: UnixNanos,
    /// The span that was current, kept as an exemplar after aggregation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<SpanId>,
}

/// Records metrics, correlated with the current span when there is one. Cheap to clone.
/// A context without a sink (`MetricsContext::disabled`, the default in tests) validates
/// and discards.
#[derive(Debug, Clone)]
pub struct MetricsContext { /* Option<Arc<dyn ObserveSink>>, TenantId, Option<(TraceId, SpanId)> */ }

impl MetricsContext {
    /// Records nothing.
    pub fn disabled() -> Self;
    /// Records to `sink` under `tenant`, with no trace correlation.
    pub fn new(sink: Arc<dyn ObserveSink>, tenant: TenantId) -> Self;
    /// The same context, correlated with a span.
    pub fn with_span(&self, trace_id: TraceId, span_id: SpanId) -> Self;

    /// Adds `value` to a counter. `invalid_input` for a negative or non-finite value or
    /// invalid labels; nothing is recorded then.
    pub fn counter(&self, name: &MetricName, value: f64, labels: &[(&str, &str)])
        -> Result<()>;
    /// Sets a gauge.
    pub fn gauge(&self, name: &MetricName, value: f64, labels: &[(&str, &str)])
        -> Result<()>;
    /// Records a histogram value.
    pub fn histogram(&self, name: &MetricName, value: f64, labels: &[(&str, &str)])
        -> Result<()>;
    /// The general form behind the three above.
    /// `MetricKind::Unknown`, or a name starting with `krusta.` or `gen_ai.` (reserved
    /// for Krusta), answers `invalid_input`. (#439 sketches
    /// `emit(name, value, labels)`; the kind is added because a value alone does not say
    /// how to aggregate it.)
    pub fn emit(&self, kind: MetricKind, name: &MetricName, value: f64,
        labels: &[(&str, &str)]) -> Result<()>;
}
```

```rust
let refunds = MetricName::try_from("refunds_issued")?;
ctx.metrics().counter(&refunds, 1.0, &[("reason", "damaged")])?;
```

The name is a `MetricName` (rule 9), built once, usually in a `LazyLock` or the tool's
constructor. Labels are plain pairs because they are usually literals; they are checked
on each call.

**Where it is reachable.** `ToolContext`, the workflow step context, the processor context
(RFC 0014) and the scorer context (RFC 0016) each get a `metrics()` accessor returning
`&MetricsContext` correlated with the current span. Outside a run,
`ObservePipeline::metrics(tenant)` gives an uncorrelated context. Adding the accessor to
`ToolContext` is additive; the RFCs that own the other contexts are updated in the
implementation PR (rule 36).

**Aggregation and cardinality.** Metric events are measurements. For exporters that ask
(`MetricsMode::Aggregated`, the OTLP and storage exporters), the pipeline aggregates them
at `emit`, in memory beside the exporter's queue, and puts only closed windows in the
queue; a slow or retrying exporter therefore cannot make raw measurements overflow its
queue or push spans out, and totals stay right. Raw exporters (`MetricsMode::Raw`, the
console) get each measurement through their queue, with the usual drop reporting.

```rust
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MetricsConfig {
    /// Length of an aggregation window: 10, 15, 20, 30 or 60 s, so windows of every
    /// process line up on the minute. Default 60 s.
    pub window: Duration,
    /// Series (distinct label sets) per metric name and tenant at most. Default 2000,
    /// the OpenTelemetry SDK's default cardinality limit.
    pub max_series: usize,
    /// Series across all names and tenants at most. Default 100 000. Above it, new
    /// series fold into their metric's overflow series; once overflow series themselves
    /// reach 10 000, further new names are dropped and counted in
    /// `krusta.metrics.dropped`. Only open windows are kept, so memory stays bounded.
    pub max_total_series: usize,
    /// Histogram bucket bounds. Default: OpenTelemetry's explicit bucket default
    /// (0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000).
    pub histogram_bounds: Vec<f64>,
    /// Exemplars (trace and span ids) kept per series and window. Default 4.
    pub max_exemplars: usize,
}

impl Default for MetricsConfig { /* the defaults above */ }

/// What a metric exporter receives (`EventExporter::metrics_mode`, in `krusta-core`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetricsMode {
    /// `ObserveEvent::MetricWindow`, one per series and window.
    #[default]
    Aggregated,
    /// `ObserveEvent::Metric`, one per measurement.
    Raw,
}
```

When a metric already has `max_series` series in a window, a measurement with a new label
set is **folded** into one overflow series per metric and tenant, whose labels are
`krusta.tenant.id` and `otel.metric.overflow`,
as the OpenTelemetry metrics SDK specifies (the label is the string `"true"` in
`MetricAggregate` and the boolean `true` in OTLP), and the fold is counted in the
`krusta.metrics.overflow` counter. Nothing is silently lost: totals stay right, only the
breakdown is lost for the extra series.

Aggregated windows are exported as `ObserveEvent::MetricWindow`:

```rust
/// One series (a name and a label set) over one window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct MetricAggregate {
    pub name: MetricName,
    pub kind: MetricKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<AttributeKey, String>,
    /// Window start (inclusive) and end (exclusive).
    pub start_time_unix_nano: UnixNanos,
    pub end_time_unix_nano: UnixNanos,
    /// Measurements in the window.
    pub count: u64,
    /// Sum of the values (counters and histograms; gauges too, for averages).
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    /// The last value recorded in the window (what a gauge reports).
    pub last: f64,
    /// Histograms only: counts per bucket, `histogram_bounds.len() + 1` entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buckets: Option<HistogramBuckets>,
    /// Spans that recorded a value in the window, at most `max_exemplars`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exemplars: Vec<Exemplar>,
    /// Who aggregated it (pipeline and exporter, see `WriterId`). Stores key on it so two
    /// processes, or two exporters of one process, never overwrite each other.
    pub writer: WriterId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
/// Built with `HistogramBuckets::new(bounds, counts)`, which checks `counts.len() ==
/// bounds.len() + 1` and finite increasing bounds.
pub struct HistogramBuckets {
    /// Upper bounds, increasing.
    pub bounds: Vec<f64>,
    pub counts: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
/// Built with `Exemplar::new(value, time, trace_id, span_id)`.
pub struct Exemplar {
    pub value: f64,
    pub time_unix_nano: UnixNanos,
    pub trace_id: TraceId,
    pub span_id: SpanId,
}
```

The OTLP exporter sends
cumulative sums by default (`Temporality::Cumulative`) and delta on request
(`Temporality::Delta`, which Datadog and Azure Monitor prefer). For cumulative sums it
keeps a running total per series, bounded by `OtlpExporterBuilder::max_series` (default
100 000, like `max_total_series`; new series above it fold into their metric's overflow
series). Histograms are explicit-bucket; exponential
histograms, which Azure Monitor prefers, are an open question.

`flush` closes windows early instead of sending them twice: a window ends at the flush
and the next starts there and ends on the original aligned boundary, so every
measurement is in exactly one window and windows line up on the minute again. Cumulative
and delta sums therefore never count a window twice; stores accept windows shorter than
`window` (their key is the start). The cumulative state keeps one running total per
series for the life of the process (series that skip a window keep their total), bounded
by `OtlpExporterBuilder::max_series` as above. A test flushes mid-window under both temporalities
and checks the totals.

`MetricStore` stores aggregates keyed by `(tenant, name, labels, window_start, writer)`,
so a retried write replaces and two processes do not overwrite each other; queries sum
across writers:

```rust
/// Durable storage of metric windows, with the conventions of `TraceStore` (RFC 0013).
///
/// # Contract (checked by `krusta_testkit::metric_store::run_all`)
///
/// - Reads never return another tenant's aggregates.
/// - `write_metrics` fails with `internal` and writes nothing when an aggregate's
///   `krusta.tenant.id` label differs from `tenant`.
/// - Writing an aggregate whose `(tenant, name, labels, start, writer)` exists replaces
///   it (a retried write).
/// - `query_metrics` combines the windows of every writer: `sum` and `count` add, `min`
///   and `max` take the extreme, `avg` is total sum over total count, `last` adds the
///   `last` of each writer whose latest window ends within the bucket's final 60
///   seconds (the longest window; a writer that stopped earlier, such as a process
///   before a restart or a finished CLI run, no longer counts), `approx_percentile`
///   merges the bucket counts of windows whose bounds equal the newest window's
///   (windows without buckets or with other bounds are left out). Rows follow `AggregateResult`'s order (RFC 0013).
/// - An invalid `MetricQuery` (see its limits) answers `invalid_input` before reading.
/// - `prune_metrics` deletes up to `limit` windows of any tenant that ended before
///   `before` and returns how many.
#[async_trait]
pub trait MetricStore: Send + Sync {
    /// Writes windows of one tenant.
    async fn write_metrics(&self, tenant: &TenantId, aggregates: &[MetricAggregate])
        -> Result<()>;
    /// Combines stored windows.
    async fn query_metrics(&self, tenant: &TenantId, query: &MetricQuery)
        -> Result<AggregateResult>;
    /// Deletes old windows.
    async fn prune_metrics(&self, before: UnixNanos, limit: u32) -> Result<u64>;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
/// Built with `MetricQuery::new(name, time, agg)` and `with_*` setters, which validate,
/// or from JSON through `TryFrom`; `query_metrics` validates again.
pub struct MetricQuery {
    pub name: MetricName,
    pub time: TimeRange,
    /// Label equality conditions, at most 10.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<AttributeKey, String>,
    /// 0 to 3 label keys.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<AttributeKey>,
    pub agg: MetricAgg,
    /// A multiple of 60 000 (one minute, the longest window), up to 31 days; absent: one
    /// bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_ms: Option<u64>,
    /// Groups returned at most, by value descending (1 to 1000, default 100).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}
```

`MetricQuery` is validated in `TryFrom` of its wire form with RFC 0013's
`AggregateQuery` limits: `time` bounded on both ends and at most 400 days long, at most
10 000 rows (buckets times `limit`), `ApproxPercentile.p` from 1 to 99, label keys valid
`AttributeKey`s. `AggregateResult.truncated` is set when groups beyond `limit` were left
out.

```rust
/// How metric windows are combined. Tagged with `type`. Not `NumericAgg`, because
/// percentiles here are estimated from buckets, not exact as in RFC 0013.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MetricAgg {
    /// Sum of values (counters, histograms).
    Sum,
    /// Number of measurements.
    Count,
    Avg,
    Min,
    Max,
    /// The latest value (gauges): summed across the writers still reporting at the end
    /// of the bucket (see `MetricStore`).
    Last,
    /// Histograms only: estimated by linear interpolation inside the bucket, 1 to 99.
    ApproxPercentile { p: u8 },
}
```

Like `FilterOp` in RFC 0013, `MetricAgg` has no `#[serde(other)]` fallback: an unknown
aggregation must fail, not return something else.

`POST /v1/metrics/query` takes a `MetricQuery` and needs the `observe:read` scope, like
aggregations in RFC 0013.

### Scores and feedback

RFC 0017 defines `ScoreRecord` (target trace, span or run; `source`; time in milliseconds)
carrying RFC 0016's `Score` (`scorer`, `value` in `[0, 1]`, `direction`, `kind` code,
judge or human, optional `label` and `reason`); feedback is a `ScoreRecord` with source
`feedback`. The PR that adds them adds `ObserveEvent::Score`, one event for every source.
Its signal is `Signal::Feedback` for the judgments of people (sources `feedback` and
`annotation`) and `Signal::Scores` for machine scores (`experiment`, `online`, and a
source this version does not know). Exporters map them as follows: a score with a
`label` is categorical, otherwise numeric; `source` says where it came from (`annotation`
is a reviewer's). OTLP has no score signal, so `OtlpExporter` does not accept `Scores` or
`Feedback`; vendor exporters below send them through each vendor's REST API.

### OTLP export of logs and metrics (`krusta-otlp`)

`OtlpExporter` implements `EventExporter` besides `TraceExporter`: spans go to
`/v1/traces`, logs to `/v1/logs`, aggregated metrics to `/v1/metrics`, under the base
endpoint (`OTEL_EXPORTER_OTLP_ENDPOINT`) or the per-signal endpoints
(`OTEL_EXPORTER_OTLP_{TRACES,LOGS,METRICS}_ENDPOINT`), as the OTLP exporter
specification says. In code, `base_endpoint(url)` sets all three, and
`logs_endpoint(url)` and `metrics_endpoint(url)` join today's `endpoint(url)` (traces).
A signal without an endpoint is not accepted. `from_env` accepts `http/protobuf` besides
`http/json`, and `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` values `cumulative`
and `delta`; `lowmemory` answers `unsupported`. To report partial success the exporter
parses the response body, still read within the existing 64 KiB cap. It still makes one
attempt per call. Its status mapping changes so the pipeline retries exactly what the
OTLP specification lists as retryable (429, 502, 503, 504), plus 408 (the collector's
own request timeout, which a later attempt can pass), and nothing else:

| Answer | `ErrorCode` | Retried |
|---|---|---|
| 401, 403 | `unauthorized` | no |
| 408, request timeout or connect timeout | `timeout` | yes |
| 429 | `rate_limited` (with `retry_after` from `Retry-After`) | yes |
| 502, 503, 504, network error | `backend` (with `retry_after` when sent) | yes |
| 400, 413 and other 4xx | `backend` marked `never_retry()`: the collector refused what we sent | no |
| 500, 501 and other 5xx | `backend` marked `never_retry()` | no |

Today every non-2xx answer other than 401, 403 and 429 is a retryable `backend`; the PR
that adds `EventExporter` to `krusta-otlp` changes it and its tests.

The builder gains `protocol(OtlpProtocol)`:

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum OtlpProtocol {
    /// `application/json`, today's only encoding.
    #[default]
    HttpJson,
    /// `application/x-protobuf`, the encoding the OTLP/HTTP specification makes the
    /// default and the one some vendors require.
    HttpProtobuf,
}

/// How metric sums are reported (`OtlpExporterBuilder::temporality`,
/// `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Temporality {
    /// Totals since the process started (the OpenTelemetry default).
    #[default]
    Cumulative,
    /// The change in each window.
    Delta,
}
```

### Vendor presets (#159)

Langfuse, LangSmith and Datadog accept OTLP and read the GenAI conventions Krusta
already writes, so spans need no new crate: each is a constructor on
`OtlpExporterBuilder` that sets the endpoint, headers and accepted signals.

| Preset | Endpoint | Headers | Signals | Protocol |
|---|---|---|---|---|
| `langfuse(host, public_key, secret_key)` | `{host}/api/public/otel/v1/traces` | `authorization: Basic base64(public:secret)`, `x-langfuse-ingestion-version: 4` | spans | JSON or protobuf |
| `langsmith(otel_base, api_key)` | `{otel_base}/v1/traces`, where `otel_base` is `{api_url}/otel` in the cloud and `{host}/api/v1/otel` self-hosted | `x-api-key`; optionally `langsmith-agent-id` and `langsmith-agent-environment` together (the builder takes both or neither) or the legacy `langsmith-project` alone | spans | protobuf |
| `datadog(site, api_key)` | `https://otlp.{site}/v1/traces` | `dd-api-key`, `dd-otlp-source: llmobs`, `dd-llmobs-enabled: true`; resource attribute `dd_llmobs_enabled=true` | spans | protobuf |

Basic authentication is built with `reqwest`'s `basic_auth` (no new dependency). The
LangSmith environment is an enum (`Local`, `Development`, `Staging`, `Production`), the
only values LangSmith accepts. The `datadog` preset is Datadog's agentless LLM
Observability mode: it sends straight to the intake, with no Datadog Agent. The protocol column is what each vendor documents; each preset is tested against a
recorded request (#159 acceptance). Secrets are kept out of `Debug` like today's headers.
Each preset accepts only the signals the vendor stores: Langfuse discards OTLP metrics
and has no logs endpoint, so sending them would only cost bandwidth.

**Azure Monitor** takes OTLP only through the OpenTelemetry Collector or the Azure
Monitor Agent, with Microsoft Entra authentication, and expects delta metrics. Krusta
supports that path instead of adding a preset: `OtlpExporter` with `Temporality::Delta`
to a Collector, with a documented Collector configuration. #159's "tested against a
recorded or fake endpoint" is met for Azure by a test of that exporter configuration
against a fake Collector; the docs say which part runs in Azure.

**Scores and feedback** go through each vendor's REST API, which is not OTLP. Those
exporters are new backend crates (`krusta-langfuse`, `krusta-langsmith`,
`krusta-datadog`, rule 21), implementing `EventExporter` for `Signal::Scores` and
`Signal::Feedback` only, without depending on `krusta-otlp` (rule 23). A user adds both
to the same exporter set. Datadog's evaluation API needs trace and span ids as decimal
strings; the conversion lives in that crate.

The Datadog `dd-trace` bridge (joining an active Datadog context in real time) needs a
Datadog tracer in Rust and is left out of this RFC (see "Open questions"); it moves to its
own issue, opened before #159 closes, so #159 can close with the exporters.

### OTLP ingestion (#55)

`krusta-server` accepts OTLP/HTTP:

| Route | Body | Answer |
|---|---|---|
| `POST /v1/otlp/v1/traces` | `ExportTraceServiceRequest` | `ExportTraceServiceResponse` |
| `POST /v1/otlp/v1/logs` | `ExportLogsServiceRequest` | `ExportLogsServiceResponse` |

An SDK points its base endpoint at `https://<server>/v1/otlp` and appends the signal
path itself. Metrics ingestion is left out of this phase. Error answers (4xx, 5xx) carry
a `google.rpc.Status` body in the request's encoding, as the OTLP specification
requires, not Krusta's JSON error body.

The OpenTelemetry Python SDK's default exporter is gRPC; the documented sample (the #55
exit gate) sets `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`.

- **Encodings.** `application/x-protobuf` and `application/json`; anything else answers
  `415`. The answer uses the request's encoding. `content-encoding: gzip` answers `415`
  until a decompressor is approved (see "Open questions").
- **Auth and tenant.** The server's authentication applies (an SDK sends
  `authorization: Bearer ...` through `OTEL_EXPORTER_OTLP_HEADERS`). With authentication
  on, the caller needs the `observe:write` scope, a placeholder carried and checked the
  same way as RFC 0013's `observe:read` until roles land (RFC 0011, Phase 6). Spans and
  logs are stored under the caller's tenant (RFC 0013, `TraceStore`).
- **Reserved attributes.** Every `krusta.*` attribute in the request, on spans, logs and
  resources, is removed before anything else (a valid `krusta.span.kind` is read into
  `SpanRecord.kind` first, so spans forwarded from another Krusta server keep their
  kind); then `krusta.tenant.id` (the caller's
  tenant) and `krusta.ingest.source = "otlp"` are set. A caller therefore cannot attach
  its spans to another user's run (`krusta.run.id`, which RFC 0013 uses for ownership),
  fake a running span (`krusta.span.in_progress`) or pass as a Krusta span. Within its
  own tenant, a caller with `observe:write` may still overwrite a span with the same
  ids, or attach logs to any trace id of its tenant (OTLP logs keep their own trace id);
  that scope is meant for collectors and admins, and the docs say so.
- **Limits (rule 30), enforced while decoding, for protobuf and JSON alike.** Request
  body at most 4 MiB as received (configurable on `ServerBuilder`, `413` above; the OTLP
  specification suggests larger limits, and Collectors that batch more should lower
  their batch size). At most `max_ingest_items` spans or log records per request
  (default 1000, `413` above, so a request always fits the queues). At most 128
  attributes per span, log or resource (the decoder skips the rest and counts them in
  `krusta.ingest.dropped_attributes`), attribute values cut at 64 KiB, `AnyValue`
  nesting at most 8 levels and 128 entries per array or key-value list, at most 128
  events and 128 links per span with 32 attributes each, at most 1 MiB of attribute
  bytes per span or log record. The decoder also keeps a budget
  of decoded bytes (4 times the body size): above it the request answers `413`, so a
  body of many tiny fields cannot expand into far more memory than it took to send.
- **Partial success.** Invalid items (all-zero or malformed ids, end before start) are
  rejected one by one; the answer's `partial_success` gives `rejected_spans` or
  `rejected_log_records` and the first error message, as OTLP specifies. A request that
  cannot be decoded answers `400`.
- **Back-pressure.** The route emits with `ObservePipeline::try_emit_all`: when a queue of
  an exporter that takes ingested events cannot hold the whole request (by event count
  or by `max_ingest_bytes`), it answers `429`
  with `retry-after: 1` instead of accepting and dropping, so the SDK retries. Exporters
  set to `Ingested::Skip` do not count, so a slow forwarder that skips ingested events
  never blocks ingestion.
- **Per-tenant concurrency.** At most `IngestConfig::concurrency_per_tenant` (default 4)
  ingestion requests of one tenant run at once, and at most `max_concurrent` (default 16)
  across tenants, bounding decode memory; more answer `429` with `retry-after: 1`. This
  limits, but does not fully prevent, one busy tenant from using most of the ingest
  share, the 10 000-entry decision and open-span maps or `max_total_series` (a crowded
  tenant's decisions are evicted and its new series overflow; nothing leaks); per-tenant
  quotas wait for RFC 0011's limits.
- **Size settings agree.** `ServerBuilder::build` answers `invalid_input` when the decode
  budget (4 times `max_body_bytes`) exceeds the `max_ingest_bytes` of an exporter that
  takes ingested events, and a request whose decoded size exceeds it answers `413`, so a
  request never gets `429` forever.
- **Minimum level.** Ingested logs below `IngestConfig::min_severity` (default `Severity::Trace`,
  everything) are counted and dropped, like the layer's `min_level`.
- **Log ids.** OTLP logs have no id, so an ingested log's `LogId` is the first 128 bits
  of the SHA-256 (computed in `krusta-server`, which already depends on `sha2`) of its trace id, span id, time,
  severity, scope, body and attributes. A retried request replaces instead of
  duplicating; two identical records at the same nanosecond collapse into one, which
  the docs say.
- **Processors.** Ingested spans go through the span processors of RFC 0014 (redaction
  applies to them too) before the sampler and exporters.

**Mapping.** Each OTLP span becomes a `SpanRecord`:

- Ids are hex, as Krusta's own. The OTLP span kind is kept in `otel.span.kind`.
- Resource attributes are copied onto each span when the span does not have the key
  (`service.name` at least), since `SpanRecord` has no resource.
- `SpanKind` from `gen_ai.operation.name`: `chat`, `text_completion`,
  `generate_content` and `embeddings` give `model`; `execute_tool` gives `tool`;
  `invoke_agent` and `create_agent` give `agent`; anything else, or no attribute, gives
  `custom`. A `krusta.span.kind` read before stripping (see above) wins.
- Deprecated GenAI names are copied to their current names when the current one is
  absent: `gen_ai.system` to `gen_ai.provider.name`, `gen_ai.usage.prompt_tokens` to
  `gen_ai.usage.input_tokens`, `gen_ai.usage.completion_tokens` to
  `gen_ai.usage.output_tokens`. The original keys stay.
- Status: OTLP `STATUS_CODE_ERROR` gives `error` with the status message, `OK` gives
  `ok`, unset gives `unset`.
- Each ingested span and log gets `krusta.ingest.source = "otlp"`. An exporter added with
  `BatchConfig::ingested = Ingested::Skip` does not receive ingested spans and logs,
  which avoids a loop when a server both ingests and forwards to the same collector.
- Events and links are kept as attributes (`otel.events`, `otel.links`, JSON arrays,
  within the limits above) until RFC 0014 decides whether `SpanRecord` gets them.

Tokens and latency per span (#55) come from the same attributes Krusta's own model spans
carry, so RFC 0013's aggregations work on ingested spans. Cost is `krusta.usage.cost_usd`,
which RFC 0013 computes from a `PriceTable` (#57) when a span is recorded; ingestion strips
`krusta.*`, so after `genai::normalize` the route computes it from the server's
`PriceTable` (provider, model, token counts) when one is configured. Until #57 adds the
`PriceTable`, ingested spans have tokens but no cost, and #55 stays open for that part.
The GenAI conventions are still marked "Development" upstream and now live in their own
repository; the mapping table is kept in one function (`krusta_otlp::genai::normalize`)
so a rename is one change with a test.

**Protobuf.** `krusta-otlp` gets a small hand-written protobuf reader and writer for the
OTLP messages it maps (trace, logs and metrics service requests and responses), with
round-trip tests against fixtures captured from the OpenTelemetry Python and JavaScript
SDKs. The wire format is varints and length-delimited fields; unknown fields are skipped.
No new dependency. The reader checks every length against the remaining input and
applies the limits above as it goes.

### Server wiring (`krusta-server`)

```rust
impl ServerBuilder {
    /// The pipeline the server's agents, routes and ingestion emit to.
    pub fn observe(self, pipeline: ObservePipeline) -> Self;
    /// Where `/v1/logs` reads.
    pub fn log_store(self, store: Arc<dyn LogStore>) -> Self;
    /// Where `/v1/metrics/query` reads.
    pub fn metric_store(self, store: Arc<dyn MetricStore>) -> Self;
    /// OTLP ingestion limits (body size, concurrency per tenant, minimum log level).
    pub fn ingest(self, config: IngestConfig) -> Self;
}

impl Server {
    /// A `KrustaLogLayer` emitting to the server's pipeline, with `RunsOnly::Yes` when
    /// tenancy is on; `None` without a pipeline. For the app's own subscriber.
    pub fn log_layer(&self) -> Option<KrustaLogLayer>;
}

/// Limits of the OTLP ingestion routes. Validated by `ServerBuilder::build`
/// (`invalid_input` for zero values).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IngestConfig {
    /// Default 4 MiB.
    pub max_body_bytes: usize,
    /// Default 4.
    pub concurrency_per_tenant: usize,
    /// Default `Severity::Trace`.
    pub min_severity: Severity,
    /// Ingestion requests decoded at once across all tenants. Default 16.
    pub max_concurrent: usize,
}

impl Default for IngestConfig { /* the defaults above */ }
```

These live behind a new `observe` feature of `krusta-server`. It brings in
`krusta-observe` and `krusta-otlp` with default features off: the protobuf codec and
`genai::normalize` sit behind a `codec` feature of `krusta-otlp` that does not pull
`reqwest`, and the exporter is its default `exporter` feature. The server therefore gains
no HTTP client. Without a pipeline the ingestion routes answer
`unsupported` (`501`); without a log or metric store the read routes do the same. The
routes are described in the OpenAPI spec (`spec/openapi/v1.yaml`), as #438 asks.

Backends for the suites and for #438 and #439's "stored in the Observe store":
`MemoryLogStore` and `MemoryMetricStore` in `krusta-core` (`memory`), and SQLite and
Postgres tables added by a migration in each backend, `tenant_id` first in every key, as
RFC 0013 does for spans:

- `krusta_logs(tenant_id, log_id, time_ns, severity_number, scope, trace_id, span_id,
  run_id, body, attributes)`, primary key `(tenant_id, log_id)`, indexes on
  `(tenant_id, time_ns DESC, log_id)`, `(tenant_id, trace_id)` and `(tenant_id, run_id)`.
- `krusta_metrics(tenant_id, name, labels_key, labels, start_ns, end_ns, writer, kind,
  unit, count, sum, min, max, last, buckets, exemplars)`, primary key
  `(tenant_id, name, labels_key, start_ns, writer)`, where `labels_key` is the labels'
  canonical JSON (keys sorted, as `BTreeMap` serializes them).

### Impact on other RFCs and order of work

- **RFC 0003** (Proposed): the connector table gains `EventExporter`, `LogStore` and
  `MetricStore`; updated in the first implementation PR.
- **RFC 0004** (Accepted): two PRs (rule 1). First, before any queuing exporter
  ships, the "Export" guarantee is rewritten: with a queuing exporter such as the
  pipeline, a run's spans are handed over, not exported, before `RunFinished`. Then
  `AgentBuilder::observe(Arc<dyn ObserveSink>)` and `observe_flush_timeout` (emit spans
  as they start and end, a `MetricsContext` in `ToolContext`, a bounded `flush_trace` at
  run end), before the agent code. Until then, agents use the pipeline through `traces()`
  and `ToolContext::metrics()` is a disabled context.
- **RFC 0006** (Accepted): the new routes (`/v1/otlp/v1/*`, `/v1/logs`,
  `/v1/logs/query`, `/v1/metrics/query`), their OTLP error bodies and the
  `observe:write` scope get their own RFC 0006 PR, together with RFC 0013's route changes
  if they land at the same time.
- **RFC 0012** (Proposed): `ToolContext::metrics()`, updated in the metrics PR.
- **RFC 0013**: `StoreExporter` gains `EventExporter` and `WriteStrategy`; `TraceStore`
  gains `append_span_events` with an `unsupported` default; aggregations skip
  `krusta.span.in_progress` spans, and summaries count them without their duration and
  gain an optional `running: bool` field (additive; `true` while any span of the trace
  is in progress); `RetentionPolicy` (made `#[non_exhaustive]` first) gains `logs_max_age` and
  `metrics_max_age`.
- **RFC 0014**: owns `SpanRecord`, the current-span bridge to `tracing` and processors
  (which this RFC asks to run on logs too). The processor context's `metrics()` lands
  with RFC 0014's processors.
- **RFC 0016**: the scorer context's `metrics()` lands with the scorer PR.
- **`krusta-core` errors**: `Error::never_retry()`, `Error::retry_after()` and
  `Error::with_retry_after(Duration)`, additive; `Error::is_retryable` honours the
  override.

Pull requests, one concern each:

0. RFC 0004 change to the "Export" guarantee (spans handed over, not exported, before
   `RunFinished` when the exporter queues), before any
   queuing exporter ships (rule 1).
1. Types: `ObserveEvent`, `SpanStart`, `SpanUpdate`, `Signal`, `EventExporter`,
   `ObserveSink`, `TraceExporterAdapter`, the `Error` retry additions, schemas, testkit
   suite (#441).
2. `krusta-observe`: pipeline, retries, `on_dropped`, `flush`, sets, sampler, console
   exporter (#441), with the #441 test of `flush` in a short-lived process.
3. Storage exporter strategies and `MemoryTraceStore::append_span_events` (#441, after
   RFC 0013's store).
4. `krusta-otlp`: protobuf codec, `OtlpProtocol`, the new status mapping, `EventExporter`
   for spans.
5. RFC 0006 change: ingestion, log and metric routes, OTLP error bodies, `observe:write`,
   OpenAPI. Before 6, 8 and 9.
6. OTLP ingestion of traces, with the GenAI mapping (#55).
7. RFC 0004 change: `AgentBuilder::observe`, then the agent code.
8. Logs: types, `LogStore` and SQLite/Postgres tables, layer, routes, OTLP logs export
   and ingestion, Studio page (#438, split as needed; the layer's trace ids wait for
   RFC 0014's current-span bridge).
9. Metrics: types, `MetricsContext`, aggregation and cardinality guard (with the #439
   overflow test), `MetricStore`, OTLP metrics export, route (#439; needs 7 for tools).
10. Vendor presets and the Azure Collector path (#159), then the score and feedback
   crates after RFC 0017.

## Alternatives considered

- **Use the `opentelemetry` crates as the pipeline.** They bring their own span model,
  global state and several dependencies (rule 5), and their exporters cannot carry scores
  or feedback. Krusta keeps its own neutral model and speaks OTLP at the edges.
- **Add methods to `TraceExporter`.** Adding `export_events` with a default would leave
  every exporter half-implemented and keep "finished spans per run" as the main path.
  A separate trait with an adapter keeps both contracts clear.
- **Retry inside each exporter.** Each would need its own queue, timer and drop report,
  and a retry inside `export` delays the caller. One pipeline does it once, off the run's
  path.
- **One queue for all exporters.** Simpler, but a slow or down exporter would stall the
  others. One bounded queue per exporter isolates them at the cost of one task each.
- **Store raw metric measurements.** Exact, but one row per measurement does not scale
  for counters on hot paths. Windows of aggregates with exemplars keep the trace link.
- **Drop metrics above the cardinality limit.** Totals would be wrong without anyone
  noticing. Folding into the overflow series keeps totals, as the OpenTelemetry SDK does.
- **`prost` for protobuf.** Generated types are convenient, but `prost` and its build
  step are new dependencies for a few message types. A reader and writer for the fields
  Krusta maps is a few hundred lines with round-trip tests.
- **Ingest OTLP/gRPC.** Needs an HTTP/2 gRPC server stack (`tonic`). Every SDK can send
  OTLP/HTTP, which Krusta's server already speaks.

## Open questions

- **gzip on ingestion.** OpenTelemetry Collectors compress by default; SDKs do not.
  Decompressing needs `flate2` (new dependency) with a ratio limit against zip bombs.
  Asked in the ingestion PR, with numbers.
- **Datadog `dd-trace` bridge.** Joining an active Datadog context needs a Datadog
  tracer for Rust. Left for after Phase 3 unless a user asks.
- **Metrics ingestion over OTLP.** Mapping OTLP sums, gauges and histograms onto
  `MetricAggregate` is mechanical but not needed by the Phase 3 exit gate.
- **Span events and links.** Kept as JSON attributes on ingestion until RFC 0014 decides
  whether `SpanRecord` gets typed fields for them.
- **In-progress spans after a crash.** A provisional record whose process died stays
  "running" until retention removes it. A later change can mark provisional records older
  than a timeout as ended with status `error` `abandoned`.
- **Exponential histograms.** Azure Monitor prefers them; explicit buckets are simpler
  and enough for Krusta's own store. Added if a user needs them.
- **LangSmith and Datadog JSON support.** Their docs show protobuf only; if a recorded
  test shows they accept OTLP/JSON, the presets can default to JSON.
