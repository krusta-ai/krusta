//! Forwarding impls: `Arc<T>` and `Box<T>` implement every connector trait `T` does.
//!
//! Without them `Arc<dyn Store>` would not be a `Store`, and could not be passed to a
//! generic `S: Store` API or to the conformance suites. Only `krusta-core` can add these
//! impls (Rust's orphan rule), so they live here.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_core::stream::BoxStream;

use super::{
    AuditSink, Blob, BlobMeta, BlobStore, Cache, Checkpoint, DistanceMetric, EmbeddingModel,
    EventExporter, ExecOutput, ExecRequest, Lease, ModelEvent, ModelInfo, ModelProvider,
    ModelRequest, ModelResponse, NewJob, ObserveSink, Queue, QueuedRun, Resource, RunStore,
    Sandbox, SandboxProvider, SandboxSpec, Signal, Thread, ThreadStore, TraceExporter, TraceStore,
    VectorMatch, VectorQuery, VectorRecord, VectorStore,
};
use crate::api::{TraceDetail, TraceSummary};
use crate::audit::AuditEvent;
use crate::claim::{ClaimOutcome, ClaimTtl, Fence, LapsedCursor, NamedLease, RunClaim};
use crate::connector::{DatasetStore, ExperimentStore, ScoreStore};
use crate::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemWrite,
    NewDataset, NewItem, PurgedSources, VersionInfo,
};
use crate::error::Result;
use crate::experiment::{
    Experiment, ExperimentClaimOutcome, ExperimentComparison, ExperimentError, ExperimentStatus,
    ExperimentSummary, ItemResult, PurgedResults,
};
use crate::feedback::{
    AnnotationQueue, EntryTarget, QueueEntry, ReviewStatus, ScoreAggregateQuery, ScoreFilter,
    ScoreRecord,
};
use crate::id::{AnnotationQueueId, ExperimentId, ScoreId};
use crate::id::{
    DatasetId, DatasetItemId, DatasetName, JobId, LeaseName, ResourceId, RunId, SandboxId,
    TenantId, ThreadId, WorkerId,
};
use crate::journal::StepRecord;
use crate::message::{BlobKey, Message};
use crate::observe::{AggregateQuery, AggregateResult, ObserveEvent, SpanFilter, TraceFilter};
use crate::page::{Page, PageRequest};
use crate::principal::PrincipalKey;
use crate::run::{Run, RunStatus};
use crate::time::Timestamp;
use crate::trace::{SamplingContext, SpanRecord, TraceId, UnixNanos};

macro_rules! forward {
    ($($wrapper:ident),*) => {$(
        #[async_trait]
        impl<T: ThreadStore + ?Sized> ThreadStore for $wrapper<T> {
            async fn create_thread(&self, thread: &Thread) -> Result<()> {
                (**self).create_thread(thread).await
            }
            async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
                (**self).get_thread(tenant, id).await
            }
            async fn list_threads(
                &self,
                tenant: &TenantId,
                resource: &ResourceId,
                page: &PageRequest,
            ) -> Result<Page<Thread>> {
                (**self).list_threads(tenant, resource, page).await
            }
            async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
                (**self).delete_thread(tenant, id).await
            }
            async fn append_messages(
                &self,
                tenant: &TenantId,
                thread: &ThreadId,
                messages: &[Message],
            ) -> Result<()> {
                (**self).append_messages(tenant, thread, messages).await
            }
            async fn list_messages(
                &self,
                tenant: &TenantId,
                thread: &ThreadId,
                page: &PageRequest,
            ) -> Result<Page<Message>> {
                (**self).list_messages(tenant, thread, page).await
            }
            async fn put_resource(&self, resource: &Resource) -> Result<()> {
                (**self).put_resource(resource).await
            }
            async fn get_resource(
                &self,
                tenant: &TenantId,
                owner: Option<&PrincipalKey>,
                id: &ResourceId,
            ) -> Result<Option<Resource>> {
                (**self).get_resource(tenant, owner, id).await
            }
        }

        #[async_trait]
        impl<T: RunStore + ?Sized> RunStore for $wrapper<T> {
            async fn put_run(&self, run: &Run) -> Result<()> {
                (**self).put_run(run).await
            }
            async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
                (**self).get_run(tenant, id).await
            }
            async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
                (**self).put_checkpoint(tenant, checkpoint).await
            }
            async fn latest_checkpoint(
                &self,
                tenant: &TenantId,
                run: &RunId,
            ) -> Result<Option<Checkpoint>> {
                (**self).latest_checkpoint(tenant, run).await
            }
            async fn transition_run(
                &self,
                tenant: &TenantId,
                id: &RunId,
                from: RunStatus,
                to: &Run,
            ) -> Result<bool> {
                (**self).transition_run(tenant, id, from, to).await
            }
            async fn put_queued_run(
                &self,
                tenant: &TenantId,
                id: &RunId,
                queued: &QueuedRun,
            ) -> Result<()> {
                (**self).put_queued_run(tenant, id, queued).await
            }
            async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
                (**self).get_queued_run(tenant, id).await
            }
            async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
                (**self).delete_queued_run(tenant, id).await
            }
            async fn claim_run(
                &self,
                tenant: &TenantId,
                id: &RunId,
                owner: &WorkerId,
                ttl: ClaimTtl,
            ) -> Result<ClaimOutcome> {
                (**self).claim_run(tenant, id, owner, ttl).await
            }
            async fn renew_claim(
                &self,
                tenant: &TenantId,
                fence: &Fence,
                ttl: ClaimTtl,
            ) -> Result<RunClaim> {
                (**self).renew_claim(tenant, fence, ttl).await
            }
            async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
                (**self).release_claim(tenant, fence).await
            }
            async fn put_fenced_checkpoint(
                &self,
                tenant: &TenantId,
                checkpoint: &Checkpoint,
                fence: &Fence,
            ) -> Result<()> {
                (**self).put_fenced_checkpoint(tenant, checkpoint, fence).await
            }
            async fn transition_fenced_run(
                &self,
                tenant: &TenantId,
                id: &RunId,
                from: RunStatus,
                to: &Run,
                fence: &Fence,
            ) -> Result<bool> {
                (**self).transition_fenced_run(tenant, id, from, to, fence).await
            }
            async fn begin_step(
                &self,
                tenant: &TenantId,
                record: &StepRecord,
                fence: &Fence,
            ) -> Result<()> {
                (**self).begin_step(tenant, record, fence).await
            }
            async fn retry_step(
                &self,
                tenant: &TenantId,
                run: &RunId,
                seq: u64,
                expected_attempt: u32,
                fence: &Fence,
            ) -> Result<()> {
                (**self).retry_step(tenant, run, seq, expected_attempt, fence).await
            }
            async fn finish_step(
                &self,
                tenant: &TenantId,
                record: &StepRecord,
                run: &Run,
                fence: &Fence,
            ) -> Result<()> {
                (**self).finish_step(tenant, record, run, fence).await
            }
            async fn get_step(
                &self,
                tenant: &TenantId,
                run: &RunId,
                seq: u64,
            ) -> Result<Option<StepRecord>> {
                (**self).get_step(tenant, run, seq).await
            }
            async fn list_steps(
                &self,
                tenant: &TenantId,
                run: &RunId,
                after: Option<u64>,
                page: &PageRequest,
            ) -> Result<Page<StepRecord>> {
                (**self).list_steps(tenant, run, after, page).await
            }
            async fn list_lapsed_claims(
                &self,
                grace: Duration,
                after: Option<&LapsedCursor>,
                limit: u32,
            ) -> Result<Vec<RunClaim>> {
                (**self).list_lapsed_claims(grace, after, limit).await
            }
            async fn hold_lease(
                &self,
                name: &LeaseName,
                owner: &WorkerId,
                ttl: ClaimTtl,
            ) -> Result<Option<NamedLease>> {
                (**self).hold_lease(name, owner, ttl).await
            }
            async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
                (**self).release_lease(name, owner).await
            }
        }

        #[async_trait]
        impl<T: Cache + ?Sized> Cache for $wrapper<T> {
            async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
                (**self).get(key).await
            }
            async fn set(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<()> {
                (**self).set(key, value, ttl).await
            }
            async fn delete(&self, key: &str) -> Result<()> {
                (**self).delete(key).await
            }
        }

        #[async_trait]
        impl<T: VectorStore + ?Sized> VectorStore for $wrapper<T> {
            async fn create_index(
                &self,
                tenant: &TenantId,
                index: &str,
                dimensions: usize,
                metric: DistanceMetric,
            ) -> Result<()> {
                (**self).create_index(tenant, index, dimensions, metric).await
            }
            async fn upsert(
                &self,
                tenant: &TenantId,
                index: &str,
                records: &[VectorRecord],
            ) -> Result<()> {
                (**self).upsert(tenant, index, records).await
            }
            async fn query(
                &self,
                tenant: &TenantId,
                index: &str,
                query: &VectorQuery,
            ) -> Result<Vec<VectorMatch>> {
                (**self).query(tenant, index, query).await
            }
            async fn delete(&self, tenant: &TenantId, index: &str, ids: &[String]) -> Result<()> {
                (**self).delete(tenant, index, ids).await
            }
        }

        #[async_trait]
        impl<T: BlobStore + ?Sized> BlobStore for $wrapper<T> {
            async fn put(
                &self,
                tenant: &TenantId,
                key: &BlobKey,
                bytes: Vec<u8>,
                content_type: Option<&str>,
            ) -> Result<BlobMeta> {
                (**self).put(tenant, key, bytes, content_type).await
            }
            async fn get(&self, tenant: &TenantId, key: &BlobKey) -> Result<Option<Blob>> {
                (**self).get(tenant, key).await
            }
            async fn delete(&self, tenant: &TenantId, key: &BlobKey) -> Result<()> {
                (**self).delete(tenant, key).await
            }
            async fn list(
                &self,
                tenant: &TenantId,
                prefix: &str,
                page: &PageRequest,
            ) -> Result<Page<BlobMeta>> {
                (**self).list(tenant, prefix, page).await
            }
        }

        #[async_trait]
        impl<T: Queue + ?Sized> Queue for $wrapper<T> {
            async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
                (**self).enqueue(queue, job).await
            }
            async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
                (**self).reserve(queue, visibility).await
            }
            async fn ack(&self, lease: &Lease) -> Result<()> {
                (**self).ack(lease).await
            }
            async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()> {
                (**self).nack(lease, delay).await
            }
        }

        #[async_trait]
        impl<T: SandboxProvider + ?Sized> SandboxProvider for $wrapper<T> {
            async fn create(&self, spec: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
                (**self).create(spec).await
            }
        }

        #[async_trait]
        impl<T: Sandbox + ?Sized> Sandbox for $wrapper<T> {
            fn id(&self) -> &SandboxId {
                (**self).id()
            }
            async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput> {
                (**self).exec(request).await
            }
            async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
                (**self).write_file(path, bytes).await
            }
            async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
                (**self).read_file(path).await
            }
            async fn destroy(&self) -> Result<()> {
                (**self).destroy().await
            }
        }

        #[async_trait]
        impl<T: ModelProvider + ?Sized> ModelProvider for $wrapper<T> {
            fn info(&self) -> ModelInfo {
                (**self).info()
            }
            async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
                (**self).generate(request).await
            }
            async fn stream(
                &self,
                request: &ModelRequest,
            ) -> Result<BoxStream<'static, Result<ModelEvent>>> {
                (**self).stream(request).await
            }
        }

        #[async_trait]
        impl<T: EmbeddingModel + ?Sized> EmbeddingModel for $wrapper<T> {
            fn info(&self) -> ModelInfo {
                (**self).info()
            }
            fn dimensions(&self) -> usize {
                (**self).dimensions()
            }
            async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>> {
                (**self).embed(inputs).await
            }
        }

        #[async_trait]
        impl<T: TraceExporter + ?Sized> TraceExporter for $wrapper<T> {
            async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
                (**self).export(spans).await
            }
            fn keeps(&self, context: &SamplingContext<'_>) -> bool {
                (**self).keeps(context)
            }
            async fn shutdown(&self) -> Result<()> {
                (**self).shutdown().await
            }
        }

        #[async_trait]
        impl<T: EventExporter + ?Sized> EventExporter for $wrapper<T> {
            fn accepts(&self, signal: Signal) -> bool {
                (**self).accepts(signal)
            }
            async fn export(&self, events: &[ObserveEvent]) -> Result<()> {
                (**self).export(events).await
            }
            async fn flush(&self) -> Result<()> {
                (**self).flush().await
            }
            async fn shutdown(&self) -> Result<()> {
                (**self).shutdown().await
            }
        }

        #[async_trait]
        impl<T: ObserveSink + ?Sized> ObserveSink for $wrapper<T> {
            fn emit(&self, event: ObserveEvent) {
                (**self).emit(event);
            }
            async fn flush(&self, timeout: Duration) -> Result<()> {
                (**self).flush(timeout).await
            }
            async fn flush_trace(
                &self,
                tenant: &TenantId,
                trace_id: &TraceId,
                timeout: Duration,
            ) -> Result<()> {
                (**self).flush_trace(tenant, trace_id, timeout).await
            }
        }

        #[async_trait]
        impl<T: DatasetStore + ?Sized> DatasetStore for $wrapper<T> {
            async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset> {
                (**self).create_dataset(tenant, new).await
            }
            async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>> {
                (**self).get_dataset(tenant, id).await
            }
            async fn get_dataset_by_name(
                &self,
                tenant: &TenantId,
                name: &DatasetName,
            ) -> Result<Option<Dataset>> {
                (**self).get_dataset_by_name(tenant, name).await
            }
            async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>> {
                (**self).list_datasets(tenant, page).await
            }
            async fn update_dataset(
                &self,
                tenant: &TenantId,
                id: &DatasetId,
                patch: &DatasetPatch,
            ) -> Result<Dataset> {
                (**self).update_dataset(tenant, id, patch).await
            }
            async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()> {
                (**self).delete_dataset(tenant, id).await
            }
            async fn write_items(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                write: &ItemWrite,
            ) -> Result<DatasetVersion> {
                (**self).write_items(tenant, dataset, write).await
            }
            async fn import_items(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                items: &[NewItem],
            ) -> Result<DatasetVersion> {
                (**self).import_items(tenant, dataset, items).await
            }
            async fn get_item(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                id: &DatasetItemId,
                version: Option<DatasetVersion>,
            ) -> Result<Option<DatasetItem>> {
                (**self).get_item(tenant, dataset, id, version).await
            }
            async fn list_items(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                version: Option<DatasetVersion>,
                filter: &ItemFilter,
                page: &PageRequest,
            ) -> Result<Page<DatasetItem>> {
                (**self).list_items(tenant, dataset, version, filter, page).await
            }
            async fn item_history(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                id: &DatasetItemId,
                page: &PageRequest,
            ) -> Result<Page<ItemRevision>> {
                (**self).item_history(tenant, dataset, id, page).await
            }
            async fn list_versions(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                page: &PageRequest,
            ) -> Result<Page<VersionInfo>> {
                (**self).list_versions(tenant, dataset, page).await
            }
            async fn hide_item(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                id: &DatasetItemId,
            ) -> Result<()> {
                (**self).hide_item(tenant, dataset, id).await
            }
            async fn purge_item(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                id: &DatasetItemId,
            ) -> Result<PurgedSources> {
                (**self).purge_item(tenant, dataset, id).await
            }
        }

        #[async_trait]
        impl<T: ScoreStore + ?Sized> ScoreStore for $wrapper<T> {
            async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
                (**self).put_scores(tenant, scores).await
            }
            async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
                (**self).get_score(tenant, id).await
            }
            async fn list_scores(
                &self,
                tenant: &TenantId,
                filter: &ScoreFilter,
                page: &PageRequest,
            ) -> Result<Page<ScoreRecord>> {
                (**self).list_scores(tenant, filter, page).await
            }
            async fn replace_score(&self, score: &ScoreRecord) -> Result<()> {
                (**self).replace_score(score).await
            }
            async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
                (**self).delete_score(tenant, id).await
            }
            async fn delete_experiment_scores(
                &self,
                tenant: &TenantId,
                experiment: &ExperimentId,
            ) -> Result<()> {
                (**self).delete_experiment_scores(tenant, experiment).await
            }
            async fn delete_item_scores(
                &self,
                tenant: &TenantId,
                experiments: &[ExperimentId],
                item: &DatasetItemId,
            ) -> Result<()> {
                (**self).delete_item_scores(tenant, experiments, item).await
            }
            async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64> {
                (**self).prune_scores(before, limit).await
            }
            async fn score_stats(
                &self,
                tenant: &TenantId,
                query: &ScoreAggregateQuery,
            ) -> Result<AggregateResult> {
                (**self).score_stats(tenant, query).await
            }
            async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()> {
                (**self).put_queue(queue).await
            }
            async fn get_queue(
                &self,
                tenant: &TenantId,
                id: &AnnotationQueueId,
            ) -> Result<Option<AnnotationQueue>> {
                (**self).get_queue(tenant, id).await
            }
            async fn list_queues(
                &self,
                tenant: &TenantId,
                page: &PageRequest,
            ) -> Result<Page<AnnotationQueue>> {
                (**self).list_queues(tenant, page).await
            }
            async fn delete_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<()> {
                (**self).delete_queue(tenant, id).await
            }
            async fn add_to_queue(
                &self,
                tenant: &TenantId,
                queue: &AnnotationQueueId,
                traces: &[EntryTarget],
            ) -> Result<()> {
                (**self).add_to_queue(tenant, queue, traces).await
            }
            async fn assign(
                &self,
                tenant: &TenantId,
                queue: &AnnotationQueueId,
                trace: &TraceId,
                to: Option<&PrincipalKey>,
            ) -> Result<()> {
                (**self).assign(tenant, queue, trace, to).await
            }
            async fn list_queue_entries(
                &self,
                tenant: &TenantId,
                queue: &AnnotationQueueId,
                status: Option<ReviewStatus>,
                page: &PageRequest,
            ) -> Result<Page<QueueEntry>> {
                (**self).list_queue_entries(tenant, queue, status, page).await
            }
            async fn get_queue_entry(
                &self,
                tenant: &TenantId,
                queue: &AnnotationQueueId,
                trace: &TraceId,
            ) -> Result<Option<QueueEntry>> {
                (**self).get_queue_entry(tenant, queue, trace).await
            }
            async fn submit_review(
                &self,
                tenant: &TenantId,
                queue: &AnnotationQueueId,
                trace: &TraceId,
                reviewer: Option<&PrincipalKey>,
                scores: &[ScoreRecord],
            ) -> Result<()> {
                (**self).submit_review(tenant, queue, trace, reviewer, scores).await
            }
        }

        #[async_trait]
        impl<T: ExperimentStore + ?Sized> ExperimentStore for $wrapper<T> {
            async fn create_experiment(&self, experiment: &Experiment) -> Result<()> {
                (**self).create_experiment(experiment).await
            }
            async fn transition_experiment(
                &self,
                tenant: &TenantId,
                id: &ExperimentId,
                from: ExperimentStatus,
                to: ExperimentStatus,
                error: Option<&ExperimentError>,
            ) -> Result<bool> {
                (**self).transition_experiment(tenant, id, from, to, error).await
            }
            async fn update_experiment_summary(
                &self,
                tenant: &TenantId,
                id: &ExperimentId,
                summary: &ExperimentSummary,
            ) -> Result<bool> {
                (**self).update_experiment_summary(tenant, id, summary).await
            }
            async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
                (**self).request_cancel(tenant, id).await
            }
            async fn claim_experiment(
                &self,
                tenant: &TenantId,
                id: &ExperimentId,
                owner: &WorkerId,
                ttl: ClaimTtl,
            ) -> Result<ExperimentClaimOutcome> {
                (**self).claim_experiment(tenant, id, owner, ttl).await
            }
            async fn renew_experiment_claim(
                &self,
                tenant: &TenantId,
                id: &ExperimentId,
                owner: &WorkerId,
                ttl: ClaimTtl,
            ) -> Result<bool> {
                (**self).renew_experiment_claim(tenant, id, owner, ttl).await
            }
            async fn list_lapsed_experiments(
                &self,
                grace: Duration,
                limit: u32,
            ) -> Result<Vec<(TenantId, ExperimentId)>> {
                (**self).list_lapsed_experiments(grace, limit).await
            }
            async fn get_experiment(
                &self,
                tenant: &TenantId,
                id: &ExperimentId,
            ) -> Result<Option<Experiment>> {
                (**self).get_experiment(tenant, id).await
            }
            async fn list_experiments(
                &self,
                tenant: &TenantId,
                dataset: Option<&DatasetId>,
                page: &PageRequest,
            ) -> Result<Page<Experiment>> {
                (**self).list_experiments(tenant, dataset, page).await
            }
            async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
                (**self).delete_experiment(tenant, id).await
            }
            async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64> {
                (**self).put_item_result(tenant, result).await
            }
            async fn list_item_results(
                &self,
                tenant: &TenantId,
                experiment: &ExperimentId,
                page: &PageRequest,
            ) -> Result<Page<ItemResult>> {
                (**self).list_item_results(tenant, experiment, page).await
            }
            async fn item_results_since(
                &self,
                tenant: &TenantId,
                experiment: &ExperimentId,
                after_seq: u64,
                limit: u32,
            ) -> Result<Vec<ItemResult>> {
                (**self).item_results_since(tenant, experiment, after_seq, limit).await
            }
            async fn purge_item_results(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                item: &DatasetItemId,
            ) -> Result<PurgedResults> {
                (**self).purge_item_results(tenant, dataset, item).await
            }
            async fn drop_purge_tombstones(
                &self,
                tenant: &TenantId,
                dataset: &DatasetId,
                item: &DatasetItemId,
            ) -> Result<()> {
                (**self).drop_purge_tombstones(tenant, dataset, item).await
            }
            async fn compare_experiments(
                &self,
                tenant: &TenantId,
                baseline: &ExperimentId,
                others: &[ExperimentId],
                page: &PageRequest,
            ) -> Result<ExperimentComparison> {
                (**self).compare_experiments(tenant, baseline, others, page).await
            }
        }

        #[async_trait]
        impl<T: TraceStore + ?Sized> TraceStore for $wrapper<T> {
            async fn write_spans(&self, tenant: &TenantId, spans: &[SpanRecord]) -> Result<()> {
                (**self).write_spans(tenant, spans).await
            }
            async fn get_trace(
                &self,
                tenant: &TenantId,
                trace_id: &TraceId,
            ) -> Result<Option<TraceDetail>> {
                (**self).get_trace(tenant, trace_id).await
            }
            async fn query_traces(
                &self,
                tenant: &TenantId,
                filter: &TraceFilter,
                page: &PageRequest,
            ) -> Result<Page<TraceSummary>> {
                (**self).query_traces(tenant, filter, page).await
            }
            async fn query_spans(
                &self,
                tenant: &TenantId,
                filter: &SpanFilter,
                page: &PageRequest,
            ) -> Result<Page<SpanRecord>> {
                (**self).query_spans(tenant, filter, page).await
            }
            async fn aggregate(
                &self,
                tenant: &TenantId,
                query: &AggregateQuery,
            ) -> Result<AggregateResult> {
                (**self).aggregate(tenant, query).await
            }
            async fn prune(&self, before: UnixNanos, limit: u32) -> Result<u64> {
                (**self).prune(before, limit).await
            }
        }

        #[async_trait]
        impl<T: AuditSink + ?Sized> AuditSink for $wrapper<T> {
            async fn record(&self, event: &AuditEvent) -> Result<()> {
                (**self).record(event).await
            }
            async fn list(
                &self,
                tenant: &TenantId,
                page: &PageRequest,
            ) -> Result<Page<AuditEvent>> {
                (**self).list(tenant, page).await
            }
        }
    )*};
}

forward!(Arc, Box);
