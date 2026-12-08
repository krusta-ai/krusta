//! The in-memory backends are the reference: they must pass every suite.

use std::sync::Arc;
use std::time::Duration;

use krusta_core::connector::{Cache, Store};
use krusta_core::memory::{
    MemoryAuditSink, MemoryBlobStore, MemoryCache, MemoryDatasetStore, MemoryQueue, MemoryStore,
    MemoryTraceStore, MemoryVectorStore,
};

#[tokio::test]
async fn memory_store_conforms() {
    krusta_testkit::store::run_all(MemoryStore::new).await;
}

/// Run claims, also through `Arc<dyn Store>`, so a forwarding gap would show up as a
/// claim that answers `unsupported`.
#[tokio::test]
async fn memory_store_claims_conform() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::{TenantId, WorkerId};
    use krusta_core::run::Run;

    krusta_testkit::store::claims::run_all(MemoryStore::new, tokio::time::sleep).await;
    let shared: Arc<dyn Store> = Arc::new(MemoryStore::new());
    krusta_testkit::store::claims::run_all(|| shared.clone(), tokio::time::sleep).await;

    let run = Run::for_agent("support".try_into().unwrap());
    shared.put_run(&run).await.unwrap();
    let outcome = shared
        .claim_run(
            &TenantId::local(),
            &run.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, ClaimOutcome::Claimed(_)), "{outcome:?}");
}

/// The run journal, also through `Arc<dyn Store>`, so a missing implementation or
/// forwarding gap shows up as a `begin_step` that answers `unsupported` instead of the
/// journal checks being skipped.
#[tokio::test]
async fn memory_store_keeps_a_journal() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::{TenantId, WorkerId};
    use krusta_core::journal::{StepKind, StepRecord};
    use krusta_core::run::Run;
    use krusta_core::time::Timestamp;

    for store in [
        Arc::new(MemoryStore::new()) as Arc<dyn Store>,
        Arc::new(Arc::new(MemoryStore::new()) as Arc<dyn Store>),
    ] {
        let run = Run::for_agent("support".try_into().unwrap());
        store.put_run(&run).await.unwrap();
        let ClaimOutcome::Claimed(claim) = store
            .claim_run(
                &TenantId::local(),
                &run.id,
                &WorkerId::generate(),
                ClaimTtl::DEFAULT,
            )
            .await
            .unwrap()
        else {
            panic!("the first claim was not taken");
        };
        let step = StepRecord::started(
            TenantId::local(),
            run.id.clone(),
            0,
            StepKind::ModelCall { model: "m".into() },
            Timestamp::now(),
        );
        store
            .begin_step(&TenantId::local(), &step, &claim.fence())
            .await
            .unwrap();
        assert_eq!(
            store
                .get_step(&TenantId::local(), &run.id, 0)
                .await
                .unwrap(),
            Some(step)
        );
    }
}

#[tokio::test]
async fn memory_cache_conforms() {
    let ttl = Duration::from_millis(50);
    krusta_testkit::cache::run_all(MemoryCache::new, ttl, tokio::time::sleep).await;
}

/// The reference store implements the optional `RunStore` methods, also through
/// `Arc<dyn Store>`, so the suite's checks for them run instead of being skipped.
#[tokio::test]
async fn memory_store_supports_queued_runs_and_transitions() {
    use krusta_core::id::{RunId, TenantId};
    use krusta_core::run::{Run, RunStatus};
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let id = RunId::generate();
    assert_eq!(
        store.get_queued_run(&TenantId::local(), &id).await.unwrap(),
        None
    );
    let run = Run::for_agent("support".try_into().unwrap());
    assert!(
        !store
            .transition_run(&TenantId::local(), &run.id, RunStatus::Pending, &run)
            .await
            .unwrap()
    );
}

/// `Arc<dyn Trait>` forwards to the inner backend, so it passes the same suites.
#[tokio::test]
async fn arc_dyn_backends_conform() {
    let store = || -> Arc<dyn Store> { Arc::new(MemoryStore::new()) };
    krusta_testkit::store::run_all(store).await;
    let cache = || -> Arc<dyn Cache> { Arc::new(MemoryCache::new()) };
    let ttl = Duration::from_millis(50);
    krusta_testkit::cache::run_all(cache, ttl, tokio::time::sleep).await;
}

/// A TTL too large to represent must not panic.
#[tokio::test]
async fn huge_ttl_does_not_panic() {
    let cache = MemoryCache::new();
    cache
        .set("k", b"v".to_vec(), Some(Duration::MAX))
        .await
        .unwrap();
    assert!(cache.get("k").await.unwrap().is_some());
}

#[tokio::test]
async fn memory_vector_store_conforms() {
    krusta_testkit::vector::run_all(MemoryVectorStore::new).await;
}

#[tokio::test]
async fn memory_blob_store_conforms() {
    krusta_testkit::blob::run_all(MemoryBlobStore::new).await;
}

#[tokio::test]
async fn memory_audit_sink_conforms() {
    krusta_testkit::audit::run_all(MemoryAuditSink::new).await;
}

/// A write-only sink (its `list` answers `unsupported`) passes the audit suite too.
#[tokio::test]
async fn a_write_only_audit_sink_conforms() {
    use krusta_core::audit::AuditEvent;
    use krusta_core::connector::AuditSink;
    use krusta_core::id::TenantId;
    use krusta_core::page::{Page, PageRequest};

    #[derive(Debug, Default)]
    struct WriteOnly(MemoryAuditSink);

    #[krusta_core::async_trait]
    impl AuditSink for WriteOnly {
        async fn record(&self, event: &AuditEvent) -> krusta_core::Result<()> {
            self.0.record(event).await
        }
        async fn list(
            &self,
            _: &TenantId,
            _: &PageRequest,
        ) -> krusta_core::Result<Page<AuditEvent>> {
            Err(krusta_core::Error::unsupported("write-only"))
        }
    }

    krusta_testkit::audit::run_all(WriteOnly::default).await;
}

#[tokio::test]
async fn memory_queue_conforms() {
    krusta_testkit::queue::run_all(MemoryQueue::new, tokio::time::sleep).await;
}

/// The tenant wrappers keep the whole `Cache` and `Queue` contract.
#[tokio::test]
async fn tenant_wrappers_conform() {
    use krusta_core::connector::{TenantCache, TenantQueue};
    use krusta_core::id::TenantId;
    let tenant = || TenantId::try_from("acme").expect("valid tenant");
    let ttl = Duration::from_millis(50);
    krusta_testkit::cache::run_all(
        || TenantCache::new(MemoryCache::new(), tenant()),
        ttl,
        tokio::time::sleep,
    )
    .await;
    krusta_testkit::queue::run_all(
        || TenantQueue::new(MemoryQueue::new(), tenant()),
        tokio::time::sleep,
    )
    .await;
}

/// A visibility or delay too large to represent is `invalid_input`, not a panic.
#[tokio::test]
async fn huge_queue_durations_do_not_panic() {
    use krusta_core::ErrorCode;
    use krusta_core::connector::{NewJob, Queue};
    let queue = MemoryQueue::new();
    let job = NewJob {
        payload: serde_json::json!(1),
        run_at: None,
    };
    queue.enqueue("q", job).await.unwrap();
    let err = queue.reserve("q", Duration::MAX).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let lease = queue
        .reserve("q", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let err = queue.nack(&lease, Duration::MAX).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

/// Checks build unique ids, so they pass on one shared backend, even run twice in a row.
#[tokio::test]
async fn suites_pass_twice_on_one_shared_backend() {
    let store = Arc::new(MemoryStore::new());
    let vectors = Arc::new(MemoryVectorStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let queue = Arc::new(MemoryQueue::new());
    let audit = Arc::new(MemoryAuditSink::new());
    let traces = Arc::new(MemoryTraceStore::default());
    for _ in 0..2 {
        krusta_testkit::store::run_all(|| Arc::clone(&store)).await;
        krusta_testkit::vector::run_all(|| Arc::clone(&vectors)).await;
        krusta_testkit::blob::run_all(|| Arc::clone(&blobs)).await;
        krusta_testkit::queue::run_all(|| Arc::clone(&queue), tokio::time::sleep).await;
        krusta_testkit::audit::run_all(|| Arc::clone(&audit)).await;
        krusta_testkit::trace_store::run_all(|| Arc::clone(&traces)).await;
    }
}

#[tokio::test]
async fn memory_trace_store_conforms() {
    krusta_testkit::trace_store::run_all(MemoryTraceStore::default).await;
}

#[tokio::test]
async fn store_exporter_conforms() {
    use krusta_core::connector::StoreExporter;
    use std::sync::Arc;
    krusta_testkit::trace::run_all(|| StoreExporter::new(Arc::new(MemoryTraceStore::default())))
        .await;
}

#[tokio::test]
async fn memory_experiment_store_conforms() {
    use krusta_core::memory::MemoryExperimentStore;
    krusta_testkit::experiment_store::run_all(MemoryExperimentStore::new, tokio::time::sleep).await;
    let shared: Arc<dyn krusta_core::connector::ExperimentStore> =
        Arc::new(MemoryExperimentStore::new());
    krusta_testkit::experiment_store::run_all(|| shared.clone(), tokio::time::sleep).await;
}

#[tokio::test]
async fn memory_score_store_conforms() {
    use krusta_core::memory::MemoryScoreStore;
    krusta_testkit::score_store::run_all(MemoryScoreStore::new).await;
    let shared: Arc<dyn krusta_core::connector::ScoreStore> = Arc::new(MemoryScoreStore::new());
    krusta_testkit::score_store::run_all(|| shared.clone()).await;
    krusta_testkit::score_store::run_queues(MemoryScoreStore::new, tokio::time::sleep).await;
    krusta_testkit::score_store::run_queues(|| shared.clone(), tokio::time::sleep).await;
    krusta_testkit::score_store::run_stats(MemoryScoreStore::new).await;
    krusta_testkit::score_store::run_stats(|| shared.clone()).await;
}

#[tokio::test]
async fn memory_dataset_store_conforms() {
    krusta_testkit::dataset_store::run_all(MemoryDatasetStore::new).await;
    let shared: Arc<dyn krusta_core::connector::DatasetStore> = Arc::new(MemoryDatasetStore::new());
    krusta_testkit::dataset_store::run_all(|| shared.clone()).await;
}

/// Writes from several threads at once: the writer gate gives each the next version,
/// where two writers that read the same latest version would otherwise collide.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_dataset_writes_from_many_threads_get_consecutive_versions() {
    use krusta_core::connector::DatasetStore;
    use krusta_core::dataset::{ItemWrite, NewDataset, NewItem};
    use krusta_core::id::{DatasetName, TenantId};

    let store = Arc::new(MemoryDatasetStore::new());
    let tenant = TenantId::local();
    let dataset = store
        .create_dataset(
            &tenant,
            &NewDataset::new(DatasetName::try_from("many").unwrap()),
        )
        .await
        .unwrap();
    let tasks: Vec<_> = (0..32)
        .map(|n| {
            let store = store.clone();
            let tenant = tenant.clone();
            let id = dataset.id.clone();
            tokio::spawn(async move {
                let items = (0..200)
                    .map(|i| {
                        NewItem::new(serde_json::json!(format!("{n}-{i}-{}", "x".repeat(512))))
                    })
                    .collect();
                store
                    .write_items(&tenant, &id, &ItemWrite::default().with_upsert(items))
                    .await
            })
        })
        .collect();
    let mut versions = Vec::new();
    for task in tasks {
        versions.push(task.await.unwrap().expect("every write succeeds").get());
    }
    versions.sort_unstable();
    assert_eq!(versions, (1..=32).collect::<Vec<_>>());
}
