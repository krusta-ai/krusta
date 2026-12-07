use async_trait::async_trait;

use crate::error::{Error, Result};
use crate::feedback::{ScoreFilter, ScoreRecord};
use crate::id::{DatasetItemId, ExperimentId, ScoreId, TenantId};
use crate::page::{Page, PageRequest};
use crate::time::Timestamp;

/// Keeps the scores of experiments, online scoring, feedback and reviews (RFC 0017).
///
/// Contract, checked by `krusta_testkit::score_store`:
///
/// - Every method works in one tenant: a score of tenant A is never read, changed or
///   deleted through tenant B, and the same id in two tenants names two records. Only
///   `prune_scores` spans tenants.
/// - `put_scores` writes 0 to [`MAX_SCORE_BATCH`](crate::feedback::MAX_SCORE_BATCH)
///   records atomically, after [`check_score_batch`](crate::feedback::check_score_batch):
///   any error writes nothing. A record whose id is stored replaces it, keeping the stored
///   `created_at` and taking every other field, `updated_at` included, from the new
///   record. Ids come from [`score_id`](crate::feedback::score_id), so a score written
///   again replaces the earlier one.
/// - `replace_score` follows the same rules for one record that must exist.
/// - `list_scores` lists newest `created_at` first, then by id in byte order (the `Ord`
///   of [`ScoreId`]; SQL stores compare ids bytewise, with `COLLATE "C"` in Postgres and
///   SQLite's default `BINARY`), the records [`ScoreFilter::matches`] (after
///   [`ScoreFilter::validate`]). Cursors are [`ScoreCursor`](crate::page::ScoreCursor)s,
///   survive writes between two pages, and a malformed one is `invalid_input`.
/// - Deletes are idempotent: deleting what is absent is `Ok`.
///
/// Score analytics (`score_stats`) and annotation queues of RFC 0017 arrive in a later
/// step, as provided methods that answer `unsupported`.
#[async_trait]
pub trait ScoreStore: Send + Sync {
    /// Inserts or replaces (by id) the records of `scores`, all of `tenant`, atomically.
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()>;

    /// The score `id` of `tenant`.
    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>>;

    /// The scores of `tenant` that match `filter`, newest first.
    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>>;

    /// Replaces the stored record with the id of `score`, keeping its `created_at`.
    /// `not_found` when absent in the record's tenant.
    async fn replace_score(&self, score: &ScoreRecord) -> Result<()>;

    /// Deletes the score `id` of `tenant`.
    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()>;

    /// Deletes every score of `tenant` whose target is an item of `experiment`.
    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()>;

    /// Deletes every score of `tenant` whose target is `item` in one of `experiments` (at
    /// most [`MAX_SCORE_BATCH`](crate::feedback::MAX_SCORE_BATCH), else `invalid_input`).
    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()>;

    /// Deletes up to `limit` scores (1 to
    /// [`MAX_SCORE_BATCH`](crate::feedback::MAX_SCORE_BATCH), else `invalid_input`), of
    /// any tenant, created before `before`, oldest first, and returns how many. Retention,
    /// like `TraceStore::prune`. The default answers `unsupported`.
    async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64> {
        let _ = (before, limit);
        Err(Error::unsupported("this score store cannot prune"))
    }
}
