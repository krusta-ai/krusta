use std::time::Duration;

use async_trait::async_trait;

use crate::claim::ClaimTtl;
use crate::error::{Error, Result};
use crate::experiment::{
    Experiment, ExperimentClaimOutcome, ExperimentComparison, ExperimentError, ExperimentStatus,
    ExperimentSummary, ItemResult, PurgedResults,
};
use crate::id::{DatasetId, DatasetItemId, ExperimentId, TenantId, WorkerId};
use crate::page::{Page, PageRequest};

/// Keeps experiments and the results of their items (RFC 0017).
///
/// Contract, checked by `krusta_testkit::experiment_store`:
///
/// - Every method works in one tenant: an experiment of tenant A is never read, changed
///   or deleted through tenant B, and the same id in two tenants names two experiments.
///   Only `list_lapsed_experiments` spans tenants.
/// - Status changes are conditional, so the runner, a cancel and recovery never
///   overwrite each other: `transition_experiment` changes the record only when its
///   status is `from`, after
///   [`check_transition`](crate::experiment::check_transition) (an impossible move, or
///   `failed` without an error, is `invalid_input`). It sets `started_at` on the move to
///   `running`, `finished_at` on the move to a terminal status, and `error` on the move
///   to `failed` (an `error` passed with any other move is ignored).
///   `update_experiment_summary` writes only to a `running` experiment.
/// - `put_item_result` inserts or replaces the result of `(experiment, item)` and gives
///   it the experiment's next `seq` (from 1, in the same atomic step as the write and
///   the check that the experiment is not terminal), so the `seq`s an experiment's
///   writes return strictly increase, and a result with a lower `seq` is never visible
///   after one with a higher `seq`. It is `not_found` for an experiment missing in the
///   tenant and `conflict` for a terminal one, so a late writer never recreates results
///   of a deleted or finished experiment.
/// - `list_experiments` lists newest `created_at` first, then by id in byte order;
///   cursors are [`ExperimentCursor`](crate::page::ExperimentCursor)s.
///   `list_item_results` lists by item id in byte order; cursors are the last item id,
///   parsed with [`item_cursor`](crate::dataset::item_cursor). Cursors survive writes
///   between two pages, and a malformed one is `invalid_input`.
/// - `delete_experiment` deletes the experiment and its results; it is idempotent.
/// - Leases: a store implements `claim_experiment`, `renew_experiment_claim` and
///   `list_lapsed_experiments` together, or none of them (they answer `unsupported`),
///   using its own clock for expiry.
/// - `purge_item_results` deletes the item's results in every experiment of the dataset
///   and keeps their run trace ids in a tombstone, which no other read returns and
///   `delete_experiment` leaves; `drop_purge_tombstones` removes it. Both are
///   idempotent.
///
/// - `compare_experiments` checks the ids with
///   [`check_compared`](crate::experiment::check_compared) (`invalid_input`), answers
///   `not_found` for an experiment missing in the tenant, and builds its answer with
///   [`ExperimentComparison::compute`] (off the runtime, in `spawn_blocking`, when it has
///   one) from the stored result of each item of each experiment, read in the same call
///   (never cached), so a `running` experiment shows its current state. Outputs need not
///   be read.
#[async_trait]
pub trait ExperimentStore: Send + Sync {
    /// Creates `experiment` in its tenant. `conflict` when the id exists there.
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()>;

    /// Moves the experiment `id` of `tenant` from `from` to `to` (see the contract), with
    /// `error` when `to` is `failed`. `Ok(false)` when its status is not `from` or it does
    /// not exist.
    async fn transition_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        from: ExperimentStatus,
        to: ExperimentStatus,
        error: Option<&ExperimentError>,
    ) -> Result<bool>;

    /// Replaces the summary of a `running` experiment; `Ok(false)` when it is not
    /// running or does not exist.
    async fn update_experiment_summary(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        summary: &ExperimentSummary,
    ) -> Result<bool>;

    /// Sets `cancel_requested` on the experiment; the server that runs it cancels it.
    /// `not_found` when absent.
    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()>;

    /// Takes the lease of a non-terminal experiment for `owner`, expiring `ttl` from now:
    /// `Claimed` when there is no lease, it expired, or `owner` holds it; `Held` (nothing
    /// changed) when another owner holds it live; `Finished` (nothing changed) when the
    /// experiment is terminal. `not_found` when absent. Provided: `unsupported`.
    async fn claim_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ExperimentClaimOutcome> {
        let _ = (tenant, id, owner, ttl);
        Err(Error::unsupported("this experiment store keeps no leases"))
    }

    /// Extends the lease to `ttl` from now when `owner` holds it live and the experiment is
    /// not terminal; `Ok(false)` otherwise (expired, another owner, no lease, terminal or
    /// missing experiment). Provided: `unsupported`.
    async fn renew_experiment_claim(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<bool> {
        let _ = (tenant, id, owner, ttl);
        Err(Error::unsupported("this experiment store keeps no leases"))
    }

    /// Up to `limit` (1 to [`MAX_EXPERIMENT_BATCH`](crate::experiment::MAX_EXPERIMENT_BATCH),
    /// else `invalid_input`) non-terminal experiments of any tenant whose lease expired
    /// at least `grace` ago, or that have no lease and were created at least `grace` ago
    /// (a server that died between create and claim). Oldest first, by lease expiry or
    /// else creation, then by tenant and id. A `grace` beyond [`ClaimTtl::MAX`] is `invalid_input`.
    /// Provided: `unsupported`.
    async fn list_lapsed_experiments(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<(TenantId, ExperimentId)>> {
        let _ = (grace, limit);
        Err(Error::unsupported("this experiment store keeps no leases"))
    }

    /// The experiment `id` of `tenant`.
    async fn get_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
    ) -> Result<Option<Experiment>>;

    /// The experiments of `tenant`, of `dataset` only when given, newest first.
    async fn list_experiments(
        &self,
        tenant: &TenantId,
        dataset: Option<&DatasetId>,
        page: &PageRequest,
    ) -> Result<Page<Experiment>>;

    /// Deletes the experiment `id` of `tenant` and its item results. Idempotent.
    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()>;

    /// Inserts or replaces the result of `(result.experiment_id, result.item_id)` and
    /// returns the `seq` it assigned (the `seq` of `result` is ignored).
    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64>;

    /// The results of `experiment`, by item id.
    ///
    /// A page also ends before its records pass [`MAX_PAGE_BYTES`](crate::page::MAX_PAGE_BYTES)
    /// in stored size, keeping at least one, and then carries a next cursor.
    async fn list_item_results(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>>;

    /// The results of `experiment` written after `after_seq`, by `seq`, at most `limit`
    /// (1 to [`MAX_EXPERIMENT_BATCH`](crate::experiment::MAX_EXPERIMENT_BATCH), else
    /// `invalid_input`).
    async fn item_results_since(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        after_seq: u64,
        limit: u32,
    ) -> Result<Vec<ItemResult>>;

    /// Deletes the results of `item` in every experiment of `dataset` and returns their
    /// run trace ids, kept in a tombstone, so a repeated call returns them again.
    async fn purge_item_results(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<PurgedResults>;

    /// Removes the tombstone that `purge_item_results` left for `item`.
    async fn drop_purge_tombstones(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<()>;

    /// Compares `baseline` with `others` (1 to 9, distinct, same dataset), with one page
    /// of items by item id (at most 100; cursor: the last item id). Provided:
    /// `unsupported`.
    async fn compare_experiments(
        &self,
        tenant: &TenantId,
        baseline: &ExperimentId,
        others: &[ExperimentId],
        page: &PageRequest,
    ) -> Result<ExperimentComparison> {
        let _ = (tenant, baseline, others, page);
        Err(Error::unsupported(
            "this experiment store cannot compare experiments",
        ))
    }
}
