//! Background runs on the app's queues: the [`RunAgent`] job and [`Krusta::dispatch`].

use std::sync::Arc;

use krusta_core::api::CreateRunRequest;
use krusta_core::connector::Store;
use krusta_core::id::{AgentId, RunId, TenantId};
use krusta_core::run::{RunStatus, RunTarget};
use krusta_core::runner::RequestContext;
use krusta_core::{Error, ErrorCode, Result};
use laravel::container::Inject;
use laravel::queue::{Queueable, job};
use serde::{Deserialize, Serialize};

use crate::{Krusta, to_laravel_error};

/// Queued job that runs one stored, `pending` run on a Laravel queue worker.
///
/// Carries ids only (the tenant and the run id; run ids are unique per tenant, RFC 0011):
/// the request and the caller's context are in the run's queued-run record, and the owner
/// is on the run, so the payload stays small and no caller data lands in the jobs table.
/// [`Krusta::dispatch`] queues it; apps do not build it themselves.
///
/// The job is named `krusta.run_agent`, so payloads already queued keep resolving if the
/// type moves. It is tried once (a model call is not idempotent) with a 10 minute timeout,
/// like [`RUN_TIMEOUT`](crate::RUN_TIMEOUT). So a worker whose run table is full
/// (`rate_limited`) fails the run for good rather than retrying it later.
#[derive(Debug, Clone, Serialize, Deserialize, Queueable)]
pub struct RunAgent {
    /// The tenant of the run, from the caller's `scope`. A payload queued before the
    /// field existed reads as `default`, the only tenant runs had then.
    #[serde(default = "TenantId::local")]
    pub tenant_id: TenantId,
    /// The run that [`Krusta::dispatch`] stored as `pending`.
    pub run_id: RunId,
}

#[job(name = "krusta.run_agent", tries = 1, timeout = 10.minutes())]
impl RunAgent {
    /// Starts the stored run and waits for its segment to end.
    ///
    /// A run that is missing (for example a `MemoryStore` in a separate worker) fails with
    /// `not_found`; one that is no longer `pending` (delivered twice, or cancelled) is
    /// skipped. When the job's timeout drops this future, the run is stored as `failed`.
    async fn handle(self, krusta: Inject<Krusta>) -> laravel::Result<()> {
        run_stored(&krusta, &self.tenant_id, &self.run_id)
            .await
            .map_err(to_laravel_error)
    }

    /// Stores the run as `failed` if it is still `pending` or `running`, for example when
    /// the worker running it was killed. Safe to call more than once.
    ///
    /// A suspended run is left as it is: nothing is stuck, it waits for a person. A run
    /// that another worker is still driving can show `failed` for a moment, until that
    /// worker stores how it ended. After a timeout the run may show this hook's error
    /// rather than `timeout`; it ends `failed` either way.
    async fn failed(self, _error: &laravel::Error, krusta: Inject<Krusta>) -> laravel::Result<()> {
        // A fixed message: the run's owner reads it. Laravel reports the job's error.
        let stored = Error::internal("the queued job failed");
        fail_run(
            krusta.server().state().store(),
            &self.tenant_id,
            &self.run_id,
            &stored,
            Stuck::PendingOrRunning,
        )
        .await
        .map_err(to_laravel_error)
    }
}

/// The body of [`RunAgent::handle`].
async fn run_stored(krusta: &Krusta, tenant: &TenantId, run_id: &RunId) -> Result<()> {
    let state = krusta.server().state();
    let run = state
        .store()
        .get_run(tenant, run_id)
        .await?
        .ok_or_else(|| Error::not_found("run", run_id))?;
    let RunTarget::Agent { agent_id } = &run.target else {
        return Err(Error::unsupported(format!(
            "run `{run_id}` has a target this version cannot run"
        )));
    };
    let agent = krusta
        .agent(agent_id)
        .ok_or_else(|| Error::not_found("agent", agent_id))?;
    if let Some(guard) = state.runs().start_stored(agent, tenant, run_id).await? {
        return guard.wait().await.map(drop);
    }
    // No longer pending: another delivery started it, or it was cancelled. A run that
    // ended before it started (cancelled) leaves its record behind: delete it.
    let store = state.store();
    if let Some(run) = store.get_run(tenant, run_id).await?
        && run.status().is_terminal()
    {
        store.delete_queued_run(tenant, run_id).await?;
    }
    Ok(())
}

/// Which statuses [`fail_run`] treats as stuck.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stuck {
    /// Only `pending`: the job may have started on a worker, which then owns the run.
    Pending,
    /// `pending` or `running`: the job failed for good, so nothing drives the run.
    PendingOrRunning,
}

impl Stuck {
    const fn covers(self, status: RunStatus) -> bool {
        match status {
            RunStatus::Pending => true,
            RunStatus::Running => matches!(self, Self::PendingOrRunning),
            RunStatus::Suspended
            | RunStatus::Completed
            | RunStatus::Failed
            | RunStatus::Cancelled => false,
        }
    }
}

/// Stores run `run_id` of `tenant` as failed with `error` if its status is `stuck`, and
/// then deletes its queued-run record. A run that is not stuck, or that changed in between
/// (another worker moved it on), is left as it is with its record: a record is kept until
/// its run ends. The record of a run that already ended, or is missing, is deleted. `error` is
/// stored as is, so its owner reads it: give it a fixed message.
async fn fail_run(
    store: &Arc<dyn Store>,
    tenant: &TenantId,
    run_id: &RunId,
    error: &Error,
    stuck: Stuck,
) -> Result<()> {
    let ended = match store.get_run(tenant, run_id).await? {
        None => true,
        Some(run) if run.status().is_terminal() => true,
        Some(run) if stuck.covers(run.status()) => {
            let from = run.status();
            let mut failed = run;
            failed.fail(error)?;
            // `false`: the run moved on since it was read, so its new state stands.
            store.transition_run(tenant, run_id, from, &failed).await?
        }
        Some(_) => false,
    };
    if ended {
        store.delete_queued_run(tenant, run_id).await?;
    }
    Ok(())
}

/// Fails a dispatched run whose job was never pushed: armed while `dispatch` pushes the
/// job, so a dispatch dropped mid-push (a request timeout) leaves no `pending` run that
/// nothing will start. Its `Drop` spawns the write, since `Drop` cannot await.
struct PushGuard {
    store: Arc<dyn Store>,
    tenant_id: TenantId,
    run_id: Option<RunId>,
}

impl Drop for PushGuard {
    fn drop(&mut self) {
        let Some(run_id) = self.run_id.take() else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            report_cleanup(
                &run_id,
                Error::internal("no runtime to store the run as failed"),
            );
            return;
        };
        let store = Arc::clone(&self.store);
        let tenant = self.tenant_id.clone();
        drop(handle.spawn(async move {
            let error = Error::new(
                ErrorCode::Cancelled,
                "the run was dispatched but not queued",
            );
            if let Err(cleanup) = fail_run(&store, &tenant, &run_id, &error, Stuck::Pending).await {
                report_cleanup(&run_id, cleanup);
            }
        }));
    }
}

impl Krusta {
    /// Validates `request`, stores a `pending` run owned by `caller` with its queued-run
    /// record, queues a [`RunAgent`] job on the app's default queue connection, and
    /// returns the run id. Feature `queue`.
    ///
    /// The run is not live in this process: its owner reads it with `GET /v1/runs/{id}`
    /// and its thread's messages, but it is not listed by `GET /v1/runs` and cannot be
    /// streamed. A run that suspends (tool approval) stays suspended.
    ///
    /// # Errors
    ///
    /// - `invalid_input` when `caller` has no user, and for an invalid request (empty
    ///   messages, ...). Nothing is queued.
    /// - `not_found` for an unknown agent, or another caller's thread.
    /// - `unsupported` when the store cannot keep queued runs, or keeps only the `default`
    ///   tenant and `caller` is in another one (RFC 0011).
    /// - `backend` when the job could not be pushed; the run is then stored as `failed`.
    ///   On the `sync` connection (tests, local tools) the job runs inside the push, so a
    ///   failed job also answers `backend`, and the run keeps how it ended.
    ///
    /// Dropping the future before the push ends stores the run as `failed` (code
    /// `cancelled`), so no `pending` run is left without a job.
    ///
    /// Inside a database transaction, Laravel pushes the job only when the transaction
    /// commits. If it rolls back, the job is discarded but the run, stored outside the
    /// transaction, stays `pending`: dispatch after the transaction instead.
    pub async fn dispatch(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> Result<RunId> {
        let runner = self.runner_for(agent, &caller)?;
        let tenant = caller.caller.scope.tenant_id.clone();
        let state = self.server().state();
        let run_id = state.runs().store_pending(&runner, request, caller).await?;
        let mut guard = PushGuard {
            store: Arc::clone(state.store()),
            tenant_id: tenant.clone(),
            run_id: Some(run_id.clone()),
        };
        let pushed = RunAgent {
            tenant_id: tenant.clone(),
            run_id: run_id.clone(),
        }
        .dispatch()
        .await;
        guard.run_id = None;
        if let Err(err) = pushed {
            let err = Error::backend(err);
            // A fixed message: the run's owner reads it; the caller gets `err` itself.
            let stored = Error::new(ErrorCode::Backend, "the queued job could not be pushed");
            // The cleanup error never hides the push error.
            if let Err(cleanup) =
                fail_run(state.store(), &tenant, &run_id, &stored, Stuck::Pending).await
            {
                report_cleanup(&run_id, cleanup);
            }
            return Err(err);
        }
        Ok(run_id)
    }
}

/// Reports a failed cleanup through Laravel's error reporting, which logs it.
fn report_cleanup(run_id: &RunId, error: Error) {
    let error = Error::internal(format!("could not store queued run `{run_id}` as failed"))
        .with_source(error);
    laravel::report(laravel::Error::new(500, error));
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::connector::{QueuedRun, RunStore};
    use krusta_core::memory::MemoryStore;
    use krusta_core::run::Run;

    fn request() -> CreateRunRequest {
        serde_json::from_value(serde_json::json!({
            "messages": [{"role": "user", "content": [{"type": "text", "text": "oi"}]}]
        }))
        .expect("valid request")
    }

    async fn stored(status: RunStatus) -> (Arc<dyn Store>, RunId) {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let mut run = Run::for_agent(AgentId::try_from("echo").expect("valid id"));
        match status {
            RunStatus::Pending => {}
            RunStatus::Failed => run.fail(&Error::internal("boom")).expect("legal"),
            next => {
                run.transition(RunStatus::Running).expect("legal");
                if next != RunStatus::Running {
                    run.transition(next).expect("legal");
                }
            }
        }
        store.put_run(&run).await.expect("stored");
        let queued = QueuedRun::new(
            request(),
            RequestContext::for_user(krusta_core::id::UserId::from_static("user:1")),
        );
        store
            .put_queued_run(&TenantId::local(), &run.id, &queued)
            .await
            .expect("stored");
        (store, run.id)
    }

    #[tokio::test]
    async fn a_run_that_did_not_end_is_failed_and_its_record_deleted() {
        for status in [RunStatus::Pending, RunStatus::Running] {
            let (store, run_id) = stored(status).await;
            fail_run(
                &store,
                &TenantId::local(),
                &run_id,
                &Error::internal("worker died"),
                Stuck::PendingOrRunning,
            )
            .await
            .expect("failed");
            let run = store
                .get_run(&TenantId::local(), &run_id)
                .await
                .expect("read")
                .expect("exists");
            assert_eq!(run.status(), RunStatus::Failed, "from {status}");
            assert!(
                store
                    .get_queued_run(&TenantId::local(), &run_id)
                    .await
                    .expect("read")
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn a_run_that_ended_is_left_as_it_is() {
        for status in [
            RunStatus::Completed,
            RunStatus::Cancelled,
            RunStatus::Failed,
        ] {
            let (store, run_id) = stored(status).await;
            let before = store
                .get_run(&TenantId::local(), &run_id)
                .await
                .expect("read");
            fail_run(
                &store,
                &TenantId::local(),
                &run_id,
                &Error::internal("late"),
                Stuck::PendingOrRunning,
            )
            .await
            .expect("idempotent");
            assert_eq!(
                store
                    .get_run(&TenantId::local(), &run_id)
                    .await
                    .expect("read"),
                before,
                "{status}"
            );
        }
    }

    /// A run that is not stuck keeps its status and its record, which it needs until it
    /// ends.
    #[tokio::test]
    async fn a_run_that_is_not_stuck_keeps_its_record() {
        for (status, stuck) in [
            (RunStatus::Suspended, Stuck::PendingOrRunning),
            (RunStatus::Running, Stuck::Pending),
        ] {
            let (store, run_id) = stored(status).await;
            fail_run(
                &store,
                &TenantId::local(),
                &run_id,
                &Error::internal("late"),
                stuck,
            )
            .await
            .expect("nothing to fail");
            let run = store
                .get_run(&TenantId::local(), &run_id)
                .await
                .expect("read")
                .expect("exists");
            assert_eq!(run.status(), status);
            let record = store
                .get_queued_run(&TenantId::local(), &run_id)
                .await
                .expect("read");
            assert!(record.is_some(), "{status} keeps its record");
        }
    }

    #[test]
    fn a_payload_without_a_tenant_reads_as_default() {
        let job: RunAgent =
            serde_json::from_value(serde_json::json!({"run_id": "run_1"})).expect("valid job");
        assert_eq!(job.tenant_id, TenantId::local());
    }

    #[tokio::test]
    async fn a_missing_run_is_not_an_error() {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let run_id = RunId::generate();
        fail_run(
            &store,
            &TenantId::local(),
            &run_id,
            &Error::internal("gone"),
            Stuck::PendingOrRunning,
        )
        .await
        .expect("nothing to fail");
    }
}
