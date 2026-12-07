//! A Krusta server with scripted agents, for client end-to-end and contract tests.
//!
//! ```sh
//! KRUSTA_ADDR=127.0.0.1:0 KRUSTA_API_KEY=dev-token cargo run -p krusta-server --example dev_server
//! ```
//!
//! - Agent `echo` answers with the text of the user's last message. When that text is
//!   `suspend`, the run suspends instead; resuming it finishes with `resumed`.
//! - Bearer token from `KRUSTA_API_KEY` (default `dev-token`). Its user is the tenant's
//!   owner, so the dataset, score and experiment routes, which need that role, answer too.
//! - Datasets and scores in memory, empty at start.
//! - Scorer `equals_expected`, for experiments started on the server.
//! - Experiments in memory, with three preloaded on dataset `ds_preloaded` (see
//!   [`preload_experiments`]): `exp_preloaded_baseline` and `exp_preloaded_candidate`,
//!   completed with one scored item each, and `exp_preloaded_running`, running with no
//!   server behind it (a cancel sets its flag and leaves it running; the example serves
//!   the router alone, so no experiment recovery ends it). The dataset itself is not
//!   stored: no experiment route reads it.
//! - One preloaded trace (see [`TRACE_ID`]) whose root span belongs to `echo`, for a
//!   finished run owned by the token's user (traces are visible to their run's owner).
//! - Listens on `KRUSTA_ADDR` (default `127.0.0.1:0`, a free port) and prints exactly one
//!   line, `listening on http://<addr>`, to stdout once bound.
#![expect(
    clippy::print_stdout,
    reason = "prints the bound address for the caller"
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::connector::{ExperimentStore, Store, StoreExporter, TraceExporter};
use krusta_core::dataset::DatasetVersion;
use krusta_core::event::RunEvent;
use krusta_core::experiment::{
    CreateExperimentRequest, Experiment, ExperimentStatus, ExperimentTarget, ItemResult, ItemStatus,
};
use krusta_core::id::{
    AgentId, DatasetId, DatasetItemId, ExperimentId, RunId, ScorerName, TenantId, ThreadId, UserId,
};
use krusta_core::memory::{
    MemoryDatasetStore, MemoryExperimentStore, MemoryScoreStore, MemoryStore, MemoryTraceStore,
};
use krusta_core::message::{Message, Role};
use krusta_core::principal::Principal;
use krusta_core::principal::ProjectRole;
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::score::{Score, ScoreDirection, ScoreResult, ScoreValue, ScorerKind};
use krusta_core::tool::ToolSpec;
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use krusta_core::{Error, Result};
use krusta_server::{Authenticator, Server, SimpleAuth};
use serde_json::{Map, Value, json};

/// Id of the preloaded trace.
const TRACE_ID: u128 = 0x4bf9_2f35_77b3_4da6_a3ce_929d_0e0e_4736;
/// Token used when `KRUSTA_API_KEY` is not set.
const DEFAULT_TOKEN: &str = "dev-token";
/// User of the bearer token.
const USER: &str = "dev";
/// Address used when `KRUSTA_ADDR` is not set.
const DEFAULT_ADDR: &str = "127.0.0.1:0";

/// [`SimpleAuth`], with every caller the owner of the tenant (`default`).
struct OwnerAuth(SimpleAuth);

#[async_trait::async_trait]
impl Authenticator for OwnerAuth {
    async fn authenticate(&self, headers: &axum::http::HeaderMap) -> Result<RequestContext> {
        let mut context = self.0.authenticate(headers).await?;
        context.caller.roles = vec![ProjectRole::Owner];
        Ok(context)
    }
}

/// Answers with the user's text; suspends on `suspend`.
struct Echo {
    id: AgentId,
    store: Arc<dyn Store>,
    /// Thread of each suspended run, to persist the message written on resume.
    suspended: Mutex<HashMap<RunId, Option<ThreadId>>>,
}

impl Echo {
    async fn persist(&self, thread: Option<&ThreadId>, messages: &[Message]) -> Result<()> {
        match thread {
            Some(thread) => {
                self.store
                    .append_messages(&TenantId::local(), thread, messages)
                    .await
            }
            None => Ok(()),
        }
    }
}

fn finished(text: &str) -> RunEvent {
    RunEvent::RunFinished {
        status: RunStatus::Completed,
        usage: Usage {
            input_tokens: 1,
            output_tokens: u64::try_from(text.split_whitespace().count()).unwrap_or(u64::MAX),
        },
        error: None,
    }
}

/// `TextDelta`, `Message` and `RunFinished` for `text`, after persisting the message.
async fn reply(
    agent: &Echo,
    thread: Option<&ThreadId>,
    mut events: Vec<RunEvent>,
    text: &str,
) -> Result<BoxStream<'static, RunEvent>> {
    let message = Message::assistant(text);
    agent
        .persist(thread, std::slice::from_ref(&message))
        .await?;
    events.extend([
        RunEvent::TextDelta { text: text.into() },
        RunEvent::Message { message },
        finished(text),
    ]);
    Ok(futures_util::stream::iter(events).boxed())
}

#[async_trait::async_trait]
impl AgentRunner for Echo {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn description(&self) -> Option<&str> {
        Some("Repeats the user's message. Send `suspend` to get a suspended run.")
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        let text = input
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)
            .map(Message::text)
            .ok_or_else(|| Error::invalid_input("expected a user message"))?;
        self.persist(input.thread_id.as_ref(), &input.messages)
            .await?;
        if text.trim() == "suspend" {
            self.suspended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(input.run_id, input.thread_id);
            let events = vec![
                RunEvent::RunStarted,
                RunEvent::Suspended {
                    reason: "waiting for approval".into(),
                    payload: json!({"question": "continue?"}),
                },
            ];
            return Ok(futures_util::stream::iter(events).boxed());
        }
        reply(
            self,
            input.thread_id.as_ref(),
            vec![RunEvent::RunStarted],
            &text,
        )
        .await
    }

    async fn resume(
        &self,
        run_id: &RunId,
        _payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        let thread = self
            .suspended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(run_id)
            .ok_or_else(|| Error::not_found("suspended run", run_id))?;
        reply(self, thread.as_ref(), Vec::new(), "resumed").await
    }
}

/// One finished `invoke_agent echo` span of `run` that started a second ago.
fn preloaded_trace(run: &RunId) -> SpanRecord {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    let mut attributes = Map::new();
    attributes.insert(attr::GEN_AI_OPERATION_NAME.into(), json!("invoke_agent"));
    attributes.insert(attr::GEN_AI_AGENT_NAME.into(), json!("echo"));
    attributes.insert(attr::KRUSTA_RUN_ID.into(), json!(run.as_str()));
    SpanRecord {
        trace_id: TraceId::from_u128(TRACE_ID),
        span_id: SpanId::from_u64(0x00f0_67aa_0ba9_02b7),
        parent_span_id: None,
        name: "invoke_agent echo".into(),
        kind: SpanKind::Agent,
        start_time_unix_nano: UnixNanos(now.saturating_sub(1_000_000_000)),
        end_time_unix_nano: UnixNanos(now),
        status: SpanStatus::Ok,
        attributes,
    }
}

/// Creates experiment `id` of the local tenant on `ds_preloaded`, moved to `status`
/// (`running` or `completed`). A completed one has one scored result, for item `dsi_1`.
async fn preload_experiment(
    store: &MemoryExperimentStore,
    id: &str,
    status: ExperimentStatus,
    value: f64,
) -> Result<()> {
    let tenant = TenantId::local();
    let scorer = ScorerName::try_from("exact_match")?;
    let request = CreateExperimentRequest::new(
        id,
        DatasetId::try_from("ds_preloaded")?,
        ExperimentTarget::agent(AgentId::try_from("echo")?),
        vec![scorer.clone()],
    );
    let id = ExperimentId::try_from(id)?;
    let experiment =
        Experiment::from_request(tenant.clone(), id.clone(), request, DatasetVersion::FIRST);
    store.create_experiment(&experiment).await?;
    let (pending, running) = (ExperimentStatus::Pending, ExperimentStatus::Running);
    store
        .transition_experiment(&tenant, &id, pending, running, None)
        .await?;
    if status == running {
        return Ok(());
    }
    let mut result = ItemResult::new(
        id.clone(),
        DatasetItemId::try_from("dsi_1")?,
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    result.output = Some(json!("Hello!"));
    let graded = Score::new(
        scorer,
        ScoreValue::try_from(value)?,
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
    );
    result.scores = vec![ScoreResult::Scored(graded)];
    store.put_item_result(&tenant, &result).await?;
    store
        .transition_experiment(&tenant, &id, running, status, None)
        .await?;
    Ok(())
}

/// The preloaded experiments (see the module docs).
async fn preload_experiments(store: &MemoryExperimentStore) -> Result<()> {
    let completed = ExperimentStatus::Completed;
    preload_experiment(store, "exp_preloaded_baseline", completed, 0.0).await?;
    preload_experiment(store, "exp_preloaded_candidate", completed, 1.0).await?;
    preload_experiment(
        store,
        "exp_preloaded_running",
        ExperimentStatus::Running,
        0.0,
    )
    .await
}

fn env_or(name: &str, default: &str) -> Result<String> {
    match std::env::var(name) {
        Ok(value) => Ok(value),
        Err(std::env::VarError::NotPresent) => Ok(default.to_owned()),
        Err(err) => Err(err.into()),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let token = env_or(krusta_server::API_KEY_ENV, DEFAULT_TOKEN)?;
    let addr = env_or(krusta_server::ADDR_ENV, DEFAULT_ADDR)?;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    // A finished run of the token's user, which the preloaded trace belongs to.
    let mut run = Run::for_agent(AgentId::try_from("echo")?);
    run.owner = Some(Principal::User {
        user_id: UserId::try_from(USER)?,
    });
    run.transition(RunStatus::Running)?;
    run.transition(RunStatus::Completed)?;
    store.put_run(&run).await?;
    let traces = Arc::new(MemoryTraceStore::new(100)?);
    StoreExporter::new(Arc::clone(&traces))
        .export(&[preloaded_trace(&run.id)])
        .await?;
    let echo = Echo {
        id: AgentId::try_from("echo")?,
        store: Arc::clone(&store),
        suspended: Mutex::new(HashMap::new()),
    };

    let experiments = Arc::new(MemoryExperimentStore::new());
    preload_experiments(&experiments).await?;

    let server = Server::builder()
        .agent(Arc::new(echo))
        .store(store)
        .trace_store(traces)
        .datasets(Arc::new(MemoryDatasetStore::default()))
        .scores(Arc::new(MemoryScoreStore::default()))
        .experiments(experiments)
        .scorer(Arc::new(krusta_evals::checks::equals_expected()))
        .auth(Arc::new(OwnerAuth(SimpleAuth::new().token(token, USER)?)))
        .build()?;

    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .map_err(|e| Error::invalid_input(format!("cannot bind `{addr}`: {e}")).with_source(e))?;
    let local = listener.local_addr().map_err(Error::backend)?;
    println!("listening on http://{local}");
    krusta_server::axum::serve(listener, server.router())
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(Error::backend)
}
