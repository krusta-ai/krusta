//! The [`Krusta`] service: the configured server, its agents and its store.

use std::sync::Arc;

use krusta_core::api::{CreateRunRequest, RunResult};
use krusta_core::id::AgentId;
use krusta_core::runner::{AgentRunner, RequestContext};
use krusta_core::{Error, Result};
use krusta_server::{Server, ServerBuilder};

use crate::auth::LaravelAuth;

/// Krusta inside a Laravel Rust app: the configured server, its agents and its store.
///
/// Register one as a singleton in `src/app.rs` and inject it with `Inject<Krusta>`. Cheap to
/// clone.
///
/// ```ignore
/// app.singleton(async |app| {
///     let builder = Server::builder()
///         .agent(Arc::new(support_agent(app.config())?))
///         .store(Arc::new(LaravelStore::default_connection()?));
///     Ok(Krusta::new(builder)?)
/// });
/// ```
#[derive(Clone)]
pub struct Krusta {
    server: Server,
}

impl std::fmt::Debug for Krusta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let agents: Vec<&str> = self
            .server
            .state()
            .agents()
            .map(|agent| agent.id().as_str())
            .collect();
        f.debug_struct("Krusta")
            .field("agents", &agents)
            .finish_non_exhaustive()
    }
}

impl Krusta {
    /// Builds the server with [`LaravelAuth`] as its authenticator and a required store.
    ///
    /// An authenticator set on `builder` is replaced, so every API caller is a Laravel user.
    ///
    /// # Errors
    ///
    /// Fails like [`ServerBuilder::build`] (duplicate agent ids, ...), and with
    /// `invalid_input` when `builder` has no store: web and worker processes must share one,
    /// which the default in-memory store is not.
    ///
    /// ```
    /// use krusta_core::ErrorCode;
    /// use krusta_laravel::Krusta;
    /// use krusta_server::Server;
    ///
    /// let err = Krusta::new(Server::builder()).unwrap_err();
    /// assert_eq!(err.code(), ErrorCode::InvalidInput);
    /// ```
    pub fn new(builder: ServerBuilder) -> Result<Self> {
        let server = builder
            .auth(Arc::new(LaravelAuth))
            .require_store()
            .build()?;
        Ok(Self { server })
    }

    /// The wrapped server: its state, run manager and store.
    pub fn server(&self) -> &Server {
        &self.server
    }

    /// The agent with this id, if any.
    pub fn agent(&self, id: &AgentId) -> Option<Arc<dyn AgentRunner>> {
        self.server.state().agent(id)
    }

    /// Starts a run in this process, owned by `caller`, and waits until its current segment
    /// ends (finished or suspended).
    ///
    /// The run is live in this process like one started over HTTP: its owner lists,
    /// streams, resumes and cancels it through the API.
    ///
    /// A controller that calls this inside a request is bound by the route's `Timeout` (30 s
    /// by default in Laravel Rust); raise it on that route for long runs.
    ///
    /// # Errors
    ///
    /// - `invalid_input` when `caller` has no user (take it from [`caller`](crate::caller)):
    ///   a run without an owner would be visible to no API caller.
    /// - `not_found` for an unknown agent.
    /// - Whatever starting or waiting for the run fails with (`invalid_input` for empty
    ///   messages, ...).
    pub async fn run(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> Result<RunResult> {
        let runner = self.runner_for(agent, &caller)?;
        let runs = self.server.state().runs();
        let run_id = runs.start(runner, request, caller.clone()).await?;
        runs.wait(&run_id, &caller).await
    }

    /// The agent `agent` for a run owned by `caller`: `invalid_input` when `caller` has no
    /// user, `not_found` for an unknown agent.
    pub(crate) fn runner_for(
        &self,
        agent: &AgentId,
        caller: &RequestContext,
    ) -> Result<Arc<dyn AgentRunner>> {
        if caller
            .caller
            .principal
            .as_ref()
            .and_then(|p| p.user_id())
            .is_none()
        {
            return Err(Error::invalid_input(
                "a run needs a caller with a user: take it from `krusta_laravel::caller`",
            ));
        }
        self.agent(agent)
            .ok_or_else(|| Error::not_found("agent", agent))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn krusta_is_send_and_sync() {
        assert_send_sync::<Krusta>();
    }

    #[test]
    fn run_futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}
        let krusta = Krusta::new(
            Server::builder().store(Arc::new(krusta_core::memory::MemoryStore::default())),
        )
        .expect("a store is set");
        let agent = AgentId::try_from("echo").expect("valid id");
        let future = krusta.run(
            &agent,
            CreateRunRequest {
                messages: Vec::new(),
                thread_id: None,
                resource_id: None,
            },
            RequestContext::default(),
        );
        assert_send(&future);
        #[cfg(feature = "queue")]
        assert_send(&krusta.dispatch(
            &agent,
            CreateRunRequest {
                messages: Vec::new(),
                thread_id: None,
                resource_id: None,
            },
            RequestContext::default(),
        ));
    }
}
