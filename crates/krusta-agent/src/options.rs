//! Per-run options: [`GenerateOptions`], [`OnInvalidOutput`].

use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;

use krusta_core::connector::{ModelProvider, ModelSettings};
use krusta_core::id::{ResourceId, RunId, ThreadId};
use krusta_core::runner::RequestContext;
use serde_json::Value;

/// What [`Agent::generate_as`](crate::Agent::generate_as) does when no attempt produced a
/// value of the output type (after [`GenerateOptions::structured_retries`]).
///
/// ```
/// use krusta_agent::{GenerateOptions, OnInvalidOutput};
/// use serde_json::json;
///
/// // Fail (the default).
/// assert_eq!(GenerateOptions::default().on_invalid_output, OnInvalidOutput::Strict);
///
/// // Complete the run with a configured value instead.
/// let opts = GenerateOptions::default()
///     .with_on_invalid_output(OnInvalidOutput::Fallback(json!({"city": "?", "celsius": 0})));
///
/// // "Warn and keep the raw text": ask for an `Option<T>` and fall back to `null`. The value
/// // is `None`, the raw answer is `output.text` and the problem is `Structured::invalid`.
/// let warn = GenerateOptions::default()
///     .with_on_invalid_output(OnInvalidOutput::Fallback(serde_json::Value::Null));
/// # let _ = (opts, warn);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnInvalidOutput {
    /// Fail with [`ErrorCode::Model`](krusta_core::ErrorCode::Model), the parse error and
    /// the raw answer (truncated). The default.
    #[default]
    Strict,
    /// Complete the run with this value, deserialized into the output type before the
    /// first model call (a value that does not deserialize fails the run with
    /// `invalid_input` at once). The result's
    /// [`invalid`](crate::Structured::invalid) says why the model's answer was not used.
    Fallback(Value),
}

/// Options of one run. Everything is optional: `GenerateOptions::default()` runs with the
/// agent's own settings.
///
/// Built with the `with_*` methods; the fields are public for reading.
///
/// ```
/// use std::num::NonZeroU32;
///
/// use krusta_agent::GenerateOptions;
/// use krusta_core::id::ThreadId;
/// use krusta_core::runner::RequestContext;
///
/// let opts = GenerateOptions::default()
///     .with_thread(ThreadId::try_from("t_1")?)
///     .with_context(RequestContext::for_user("ana"))
///     .with_max_steps(NonZeroU32::new(3).unwrap());
/// assert_eq!(opts.max_steps.map(NonZeroU32::get), Some(3));
/// assert_eq!(opts.structured_retries, 1);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct GenerateOptions {
    /// Id of the run. Generated when `None`.
    pub run_id: Option<RunId>,
    /// Conversation the run belongs to, passed to tools.
    pub thread_id: Option<ThreadId>,
    /// Owner of the thread, passed to tools.
    pub resource_id: Option<ResourceId>,
    /// Who is calling. Dynamic instructions are resolved from it.
    pub context: RequestContext,
    /// Overrides the agent's `max_steps`.
    pub max_steps: Option<NonZeroU32>,
    /// Replaces the agent's model settings for this run.
    pub settings: Option<ModelSettings>,
    /// Replaces the agent's model for this run.
    pub model: Option<Arc<dyn ModelProvider>>,
    /// How many times [`Agent::generate_as`](crate::Agent::generate_as) asks the model
    /// again after an answer that does not parse. Default 1.
    pub structured_retries: u32,
    /// What `generate_as` does once the retries are spent. Default
    /// [`OnInvalidOutput::Strict`].
    pub on_invalid_output: OnInvalidOutput,
}

impl Default for GenerateOptions {
    fn default() -> Self {
        Self {
            run_id: None,
            thread_id: None,
            resource_id: None,
            context: RequestContext::default(),
            max_steps: None,
            settings: None,
            model: None,
            structured_retries: 1,
            on_invalid_output: OnInvalidOutput::Strict,
        }
    }
}

impl fmt::Debug for GenerateOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GenerateOptions")
            .field("run_id", &self.run_id)
            .field("thread_id", &self.thread_id)
            .field("resource_id", &self.resource_id)
            .field("context", &self.context)
            .field("max_steps", &self.max_steps)
            .field("settings", &self.settings)
            .field("model", &self.model.as_ref().map(ModelProvider::info))
            .field("structured_retries", &self.structured_retries)
            .field("on_invalid_output", &self.on_invalid_output)
            .finish()
    }
}

impl GenerateOptions {
    /// Sets the run id (for example one already stored as `pending`).
    #[must_use]
    pub fn with_run_id(mut self, run_id: RunId) -> Self {
        self.run_id = Some(run_id);
        self
    }

    /// Sets the thread.
    #[must_use]
    pub fn with_thread(mut self, thread_id: ThreadId) -> Self {
        self.thread_id = Some(thread_id);
        self
    }

    /// Sets the resource (owner of the thread).
    #[must_use]
    pub fn with_resource(mut self, resource_id: ResourceId) -> Self {
        self.resource_id = Some(resource_id);
        self
    }

    /// Sets the request context.
    #[must_use]
    pub fn with_context(mut self, context: RequestContext) -> Self {
        self.context = context;
        self
    }

    /// Overrides the agent's `max_steps` for this run.
    #[must_use]
    pub fn with_max_steps(mut self, max_steps: NonZeroU32) -> Self {
        self.max_steps = Some(max_steps);
        self
    }

    /// Replaces the agent's model settings for this run.
    #[must_use]
    pub fn with_settings(mut self, settings: ModelSettings) -> Self {
        self.settings = Some(settings);
        self
    }

    /// Replaces the agent's model for this run.
    #[must_use]
    pub fn with_model(self, model: impl ModelProvider + 'static) -> Self {
        self.with_model_arc(Arc::new(model))
    }

    /// Replaces the agent's model for this run, from a shared provider.
    #[must_use]
    pub fn with_model_arc(mut self, model: Arc<dyn ModelProvider>) -> Self {
        self.model = Some(model);
        self
    }

    /// Sets how many times `generate_as` retries after an invalid answer.
    #[must_use]
    pub fn with_structured_retries(mut self, retries: u32) -> Self {
        self.structured_retries = retries;
        self
    }

    /// Sets what `generate_as` does once the retries are spent.
    #[must_use]
    pub fn with_on_invalid_output(mut self, strategy: OnInvalidOutput) -> Self {
        self.on_invalid_output = strategy;
        self
    }
}
