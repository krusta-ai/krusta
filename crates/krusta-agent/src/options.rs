//! Per-run options: [`GenerateOptions`], [`OnInvalidOutput`], [`StructuringModel`],
//! [`StructuringInput`], [`SchemaInjection`], [`SchemaFormat`].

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

/// How [`Agent::generate_as`](crate::Agent::generate_as) gives the model the output schema.
///
/// ```
/// use krusta_agent::{GenerateOptions, SchemaFormat, SchemaInjection};
///
/// // A model without native JSON schema support that follows the last message best.
/// let opts = GenerateOptions::default()
///     .with_schema_injection(SchemaInjection::LastUserMessage)
///     .with_schema_format(SchemaFormat::Compact);
/// assert_eq!(opts.schema_injection, SchemaInjection::LastUserMessage);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SchemaInjection {
    /// `ModelRequest::output_schema` while the provider takes it; after its first
    /// `unsupported` answer, [`System`](Self::System) for the rest of the run. The default:
    /// the provider's answer is the capability check. A non-object schema is wrapped as in
    /// [`Native`](Self::Native).
    #[default]
    Auto,
    /// Always `ModelRequest::output_schema`; an `unsupported` answer fails the run.
    ///
    /// In this mode and in `Auto`, a schema whose root is not an object (`Vec<T>`, a
    /// number, an enum, an `Option`) is sent wrapped as `{ "value": ... }`, since strict
    /// providers require an object root, and an answer `{ "value": x }` is parsed as `x`
    /// (a bare `x` is accepted too).
    Native,
    /// Instructions with the schema appended to the system instructions, no
    /// `output_schema`.
    System,
    /// Instructions with the schema appended to the last user message of each request
    /// (not to the stored conversation), no `output_schema`. Some models follow the last
    /// message better than the system instructions.
    LastUserMessage,
    /// A synthetic `final_answer` tool whose arguments are the answer, offered next to the
    /// agent's own tools (not stored with them), and an instruction to call it. For
    /// providers that cannot combine tools with `output_schema`, or follow tool schemas
    /// better than instructions. A schema that is not an object is wrapped as
    /// `{ value: ... }`. A plain-text answer is still parsed; an agent with its own tool
    /// named `final_answer` fails with `invalid_input` (unless a structuring model
    /// answers, which has none of the agent's tools).
    FinalAnswerTool,
}

/// How the schema is written in the instructions of [`SchemaInjection::System`] and
/// [`SchemaInjection::LastUserMessage`] (and after an `Auto` fallback). The native
/// `output_schema` is always the full JSON Schema.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SchemaFormat {
    /// The full JSON Schema. The default.
    #[default]
    Full,
    /// A short type sketch such as `{ city: string, celsius: number }`: fewer tokens,
    /// without descriptions, formats or numeric bounds.
    Compact,
}

/// A second model that turns the agent's final answer into the output type of
/// [`Agent::generate_as`](crate::Agent::generate_as).
///
/// Useful when the agent's model is good at the task (tools, reasoning) but poor at
/// following a JSON Schema, or cannot combine tools with structured output: the agent runs
/// without an output schema and answers in prose, then the structuring model receives
/// that answer (and, with [`StructuringInput::Conversation`], the run's conversation)
/// with the schema. The structuring call has no tools and the provider's default
/// [`ModelSettings`].
///
/// ```
/// use krusta_agent::{GenerateOptions, StructuringInput, StructuringModel};
/// # use krusta_core::connector::*;
/// # struct Small;
/// # #[krusta_core::async_trait]
/// # impl ModelProvider for Small {
/// #     fn info(&self) -> ModelInfo { ModelInfo { provider: "fake".into(), model: "small".into() } }
/// #     async fn generate(&self, _: &ModelRequest) -> krusta_core::Result<ModelResponse> {
/// #         Err(krusta_core::Error::unsupported("example"))
/// #     }
/// # }
///
/// let opts = GenerateOptions::default()
///     .with_structuring_model(
///         StructuringModel::new(Small).with_input(StructuringInput::Conversation),
///     );
/// assert_eq!(opts.structuring.unwrap().input, StructuringInput::Conversation);
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct StructuringModel {
    /// The model that writes the JSON.
    pub model: Arc<dyn ModelProvider>,
    /// System instructions of the structuring call. `None` uses a built-in prompt that
    /// asks for the answer's content as JSON, without adding information.
    pub instructions: Option<String>,
    /// What the structuring model sees besides the schema. Default
    /// [`StructuringInput::Answer`].
    pub input: StructuringInput,
}

/// What a [`StructuringModel`] receives.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StructuringInput {
    /// Only the agent's final answer. The default.
    #[default]
    Answer,
    /// The final answer and, before it, the run's input and messages as a plain-text
    /// transcript (tool calls and results included as text, reasoning left out), so the
    /// request carries no tool parts. History recalled from memory is not included.
    Conversation,
}

impl fmt::Debug for StructuringModel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StructuringModel")
            .field("model", &self.model.info())
            .field("instructions", &self.instructions)
            .field("input", &self.input)
            .finish()
    }
}

impl StructuringModel {
    /// Structures with `model`, the built-in instructions and no history.
    pub fn new(model: impl ModelProvider + 'static) -> Self {
        Self::from_arc(Arc::new(model))
    }

    /// Like [`new`](Self::new), from a shared provider.
    pub fn from_arc(model: Arc<dyn ModelProvider>) -> Self {
        Self {
            model,
            instructions: None,
            input: StructuringInput::Answer,
        }
    }

    /// Replaces the built-in system instructions of the structuring call.
    #[must_use]
    pub fn with_instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = Some(instructions.into());
        self
    }

    /// Sets what the structuring model sees.
    #[must_use]
    pub fn with_input(mut self, input: StructuringInput) -> Self {
        self.input = input;
        self
    }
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
/// use krusta_core::id::{ThreadId, UserId};
/// use krusta_core::runner::RequestContext;
///
/// let opts = GenerateOptions::default()
///     .with_thread(ThreadId::try_from("t_1")?)
///     .with_context(RequestContext::for_user(UserId::try_from("ana")?))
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
    /// Resource of the thread (whose memory the conversation feeds), scoped by its owner;
    /// passed to tools.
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
    /// A second model that turns the answer into the output type of `generate_as`. `None`
    /// (the default): the agent's own model answers with the schema.
    pub structuring: Option<StructuringModel>,
    /// How `generate_as` gives the model the schema. Default [`SchemaInjection::Auto`].
    pub schema_injection: SchemaInjection,
    /// How the schema is written in instructions. Default [`SchemaFormat::Full`].
    pub schema_format: SchemaFormat,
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
            structuring: None,
            schema_injection: SchemaInjection::Auto,
            schema_format: SchemaFormat::Full,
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
            .field("structuring", &self.structuring)
            .field("schema_injection", &self.schema_injection)
            .field("schema_format", &self.schema_format)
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

    /// Sets the resource of the thread (whose memory the conversation feeds).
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

    /// Sets how `generate_as` gives the model the schema.
    #[must_use]
    pub fn with_schema_injection(mut self, injection: SchemaInjection) -> Self {
        self.schema_injection = injection;
        self
    }

    /// Sets how the schema is written in instructions.
    #[must_use]
    pub fn with_schema_format(mut self, format: SchemaFormat) -> Self {
        self.schema_format = format;
        self
    }

    /// Has `generate_as` structure the answer with a second model.
    #[must_use]
    pub fn with_structuring_model(mut self, structuring: StructuringModel) -> Self {
        self.structuring = Some(structuring);
        self
    }
}
