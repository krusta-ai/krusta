//! [`RigEmbedding`]: a Rig embedding model behind Krusta's `EmbeddingModel`.
//!
//! Wrap any Rig embedding model with [`RigEmbedding::new`], or build one for a known
//! provider:
//!
//! | Constructor | Provider (`gen_ai.provider.name`) | Credentials |
//! |---|---|---|
//! | [`RigEmbedding::openai`], [`RigEmbedding::openai_from_env`] | `openai` | `OPENAI_API_KEY`, optional `OPENAI_BASE_URL` |
//! | [`RigEmbedding::gemini`], [`RigEmbedding::gemini_from_env`] | `gcp.gemini` | `GEMINI_API_KEY` |
//! | [`RigEmbedding::ollama`], [`RigEmbedding::ollama_from_env`] | `ollama` | optional `OLLAMA_API_BASE_URL`, `OLLAMA_API_KEY` |
//!
//! Every constructor takes `dimensions: Option<usize>`. `None` uses the model's
//! published width, and fails with [`ErrorCode::InvalidInput`] for a model whose width
//! is not known. Known widths:
//!
//! | Model | Width |
//! |---|---|
//! | OpenAI `text-embedding-3-small` | 1536 (`Some(n)` shortens it) |
//! | OpenAI `text-embedding-3-large` | 3072 (`Some(n)` shortens it) |
//! | OpenAI `text-embedding-ada-002` | 1536 (fixed) |
//! | Gemini `gemini-embedding-001` | 3072 (`Some(n)` shortens it) |
//! | Gemini `text-embedding-004` | 768 |
//! | Ollama `all-minilm` | 384 |
//! | Ollama `nomic-embed-text`, `embeddinggemma` | 768 |
//! | Ollama `mxbai-embed-large`, `bge-m3` | 1024 |
//!
//! Gemini sends the width as `output_dimensionality` and defaults to 768 for any other
//! model. Ollama never sends a width: for Ollama, `dimensions` only states what the
//! model returns.

use krusta_core::connector::{EmbeddingModel, ModelInfo};
use krusta_core::{Error, ErrorCode, Result, async_trait};
use rig_core::error::ErrorKind;
use rig_core::operation::Embedding;
use rig_core::providers::gemini::GeminiConfig;
use rig_core::providers::ollama::OllamaConfig;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::{DynModel, ProviderError};

/// `gen_ai.provider.name` of OpenAI.
const OPENAI: &str = "openai";
/// `gen_ai.provider.name` of the Gemini API.
const GEMINI: &str = "gcp.gemini";
/// `gen_ai.provider.name` used for Ollama (not in the OpenTelemetry list).
const OLLAMA: &str = "ollama";

/// Any Rig embedding model, used as a Krusta
/// [`EmbeddingModel`].
#[derive(Clone)]
pub struct RigEmbedding {
    model: DynModel<Embedding>,
    info: ModelInfo,
    dimensions: usize,
}

impl RigEmbedding {
    /// Wraps a Rig embedding model that returns vectors of length `dimensions`.
    pub fn new(model: impl Into<DynModel<Embedding>>, info: ModelInfo, dimensions: usize) -> Self {
        Self {
            model: model.into(),
            info,
            dimensions,
        }
    }

    /// An OpenAI embedding model with `api_key`, at the public API.
    ///
    /// ```no_run
    /// use krusta_core::connector::EmbeddingModel;
    /// use krusta_model_rig::RigEmbedding;
    ///
    /// # async fn run() -> krusta_core::Result<()> {
    /// let model = RigEmbedding::openai("sk-...", "text-embedding-3-small", None)?;
    /// assert_eq!(model.dimensions(), 1536);
    /// let vectors = model.embed(&["hello".to_owned()]).await?;
    /// # let _ = vectors;
    /// # Ok(())
    /// # }
    /// ```
    pub fn openai(
        api_key: impl Into<String>,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        Self::openai_on(
            &OpenAIConfig::new(api_key.into()).client(),
            model,
            dimensions,
        )
    }

    /// An OpenAI embedding model from `OPENAI_API_KEY` and the optional
    /// `OPENAI_BASE_URL` (any OpenAI-compatible endpoint).
    ///
    /// ```no_run
    /// # fn run() -> krusta_core::Result<()> {
    /// let model = krusta_model_rig::RigEmbedding::openai_from_env("text-embedding-3-large", Some(256))?;
    /// # let _ = model;
    /// # Ok(())
    /// # }
    /// ```
    pub fn openai_from_env(model: impl Into<String>, dimensions: Option<usize>) -> Result<Self> {
        let config = OpenAIConfig::from_env().map_err(env_error)?;
        Self::openai_on(&config.client(), model, dimensions)
    }

    /// A Gemini API embedding model with `api_key`.
    ///
    /// ```no_run
    /// # fn run() -> krusta_core::Result<()> {
    /// let model = krusta_model_rig::RigEmbedding::gemini("key", "gemini-embedding-001", Some(768))?;
    /// # let _ = model;
    /// # Ok(())
    /// # }
    /// ```
    pub fn gemini(
        api_key: impl Into<String>,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        Self::gemini_on(
            &GeminiConfig::new(api_key.into()).client(),
            model,
            dimensions,
        )
    }

    /// A Gemini API embedding model from `GEMINI_API_KEY`.
    ///
    /// ```no_run
    /// # fn run() -> krusta_core::Result<()> {
    /// let model = krusta_model_rig::RigEmbedding::gemini_from_env("text-embedding-004", None)?;
    /// # let _ = model;
    /// # Ok(())
    /// # }
    /// ```
    pub fn gemini_from_env(model: impl Into<String>, dimensions: Option<usize>) -> Result<Self> {
        let config = GeminiConfig::from_env().map_err(env_error)?;
        Self::gemini_on(&config.client(), model, dimensions)
    }

    /// An Ollama embedding model served at `base_url` (for example
    /// `http://localhost:11434`), without credentials.
    ///
    /// ```no_run
    /// # fn run() -> krusta_core::Result<()> {
    /// let model = krusta_model_rig::RigEmbedding::ollama("http://localhost:11434", "nomic-embed-text", None)?;
    /// # let _ = model;
    /// # Ok(())
    /// # }
    /// ```
    pub fn ollama(
        base_url: impl AsRef<str>,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let config = OllamaConfig::new().with_base_url(base_url);
        Self::ollama_on(&config.client(), model, dimensions)
    }

    /// An Ollama embedding model at `OLLAMA_API_BASE_URL` (default: the local daemon),
    /// with the optional bearer token `OLLAMA_API_KEY`.
    ///
    /// ```no_run
    /// # fn run() -> krusta_core::Result<()> {
    /// let model = krusta_model_rig::RigEmbedding::ollama_from_env("qwen3-embedding", Some(4096))?;
    /// # let _ = model;
    /// # Ok(())
    /// # }
    /// ```
    pub fn ollama_from_env(model: impl Into<String>, dimensions: Option<usize>) -> Result<Self> {
        let config = OllamaConfig::from_env().map_err(env_error)?;
        Self::ollama_on(&config.client(), model, dimensions)
    }

    fn openai_on(
        client: &rig_core::providers::openai::OpenAI,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let model = model.into();
        Self::known(OPENAI, client.embedding(&model, dimensions), model)
    }

    fn gemini_on(
        client: &rig_core::providers::gemini::Gemini,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let model = model.into();
        Self::known(GEMINI, client.embedding(&model, dimensions), model)
    }

    fn ollama_on(
        client: &rig_core::providers::ollama::Ollama,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let model = model.into();
        Self::known(OLLAMA, client.embedding(&model, dimensions), model)
    }

    /// Wraps a provider model whose width Rig resolved from the caller or its tables.
    fn known(provider: &str, model: impl Into<DynModel<Embedding>>, id: String) -> Result<Self> {
        let model = model.into();
        let dimensions = model.capabilities().ndims;
        if dimensions == 0 {
            return Err(Error::invalid_input(format!(
                "the width of embedding model `{id}` is unknown: pass `dimensions`"
            )));
        }
        let info = ModelInfo {
            provider: provider.to_owned(),
            model: id,
        };
        Ok(Self::new(model, info, dimensions))
    }

    /// Embeds one provider-sized batch.
    async fn embed_batch(&self, batch: &[String]) -> Result<Vec<Vec<f32>>> {
        let response = self
            .model
            .call(batch.to_vec())
            .await
            .map_err(provider_error)?;
        if response.embeddings.len() != batch.len() {
            return Err(Error::backend(format!(
                "{} returned {} embeddings for {} inputs",
                self.info.provider,
                response.embeddings.len(),
                batch.len()
            )));
        }
        response
            .embeddings
            .into_iter()
            .map(|embedding| {
                if embedding.vec.len() == self.dimensions {
                    // Narrowing to f32 is the point: Krusta vectors are f32.
                    #[allow(clippy::cast_possible_truncation)]
                    Ok(embedding.vec.into_iter().map(|x| x as f32).collect())
                } else {
                    Err(Error::backend(format!(
                        "{} returned a vector of {} dimensions, expected {}",
                        self.info.provider,
                        embedding.vec.len(),
                        self.dimensions
                    )))
                }
            })
            .collect()
    }
}

#[async_trait]
impl EmbeddingModel for RigEmbedding {
    fn info(&self) -> ModelInfo {
        self.info.clone()
    }

    fn dimensions(&self) -> usize {
        self.dimensions
    }

    /// Embeds `inputs` in batches no larger than the provider accepts, one request at
    /// a time. Empty input returns empty output without a request.
    async fn embed(&self, inputs: &[String]) -> Result<Vec<Vec<f32>>> {
        // Zero means "no limit known": send everything in one request.
        let batch_size = match self.model.capabilities().max_documents {
            0 => inputs.len().max(1),
            n => n,
        };
        let mut vectors = Vec::with_capacity(inputs.len());
        for batch in inputs.chunks(batch_size) {
            vectors.extend(self.embed_batch(batch).await?);
        }
        Ok(vectors)
    }
}

impl std::fmt::Debug for RigEmbedding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RigEmbedding")
            .field("info", &self.info)
            .field("dimensions", &self.dimensions)
            .finish_non_exhaustive()
    }
}

/// A missing or invalid environment variable. The message names the variable, never
/// its value.
fn env_error(err: rig_core::client::env::EnvError) -> Error {
    Error::invalid_input(err.to_string()).with_source(err)
}

/// Maps a Rig provider failure to the Krusta code callers branch on.
fn provider_error(err: ProviderError) -> Error {
    let report = err.report();
    let code = match (report.kind, report.http_status) {
        (_, Some(401 | 403)) => ErrorCode::Unauthorized,
        (_, Some(429)) => ErrorCode::RateLimited,
        (ErrorKind::Timeout, _) => ErrorCode::Timeout,
        (ErrorKind::Cancelled, _) => ErrorCode::Cancelled,
        (ErrorKind::Request | ErrorKind::Url, _) => ErrorCode::InvalidInput,
        // A provider that rejected the request for good (a 4xx other than the above).
        (ErrorKind::ProviderResponse, _) if !report.retryable => ErrorCode::Model,
        // Transport failures, 5xx, and replies that do not answer the request.
        _ => ErrorCode::Backend,
    };
    Error::new(code, err.to_string()).with_source(err)
}

#[cfg(test)]
mod tests;
