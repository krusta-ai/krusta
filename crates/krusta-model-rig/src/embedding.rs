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
//! published width, and fails with [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) for a model whose width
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
//!
//! Errors keep the codes of [`RigModel`](crate::RigModel). A reply with the wrong number of
//! vectors, or a vector of the wrong width, is [`ErrorCode::Model`](krusta_core::ErrorCode::Model): the provider returned
//! something unusable, and sending the same request again would not fix it.
//!
//! # Open question: vector order
//!
//! [`EmbeddingModel::embed`] promises one vector per input, in input order. The vectors
//! come back in the order of the provider's array. OpenAI-shaped replies also number
//! each vector (`data[].index`), but Rig's OpenAI decoder ignores that field, so a
//! compatible server that answered out of order would pair vectors with the wrong
//! inputs. OpenAI, Azure/Foundry and Ollama answer in order; nothing here can check it
//! until Rig exposes the index.

use krusta_core::connector::{EmbeddingModel, ModelInfo};
use krusta_core::{Error, Result, async_trait};
use rig_core::DynModel;
use rig_core::operation::Embedding;
use rig_core::providers::gemini::GeminiConfig;
use rig_core::providers::ollama::OllamaConfig;
use rig_core::providers::openai::OpenAIConfig;

use crate::convert;
use crate::providers::{GEMINI, OLLAMA, OPENAI, env_error, env_key, non_empty, shared_http};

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
    ///
    /// Every constructor of this crate ends here, so the width is checked once, here.
    ///
    /// # Errors
    ///
    /// `invalid_input` when `dimensions` is zero.
    ///
    /// ```
    /// use krusta_core::ErrorCode;
    /// use krusta_core::connector::{EmbeddingModel, ModelInfo};
    /// use krusta_model_rig::RigEmbedding;
    /// use rig_core::providers::openai::OpenAIConfig;
    ///
    /// let client = OpenAIConfig::new("api-key").client();
    /// let info = ModelInfo { provider: "openai".into(), model: "text-embedding-3-small".into() };
    /// let model = RigEmbedding::new(client.embedding("text-embedding-3-small", Some(256)), info.clone(), 256)?;
    /// assert_eq!(model.dimensions(), 256);
    ///
    /// let zero = RigEmbedding::new(client.embedding("text-embedding-3-small", None), info, 0);
    /// assert_eq!(zero.unwrap_err().code(), ErrorCode::InvalidInput);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn new(
        model: impl Into<DynModel<Embedding>>,
        info: ModelInfo,
        dimensions: usize,
    ) -> Result<Self> {
        if dimensions == 0 {
            return Err(Error::invalid_input(format!(
                "the width of embedding model `{}` must be at least 1: pass `dimensions` when \
                 the model's width is not known",
                info.model
            )));
        }
        Ok(Self {
            model: model.into(),
            info,
            dimensions,
        })
    }

    /// An OpenAI embedding model with `api_key`, at the public API.
    ///
    /// Fails with `invalid_input` when `api_key` or `model` is empty.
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
        let api_key = non_empty("OpenAI API key", api_key.into())?;
        Self::openai_on(
            &OpenAIConfig::new(api_key).connect(shared_http()?),
            model,
            dimensions,
        )
    }

    /// An OpenAI embedding model from `OPENAI_API_KEY` and the optional
    /// `OPENAI_BASE_URL` (any OpenAI-compatible endpoint).
    ///
    /// Fails with `invalid_input` when the key is missing or blank, or `model` is empty.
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
        Self::openai_from_env_config(config, model, dimensions)
    }

    /// [`Self::openai_from_env`] once the environment is read.
    fn openai_from_env_config(
        mut config: OpenAIConfig,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        config.api_key = env_key("OPENAI_API_KEY", &config.api_key)?;
        Self::openai_on(&config.connect(shared_http()?), model, dimensions)
    }

    /// A Gemini API embedding model with `api_key`.
    ///
    /// Fails with `invalid_input` when `api_key` or `model` is empty.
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
        let api_key = non_empty("Gemini API key", api_key.into())?;
        Self::gemini_on(
            &GeminiConfig::new(api_key).connect(shared_http()?),
            model,
            dimensions,
        )
    }

    /// A Gemini API embedding model from `GEMINI_API_KEY`.
    ///
    /// Fails with `invalid_input` when the key is missing or blank, or `model` is empty.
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
        Self::gemini_from_env_config(config, model, dimensions)
    }

    /// [`Self::gemini_from_env`] once the environment is read.
    fn gemini_from_env_config(
        mut config: GeminiConfig,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        config.api_key = env_key("GEMINI_API_KEY", &config.api_key)?;
        Self::gemini_on(&config.connect(shared_http()?), model, dimensions)
    }

    /// An Ollama embedding model served at `base_url` (for example
    /// `http://localhost:11434`), without credentials.
    ///
    /// Fails with `invalid_input` when `base_url` or `model` is empty.
    ///
    /// ```no_run
    /// # fn run() -> krusta_core::Result<()> {
    /// let model = krusta_model_rig::RigEmbedding::ollama("http://localhost:11434", "nomic-embed-text", None)?;
    /// # let _ = model;
    /// # Ok(())
    /// # }
    /// ```
    pub fn ollama(
        base_url: impl Into<String>,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let base_url = non_empty("Ollama base URL", base_url.into())?;
        let config = OllamaConfig::new().with_base_url(base_url);
        Self::ollama_on(&config.connect(shared_http()?), model, dimensions)
    }

    /// An Ollama embedding model at `OLLAMA_API_BASE_URL` (default: the local daemon),
    /// with the optional bearer token `OLLAMA_API_KEY`.
    ///
    /// Fails with `invalid_input` when a variable is not valid Unicode or `model` is
    /// empty.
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
        Self::ollama_on(&config.connect(shared_http()?), model, dimensions)
    }

    fn openai_on(
        client: &rig_core::providers::openai::OpenAI,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let model = non_empty("model id", model.into())?;
        Self::known(OPENAI, client.embedding(&model, dimensions), model)
    }

    fn gemini_on(
        client: &rig_core::providers::gemini::Gemini,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let model = non_empty("model id", model.into())?;
        Self::known(GEMINI, client.embedding(&model, dimensions), model)
    }

    fn ollama_on(
        client: &rig_core::providers::ollama::Ollama,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let model = non_empty("model id", model.into())?;
        Self::known(OLLAMA, client.embedding(&model, dimensions), model)
    }

    /// Wraps a provider model whose width Rig resolved from the caller or its tables (zero
    /// when unknown, which [`Self::new`] refuses).
    fn known(provider: &str, model: impl Into<DynModel<Embedding>>, id: String) -> Result<Self> {
        let model = model.into();
        let dimensions = model.capabilities().ndims;
        let info = ModelInfo {
            provider: provider.to_owned(),
            model: id,
        };
        Self::new(model, info, dimensions)
    }

    /// Embeds one provider-sized batch. The count and width are checked (`model` when
    /// wrong); the order is the reply's array order (see the module's open question on `data[].index`).
    async fn embed_batch(&self, batch: &[String]) -> Result<Vec<Vec<f32>>> {
        let response = self
            .model
            .call(batch.to_vec())
            .await
            .map_err(convert::from_provider_error)?;
        if response.embeddings.len() != batch.len() {
            return Err(Error::model(format!(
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
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "Krusta vectors are f32; narrowing is the point"
                    )]
                    Ok(embedding.vec.into_iter().map(|x| x as f32).collect())
                } else {
                    Err(Error::model(format!(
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

#[cfg(test)]
mod tests;
