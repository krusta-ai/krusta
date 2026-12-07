//! Constructors for the providers Rig speaks natively: Anthropic, OpenAI, Gemini and Ollama.
//!
//! Every provider has the same two constructors, each returning a [`RigModel`]:
//!
//! | Provider | Explicit | From the environment | `gen_ai.provider.name` |
//! |---|---|---|---|
//! | Anthropic | [`anthropic`]`(api_key, model)` | [`anthropic_from_env`]`(model)` | `anthropic` |
//! | OpenAI | [`openai`]`(api_key, model)` | [`openai_from_env`]`(model)` | `openai` |
//! | Gemini (Google AI Studio) | [`gemini`]`(api_key, model)` | [`gemini_from_env`]`(model)` | `gcp.gemini` |
//! | Ollama | [`ollama`]`(base_url, model)` | [`ollama_from_env`]`(model)` | `ollama` |
//!
//! [`from_env`] picks the constructor from a [`ModelInfo`], for example the `model` of an
//! agent in `krusta.json`, so the model can change without recompiling.
//!
//! Requests go through a shared HTTP client (reqwest with rustls), built once per process,
//! with the default [`HttpLimits`]: a unary call that takes
//! longer than 10 minutes fails with `timeout`, a reply body over 64 MiB with `model`. See
//! [`transport`] for the limits on streams and how to change them.
//! API keys are kept in Rig's redacted secret type: they never appear in `Debug` output or
//! errors.
//!
//! ```no_run
//! use krusta_core::connector::{ModelProvider, ModelRequest, ModelSettings};
//! use krusta_core::message::Message;
//! use krusta_model_rig::providers;
//!
//! # async fn run() -> krusta_core::Result<()> {
//! let model = providers::anthropic_from_env("claude-sonnet-4-6")?;
//! let request = ModelRequest {
//!     system: Some("Answer in one word.".into()),
//!     messages: vec![Message::user("Capital of Pernambuco?")],
//!     tools: vec![],
//!     output_schema: None,
//!     settings: ModelSettings::default(),
//! };
//! let response = model.generate(&request).await?;
//! println!("{}", response.message.text());
//! # Ok(())
//! # }
//! ```

use krusta_core::connector::ModelInfo;
use krusta_core::{Error, Result};
use rig_core::client::env::EnvError;
use rig_core::http_client::DynHttpClient;
use rig_core::providers::anthropic::{Anthropic, AnthropicConfig};
use rig_core::providers::gemini::{Gemini, GeminiConfig};
use rig_core::providers::ollama::{Ollama, OllamaConfig};
use rig_core::providers::openai::{OpenAI, OpenAIConfig};
use rig_core::wire::Secret;

use crate::RigModel;
use crate::transport::{self, HttpLimits};

/// `gen_ai.provider.name` of Anthropic's own API.
pub const ANTHROPIC: &str = "anthropic";
/// `gen_ai.provider.name` of OpenAI's own API.
pub const OPENAI: &str = "openai";
/// `gen_ai.provider.name` of Google's Gemini API (AI Studio, `generativelanguage.googleapis.com`).
pub const GEMINI: &str = "gcp.gemini";
/// `gen_ai.provider.name` used for Ollama. OpenTelemetry lists no well-known value for
/// Ollama; this is the custom value its convention suggests (the product name, lowercase).
pub const OLLAMA: &str = "ollama";

/// The provider named by `info.provider`, configured from the environment like the
/// `*_from_env` constructors, for the model `info.model`.
///
/// Only the four providers in the table above are covered, matched exactly (lowercase, as
/// in `gen_ai.provider.name`). Anything else, including the Cloudflare and Foundry
/// providers of this crate, fails with `unsupported`: build those in code. Fails with
/// `invalid_input` when the provider's environment is incomplete.
///
/// ```
/// use krusta_core::ErrorCode;
/// use krusta_core::connector::{ModelInfo, ModelProvider};
/// use krusta_model_rig::providers;
///
/// let info = ModelInfo { provider: "ollama".into(), model: "qwen3".into() };
/// assert_eq!(providers::from_env(&info)?.info(), info);
///
/// let unknown = ModelInfo { provider: "acme".into(), model: "x".into() };
/// assert_eq!(providers::from_env(&unknown).unwrap_err().code(), ErrorCode::Unsupported);
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn from_env(info: &ModelInfo) -> Result<RigModel> {
    let model = info.model.clone();
    match info.provider.as_str() {
        ANTHROPIC => anthropic_from_env(model),
        OPENAI => openai_from_env(model),
        GEMINI => gemini_from_env(model),
        OLLAMA => ollama_from_env(model),
        other => Err(Error::unsupported(format!(
            "model provider {other:?}; use one of {ANTHROPIC}, {OPENAI}, {GEMINI}, {OLLAMA}, \
             or build the provider in code"
        ))),
    }
}

/// Anthropic's Messages API with `api_key`.
///
/// Fails with `invalid_input` when `api_key` or `model` is empty.
pub fn anthropic(api_key: impl Into<String>, model: impl Into<String>) -> Result<RigModel> {
    let api_key = non_empty("Anthropic API key", api_key.into())?;
    anthropic_on(
        &AnthropicConfig::new(api_key).connect(shared_http()?),
        model.into(),
    )
}

/// Anthropic's Messages API configured from the environment: `ANTHROPIC_API_KEY`
/// (required) and `ANTHROPIC_BASE_URL` (optional, for a proxy or gateway).
///
/// Fails with `invalid_input` when the key is missing or blank, or `model` is empty.
pub fn anthropic_from_env(model: impl Into<String>) -> Result<RigModel> {
    let config = AnthropicConfig::from_env().map_err(env_error)?;
    anthropic_from_env_config(config, model.into())
}

/// [`anthropic_from_env`] once the environment is read.
fn anthropic_from_env_config(mut config: AnthropicConfig, model: String) -> Result<RigModel> {
    config.api_key = env_key("ANTHROPIC_API_KEY", &config.api_key)?;
    anthropic_on(&config.connect(shared_http()?), model)
}

pub(crate) fn anthropic_on(client: &Anthropic, model: String) -> Result<RigModel> {
    let model = non_empty("model id", model)?;
    let info = info(ANTHROPIC, &model);
    Ok(RigModel::new(client.completion(model), info))
}

/// OpenAI with `api_key`, on the API Rig picks for OpenAI (the Responses API).
///
/// The Responses API has no stop sequences: a request with `settings.stop` fails with
/// `unsupported`.
///
/// Fails with `invalid_input` when `api_key` or `model` is empty.
pub fn openai(api_key: impl Into<String>, model: impl Into<String>) -> Result<RigModel> {
    let api_key = non_empty("OpenAI API key", api_key.into())?;
    openai_on(
        &OpenAIConfig::new(api_key).connect(shared_http()?),
        model.into(),
    )
}

/// OpenAI configured from the environment: `OPENAI_API_KEY` (required) and
/// `OPENAI_BASE_URL` (optional).
///
/// Fails with `invalid_input` when the key is missing or blank, or `model` is empty.
pub fn openai_from_env(model: impl Into<String>) -> Result<RigModel> {
    let config = OpenAIConfig::from_env().map_err(env_error)?;
    openai_from_env_config(config, model.into())
}

/// [`openai_from_env`] once the environment is read.
fn openai_from_env_config(mut config: OpenAIConfig, model: String) -> Result<RigModel> {
    config.api_key = env_key("OPENAI_API_KEY", &config.api_key)?;
    openai_on(&config.connect(shared_http()?), model)
}

pub(crate) fn openai_on(client: &OpenAI, model: String) -> Result<RigModel> {
    let model = non_empty("model id", model)?;
    let info = info(OPENAI, &model);
    Ok(RigModel::new(client.completion(model), info))
}

/// Google's Gemini API (`generateContent`) with `api_key`.
///
/// Fails with `invalid_input` when `api_key` or `model` is empty.
pub fn gemini(api_key: impl Into<String>, model: impl Into<String>) -> Result<RigModel> {
    let api_key = non_empty("Gemini API key", api_key.into())?;
    gemini_on(
        &GeminiConfig::new(api_key).connect(shared_http()?),
        model.into(),
    )
}

/// Google's Gemini API configured from the environment: `GEMINI_API_KEY` (required).
///
/// Fails with `invalid_input` when the key is missing or blank, or `model` is empty.
pub fn gemini_from_env(model: impl Into<String>) -> Result<RigModel> {
    let config = GeminiConfig::from_env().map_err(env_error)?;
    gemini_from_env_config(config, model.into())
}

/// [`gemini_from_env`] once the environment is read.
fn gemini_from_env_config(mut config: GeminiConfig, model: String) -> Result<RigModel> {
    config.api_key = env_key("GEMINI_API_KEY", &config.api_key)?;
    gemini_on(&config.connect(shared_http()?), model)
}

pub(crate) fn gemini_on(client: &Gemini, model: String) -> Result<RigModel> {
    let model = non_empty("model id", model)?;
    let info = info(GEMINI, &model);
    Ok(RigModel::new(client.completion(model), info))
}

/// The Ollama daemon at `base_url` (for example `http://localhost:11434`), through its
/// OpenAI-compatible chat API, without credentials.
///
/// Fails with `invalid_input` when `base_url` or `model` is empty.
pub fn ollama(base_url: impl Into<String>, model: impl Into<String>) -> Result<RigModel> {
    let base_url = non_empty("Ollama base URL", base_url.into())?;
    ollama_on(
        &OllamaConfig::new()
            .with_base_url(base_url)
            .connect(shared_http()?),
        model.into(),
    )
}

/// The Ollama daemon configured from the environment: `OLLAMA_API_BASE_URL` (optional,
/// defaults to `http://localhost:11434`) and `OLLAMA_API_KEY` (optional bearer token for a
/// proxied daemon).
///
/// Fails with `invalid_input` when a variable is set but not valid Unicode, or `model` is
/// empty.
pub fn ollama_from_env(model: impl Into<String>) -> Result<RigModel> {
    let config = OllamaConfig::from_env().map_err(env_error)?;
    ollama_on(&config.connect(shared_http()?), model.into())
}

pub(crate) fn ollama_on(client: &Ollama, model: String) -> Result<RigModel> {
    let model = non_empty("model id", model)?;
    let info = info(OLLAMA, &model);
    Ok(RigModel::new(client.completion(model), info))
}

fn info(provider: &str, model: &str) -> ModelInfo {
    ModelInfo {
        provider: provider.to_owned(),
        model: model.to_owned(),
    }
}

/// `value` without surrounding whitespace, or `invalid_input` naming `what` when it is
/// blank. The value itself is never put in the error, since it may be a secret.
pub(crate) fn non_empty(what: &str, value: String) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        Err(Error::invalid_input(format!("{what} must not be empty")))
    } else if trimmed.len() == value.len() {
        Ok(value)
    } else {
        Ok(trimmed.to_owned())
    }
}

/// `value` without surrounding whitespace, or `invalid_input` naming `what` unless it is
/// non-empty printable ASCII without spaces, the shape of a key sent in an HTTP header.
/// The value itself is never put in the error.
pub(crate) fn header_secret(what: &str, value: String) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        Err(Error::invalid_input(format!(
            "{what} must be non-empty printable ASCII without spaces"
        )))
    } else if trimmed.len() == value.len() {
        Ok(value)
    } else {
        Ok(trimmed.to_owned())
    }
}

/// The credential Rig read from the environment variable `var`, checked like an
/// explicit key: trimmed, and `invalid_input` naming `var` when blank. Rig's
/// `env::required` accepts an empty value and leaves this check to its callers.
pub(crate) fn env_key(var: &str, key: &Secret) -> Result<Secret> {
    non_empty(
        &format!("environment variable `{var}`"),
        key.expose().to_owned(),
    )
    .map(Secret::from)
}

/// Rig's environment errors name the variable, never its value.
pub(crate) fn env_error(err: EnvError) -> Error {
    Error::invalid_input(err.to_string()).with_source(err)
}

/// Rig's process-wide reqwest client with the default [`HttpLimits`], shared by every
/// provider of this crate.
///
/// Fails with `unsupported` when rig-core is built without its `reqwest` feature.
pub(crate) fn shared_http() -> Result<DynHttpClient> {
    transport::http_client(HttpLimits::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::ErrorCode;
    use krusta_core::connector::ModelProvider;

    #[test]
    fn constructors_report_otel_provider_names() {
        let cases = [
            (anthropic("k", "claude-sonnet-4-6"), "anthropic"),
            (openai("k", "gpt-5.2"), "openai"),
            (gemini("k", "gemini-2.5-flash"), "gcp.gemini"),
            (ollama("http://localhost:11434", "qwen3"), "ollama"),
        ];
        for (model, provider) in cases {
            let info = model.unwrap().info();
            assert_eq!(info.provider, provider);
            assert_ne!(info.model, "");
        }
    }

    #[test]
    fn empty_key_or_model_is_invalid_input() {
        for result in [
            anthropic("", "m"),
            anthropic("k", " "),
            openai("", "m"),
            gemini("k", ""),
            ollama("", "m"),
        ] {
            assert_eq!(result.unwrap_err().code(), ErrorCode::InvalidInput);
        }
    }

    #[test]
    fn blank_key_from_the_environment_is_invalid_input() {
        for (result, var) in [
            (
                anthropic_from_env_config(AnthropicConfig::new(""), "m".into()),
                "ANTHROPIC_API_KEY",
            ),
            (
                openai_from_env_config(OpenAIConfig::new(" "), "m".into()),
                "OPENAI_API_KEY",
            ),
            (
                gemini_from_env_config(GeminiConfig::new("\t"), "m".into()),
                "GEMINI_API_KEY",
            ),
        ] {
            let err = result.unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput);
            assert!(err.message().contains(var), "{err}");
        }
    }

    #[test]
    fn non_empty_returns_the_trimmed_value() {
        assert_eq!(non_empty("model id", " m\n".into()).unwrap(), "m");
        assert_eq!(
            env_key("ANTHROPIC_API_KEY", &Secret::from(" k ")).unwrap(),
            Secret::from("k")
        );
    }

    #[test]
    fn header_secret_trims_and_refuses_without_echoing() {
        assert_eq!(header_secret("key", " k-1\n".into()).unwrap(), "k-1");
        for bad in ["", " \t", "has space", "naïve", "bell\u{7}"] {
            let err = header_secret("key", bad.into()).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput);
            assert!(
                bad.trim().is_empty() || !err.message().contains(bad.trim()),
                "{err}"
            );
        }
    }

    #[test]
    fn from_env_dispatches_on_the_provider_name() {
        let cases = [
            (ANTHROPIC, "ANTHROPIC_API_KEY"),
            (OPENAI, "OPENAI_API_KEY"),
            (GEMINI, "GEMINI_API_KEY"),
        ];
        for (provider, key_var) in cases {
            let info = ModelInfo {
                provider: provider.into(),
                model: "m".into(),
            };
            // Works with or without the key in the environment: either the right provider
            // is built, or the error names that provider's variable.
            match from_env(&info) {
                Ok(model) => assert_eq!(model.info(), info),
                Err(err) => {
                    assert_eq!(err.code(), ErrorCode::InvalidInput);
                    assert!(err.message().contains(key_var), "{provider}: {err}");
                }
            }
        }
        let capitalised = ModelInfo {
            provider: "Anthropic".into(),
            model: "m".into(),
        };
        assert_eq!(
            from_env(&capitalised).unwrap_err().code(),
            ErrorCode::Unsupported
        );
    }

    #[test]
    fn debug_never_shows_the_api_key() {
        let model = anthropic("sk-secret-value", "claude-sonnet-4-6").unwrap();
        let debug = format!("{model:?}");
        assert!(!debug.contains("sk-secret-value"), "{debug}");
    }

    #[test]
    fn env_errors_name_the_variable_not_the_value() {
        let err = env_error(EnvError::Variable {
            name: "ANTHROPIC_API_KEY",
            source: std::env::VarError::NotPresent,
        });
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert!(err.message().contains("ANTHROPIC_API_KEY"));
    }
}
