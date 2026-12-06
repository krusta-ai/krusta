//! Cloudflare model endpoints: Workers AI and AI Gateway, through their
//! OpenAI-compatible APIs.
//!
//! Two endpoints, two types:
//!
//! - [`WorkersAi`]: Cloudflare's AI REST API at
//!   `https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/v1`, authenticated with a
//!   Cloudflare API token (`Authorization: Bearer …`). It serves Workers AI models
//!   (`@cf/meta/llama-3.3-70b-instruct-fp8-fast`) and, since May 2026, third-party models named
//!   `{provider}/{model}` (`openai/gpt-5.5`), billed through Unified Billing and routed through
//!   AI Gateway. [`WorkersAiBuilder::gateway`] picks the gateway (`cf-aig-gateway-id`); without
//!   it, third-party models use the account's default gateway and Workers AI models skip
//!   AI Gateway. This is the endpoint Cloudflare now recommends, and the only one with
//!   embeddings.
//! - [`AiGateway`]: AI Gateway's older unified OpenAI-compatible endpoint at
//!   `https://gateway.ai.cloudflare.com/v1/{account_id}/{gateway_id}/compat`, for gateways that
//!   use stored provider keys (BYOK) or a provider key sent with each request. Cloudflare
//!   documents only chat completions on it, so it offers no embeddings.
//!
//! Both take the AI Gateway options Cloudflare documents for every request: caching
//! ([`CachePolicy`]: `cf-aig-skip-cache`, `cf-aig-cache-ttl`) and log metadata
//! ([`MetadataValue`]: `cf-aig-metadata`).
//!
//! # Provider names
//!
//! OpenTelemetry's `gen_ai.provider.name` has no Cloudflare value, so
//! [`ModelInfo::provider`](krusta_core::connector::ModelInfo::provider) follows the
//! `{vendor}.{product}` shape OpenTelemetry uses for other multi-product vendors
//! (`azure.ai.openai`, `gcp.vertex_ai`): [`WORKERS_AI_PROVIDER`] for Workers AI models, and
//! [`AI_GATEWAY_PROVIDER`] for third-party models reached through AI Gateway, whose model id
//! keeps its `{provider}/` prefix so traces still say who served it.
//!
//! # Example
//!
//! ```no_run
//! use krusta_model_rig::cloudflare::{AccountId, ApiToken, CachePolicy, GatewayId, WorkersAi};
//!
//! # fn run() -> krusta_core::Result<()> {
//! let account = AccountId::try_from("0123456789abcdef0123456789abcdef")?;
//! let token = ApiToken::try_from(std::env::var("CLOUDFLARE_API_TOKEN").unwrap_or_default())?;
//! let cloudflare = WorkersAi::builder(account, token)
//!     .gateway(GatewayId::try_from("my-gateway")?)
//!     .cache(CachePolicy::Ttl(std::time::Duration::from_secs(3600)))
//!     .metadata("team", "search")
//!     .build()?;
//! let llama = cloudflare.chat("@cf/meta/llama-3.3-70b-instruct-fp8-fast")?;
//! let embedder = cloudflare.embedding("@cf/baai/bge-base-en-v1.5", 768)?;
//! # let _ = (llama, embedder);
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use krusta_core::connector::ModelInfo;
use krusta_core::{Error, Result};
use rig_core::DynModel;
use rig_core::http_client::{
    self, DynHttpClient, Exchange, HeaderMap, HeaderValue, HttpClientExt, HttpMiddleware,
};
use rig_core::operation::{Completion, Embedding};
use rig_core::providers::openai::wire::{Auth, Dialect, Quirks};
use rig_core::providers::openai::{OpenAI, OpenAIConfig};
use rig_core::serde_json;
use rig_core::wasm_compat::WasmBoxedFuture;

use crate::providers::header_secret;
use crate::transport::{self, HttpLimits};
use crate::{RigEmbedding, RigModel};

/// [`ModelInfo::provider`](krusta_core::connector::ModelInfo::provider) for Workers AI models
/// (`@cf/…`, `@hf/…`). OpenTelemetry defines no Cloudflare value; see the module docs.
pub const WORKERS_AI_PROVIDER: &str = "cloudflare.workers_ai";

/// [`ModelInfo::provider`](krusta_core::connector::ModelInfo::provider) for third-party models
/// reached through AI Gateway (`openai/…`, `anthropic/…`). See the module docs.
pub const AI_GATEWAY_PROVIDER: &str = "cloudflare.ai_gateway";

/// Most metadata entries AI Gateway keeps per request (it ignores the rest).
pub const MAX_METADATA_ENTRIES: usize = 10;

/// Most bytes of JSON-encoded metadata AI Gateway accepts per request.
pub const MAX_METADATA_BYTES: usize = 12_288;

/// Longest gateway id Cloudflare accepts.
const MAX_GATEWAY_ID_LEN: usize = 64;

/// The AI REST API's OpenAI-compatible root, before the account id.
const API_BASE: &str = "https://api.cloudflare.com/client/v4/accounts";

/// AI Gateway's root, before the account id.
const GATEWAY_BASE: &str = "https://gateway.ai.cloudflare.com/v1";

/// The rig dialect for the AI REST API: plain OpenAI Chat Completions with a bearer token.
/// Embedding replies are not required to report usage, which Cloudflare does not promise.
const WORKERS_AI_DIALECT: Dialect =
    Dialect::gateway(WORKERS_AI_PROVIDER, "", "CLOUDFLARE_API_TOKEN").with_quirks(quirks());

/// The rig dialect for AI Gateway's compat endpoint: the provider key is optional
/// (stored keys or Unified Billing need none), so no `Authorization` header is sent without one.
const AI_GATEWAY_DIALECT: Dialect = Dialect::gateway(AI_GATEWAY_PROVIDER, "", "CF_AIG_TOKEN")
    .with_quirks({
        let mut quirks = quirks();
        quirks.auth = Auth::OptionalBearer;
        quirks
    });

/// OpenAI quirks without the usage requirement on embedding replies.
const fn quirks() -> Quirks {
    let mut quirks = Quirks::openai();
    quirks.embedding.requires_usage = false;
    quirks
}

/// A Cloudflare account id: 32 hexadecimal digits, as shown in the dashboard.
///
/// ```
/// use krusta_model_rig::cloudflare::AccountId;
///
/// assert!(AccountId::try_from("0123456789abcdef0123456789abcdef").is_ok());
/// assert!(AccountId::try_from("not-an-account").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AccountId(String);

impl AccountId {
    /// The id as Cloudflare writes it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for AccountId {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        if value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit()) {
            Ok(Self(value.to_owned()))
        } else {
            Err(Error::invalid_input(
                "a Cloudflare account id is 32 hexadecimal digits",
            ))
        }
    }
}

impl TryFrom<String> for AccountId {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::try_from(value.as_str())
    }
}

impl FromStr for AccountId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::try_from(value)
    }
}

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An AI Gateway id: 1 to 64 ASCII letters, digits, `-` or `_` (for example `default`).
///
/// ```
/// use krusta_model_rig::cloudflare::GatewayId;
///
/// assert!(GatewayId::try_from("my-gateway").is_ok());
/// assert!(GatewayId::try_from("a/b").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GatewayId(String);

impl GatewayId {
    /// The id as Cloudflare writes it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for GatewayId {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        let valid = (1..=MAX_GATEWAY_ID_LEN).contains(&value.len())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if valid {
            Ok(Self(value.to_owned()))
        } else {
            Err(Error::invalid_input(format!(
                "an AI Gateway id is 1 to {MAX_GATEWAY_ID_LEN} ASCII letters, digits, `-` or `_`"
            )))
        }
    }
}

impl TryFrom<String> for GatewayId {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::try_from(value.as_str())
    }
}

impl FromStr for GatewayId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::try_from(value)
    }
}

impl fmt::Display for GatewayId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A bearer credential: a Cloudflare API token, an AI Gateway token or a provider API key.
///
/// Surrounding whitespace (such as the newline of a file or environment variable) is
/// trimmed; the rest must be non-empty printable ASCII without spaces. It is never
/// shown: `Debug` prints `ApiToken(<redacted>)`, there is no `Display`, and errors never
/// include it.
///
/// ```
/// use krusta_model_rig::cloudflare::ApiToken;
///
/// let token = ApiToken::try_from("secret-token")?;
/// assert_eq!(format!("{token:?}"), "ApiToken(<redacted>)");
/// assert_eq!(ApiToken::try_from("secret-token\n")?, token);
/// assert!(ApiToken::try_from("").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct ApiToken(String);

impl ApiToken {
    /// The token itself, for sending.
    fn expose(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for ApiToken {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl TryFrom<String> for ApiToken {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        header_secret("a token", value).map(Self)
    }
}

impl fmt::Debug for ApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiToken(<redacted>)")
    }
}

/// How AI Gateway caches a request's response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CachePolicy {
    /// The gateway's own setting; no header is sent.
    #[default]
    GatewayDefault,
    /// Bypass the cache for this request (`cf-aig-skip-cache: true`).
    Skip,
    /// Cache the response this long (`cf-aig-cache-ttl`, whole seconds; at least one second,
    /// fractions dropped). Cloudflare caps it at one month.
    Ttl(Duration),
}

/// One `cf-aig-metadata` value. AI Gateway takes strings, numbers and booleans, not objects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataValue {
    /// A string.
    String(String),
    /// An integer.
    Integer(i64),
    /// A boolean.
    Bool(bool),
}

impl From<&str> for MetadataValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<String> for MetadataValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<i64> for MetadataValue {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<bool> for MetadataValue {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<MetadataValue> for serde_json::Value {
    fn from(value: MetadataValue) -> Self {
        match value {
            MetadataValue::String(s) => Self::String(s),
            MetadataValue::Integer(n) => Self::from(n),
            MetadataValue::Bool(b) => Self::Bool(b),
        }
    }
}

/// AI Gateway options shared by both endpoints, validated in `build`.
#[derive(Debug, Clone, Default)]
struct GatewayOptions {
    cache: CachePolicy,
    /// In insertion order; a repeated key keeps its last value.
    metadata: Vec<(String, MetadataValue)>,
}

impl GatewayOptions {
    fn set_metadata(&mut self, key: String, value: MetadataValue) {
        self.metadata.retain(|(existing, _)| *existing != key);
        self.metadata.push((key, value));
    }

    /// The `cf-aig-*` headers these options send.
    fn headers(&self) -> Result<Vec<(&'static str, HeaderValue)>> {
        let mut headers = Vec::new();
        match self.cache {
            CachePolicy::GatewayDefault => {}
            CachePolicy::Skip => {
                headers.push(("cf-aig-skip-cache", HeaderValue::from_static("true")));
            }
            CachePolicy::Ttl(ttl) => {
                let secs = ttl.as_secs();
                if secs == 0 {
                    return Err(Error::invalid_input(
                        "the AI Gateway cache TTL is at least one second",
                    ));
                }
                headers.push(("cf-aig-cache-ttl", HeaderValue::from(secs)));
            }
        }
        if !self.metadata.is_empty() {
            if self.metadata.len() > MAX_METADATA_ENTRIES {
                return Err(Error::invalid_input(format!(
                    "AI Gateway keeps at most {MAX_METADATA_ENTRIES} metadata entries, got {}",
                    self.metadata.len()
                )));
            }
            let object: serde_json::Map<String, serde_json::Value> = self
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), value.clone().into()))
                .collect();
            let json = serde_json::Value::Object(object).to_string();
            if json.len() > MAX_METADATA_BYTES {
                return Err(Error::invalid_input(format!(
                    "AI Gateway metadata is at most {MAX_METADATA_BYTES} bytes of JSON, got {}",
                    json.len()
                )));
            }
            // serde_json escapes control characters, so every byte is a valid header byte.
            let value = HeaderValue::from_bytes(json.as_bytes())
                .map_err(|e| Error::invalid_input("invalid AI Gateway metadata").with_source(e))?;
            headers.push(("cf-aig-metadata", value));
        }
        Ok(headers)
    }
}

/// A model id, as the endpoint addresses it.
enum ModelRef<'a> {
    /// A Workers AI model: `@cf/…` or `@hf/…`.
    WorkersAi(&'a str),
    /// A third-party model through AI Gateway: `{provider}/{model}`.
    ThirdParty(&'a str),
}

impl<'a> ModelRef<'a> {
    fn parse(model: &'a str) -> Result<Self> {
        if model.is_empty() || !model.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::invalid_input(
                "a model id is non-empty printable ASCII without spaces",
            ));
        }
        if model.starts_with('@') {
            return Ok(Self::WorkersAi(model));
        }
        match model.split_once('/') {
            Some((provider, rest)) if !provider.is_empty() && !rest.is_empty() => {
                Ok(Self::ThirdParty(model))
            }
            _ => Err(Error::invalid_input(format!(
                "`{model}` is neither a Workers AI model (`@cf/…`) nor `{{provider}}/{{model}}`"
            ))),
        }
    }

    fn info(&self) -> ModelInfo {
        let (provider, model) = match self {
            Self::WorkersAi(model) => (WORKERS_AI_PROVIDER, model),
            Self::ThirdParty(model) => (AI_GATEWAY_PROVIDER, model),
        };
        ModelInfo {
            provider: provider.to_owned(),
            model: (*model).to_owned(),
        }
    }
}

/// Adds fixed `cf-aig-*` headers to every request the transport sends.
struct CloudflareHeaders(Vec<(&'static str, HeaderValue)>);

impl HttpMiddleware for CloudflareHeaders {
    fn before_request_headers<'a>(
        &'a self,
        _exchange: Exchange<'a>,
        headers: &'a mut HeaderMap,
    ) -> WasmBoxedFuture<'a, http_client::Result<()>> {
        for (name, value) in &self.0 {
            headers.insert(*name, value.clone());
        }
        Box::pin(async { Ok(()) })
    }
}

/// `config` on `http`, with `headers` added to every request.
fn connect(
    config: OpenAIConfig,
    headers: &[(&'static str, HeaderValue)],
    http: impl HttpClientExt + 'static,
) -> OpenAI {
    let mut http = DynHttpClient::new(http);
    if !headers.is_empty() {
        http = http.with_middleware(CloudflareHeaders(headers.to_vec()));
    }
    config.connect(http)
}

fn check_dimensions(dimensions: usize) -> Result<()> {
    if dimensions == 0 {
        return Err(Error::invalid_input(
            "an embedding model has at least one dimension",
        ));
    }
    Ok(())
}

/// Cloudflare's AI REST API (Workers AI's OpenAI-compatible endpoints): Workers AI models and,
/// through AI Gateway, third-party models. See the [module docs](self).
#[derive(Clone)]
pub struct WorkersAi {
    config: OpenAIConfig,
    headers: Vec<(&'static str, HeaderValue)>,
    limits: HttpLimits,
}

impl WorkersAi {
    /// Workers AI for `account`, authenticated with a Cloudflare API token that has the
    /// Workers AI Read permission, and no AI Gateway options.
    pub fn new(account: AccountId, token: ApiToken) -> Self {
        Self {
            config: Self::config(account, token),
            headers: Vec::new(),
            limits: HttpLimits::default(),
        }
    }

    /// A builder for AI Gateway options (gateway, caching, metadata).
    pub fn builder(account: AccountId, token: ApiToken) -> WorkersAiBuilder {
        WorkersAiBuilder {
            account,
            token,
            gateway: None,
            options: GatewayOptions::default(),
            limits: HttpLimits::default(),
        }
    }

    fn config(account: AccountId, token: ApiToken) -> OpenAIConfig {
        let (AccountId(account), ApiToken(token)) = (account, token);
        OpenAIConfig::with_key(&WORKERS_AI_DIALECT, token)
            .with_base_url(format!("{API_BASE}/{account}/ai/v1"))
    }

    /// The chat model `model`: a Workers AI id (`@cf/meta/llama-3.3-70b-instruct-fp8-fast`) or
    /// a third-party `{provider}/{model}` (`openai/gpt-5.5`), served by
    /// `POST …/ai/v1/chat/completions`.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) when `model` is
    /// neither form.
    pub fn chat(&self, model: &str) -> Result<RigModel> {
        let (model, info) = self.chat_model(model, transport::http_client(self.limits)?)?;
        Ok(RigModel::new(model, info))
    }

    /// The embedding model `model` (`@cf/baai/bge-base-en-v1.5`), whose vectors have
    /// `dimensions` entries, served by `POST …/ai/v1/embeddings`.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) when `model` is not a
    /// valid id or `dimensions` is zero.
    pub fn embedding(&self, model: &str, dimensions: usize) -> Result<RigEmbedding> {
        let (model, info) =
            self.embedding_model(model, dimensions, transport::http_client(self.limits)?)?;
        Ok(RigEmbedding::new(model, info, dimensions))
    }

    fn chat_model(
        &self,
        model: &str,
        http: impl HttpClientExt + 'static,
    ) -> Result<(DynModel<Completion>, ModelInfo)> {
        let info = ModelRef::parse(model)?.info();
        let client = connect(self.config.clone(), &self.headers, http);
        Ok((client.chat(model).into(), info))
    }

    fn embedding_model(
        &self,
        model: &str,
        dimensions: usize,
        http: impl HttpClientExt + 'static,
    ) -> Result<(DynModel<Embedding>, ModelInfo)> {
        check_dimensions(dimensions)?;
        let info = ModelRef::parse(model)?.info();
        let client = connect(self.config.clone(), &self.headers, http);
        // No width in the request: Workers AI models have a fixed width and the
        // endpoint does not document `dimensions`.
        Ok((client.embedding(model, None).into(), info))
    }
}

impl fmt::Debug for WorkersAi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkersAi")
            .field("base_url", &self.config.base_url)
            .finish_non_exhaustive()
    }
}

/// Builds a [`WorkersAi`] with AI Gateway options. Made by [`WorkersAi::builder`].
#[derive(Debug, Clone)]
pub struct WorkersAiBuilder {
    account: AccountId,
    token: ApiToken,
    gateway: Option<GatewayId>,
    options: GatewayOptions,
    limits: HttpLimits,
}

impl WorkersAiBuilder {
    /// Route through this AI Gateway (`cf-aig-gateway-id`). Without it, third-party models use
    /// the account's default gateway and Workers AI models skip AI Gateway, so caching and
    /// metadata apply to them only with a gateway.
    #[must_use]
    pub fn gateway(mut self, gateway: GatewayId) -> Self {
        self.gateway = Some(gateway);
        self
    }

    /// How AI Gateway caches responses.
    #[must_use]
    pub fn cache(mut self, cache: CachePolicy) -> Self {
        self.options.cache = cache;
        self
    }

    /// Adds a `cf-aig-metadata` entry to every request's log. A repeated key keeps its last
    /// value.
    #[must_use]
    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.options.set_metadata(key.into(), value.into());
        self
    }

    /// Limits on every HTTP call of the models built from it. Default:
    /// [`HttpLimits::default()`], a unary call taking at most 10 minutes and reading at
    /// most 64 MiB; see [`transport`].
    #[must_use]
    pub fn http_limits(mut self, limits: HttpLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The configured endpoint.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) for a cache TTL under
    /// one second, more than [`MAX_METADATA_ENTRIES`] metadata entries, or more than
    /// [`MAX_METADATA_BYTES`] of metadata.
    pub fn build(self) -> Result<WorkersAi> {
        let mut headers = self.options.headers()?;
        if let Some(gateway) = &self.gateway {
            let value = HeaderValue::from_str(gateway.as_str())
                .map_err(|e| Error::invalid_input("invalid gateway id").with_source(e))?;
            headers.insert(0, ("cf-aig-gateway-id", value));
        }
        Ok(WorkersAi {
            config: WorkersAi::config(self.account, self.token),
            headers,
            limits: self.limits,
        })
    }
}

/// AI Gateway's unified OpenAI-compatible endpoint (`…/{gateway_id}/compat`), for third-party
/// models named `{provider}/{model}` (`anthropic/claude-sonnet-4-5`,
/// `workers-ai/@cf/meta/llama-3.3-70b-instruct-fp8-fast`). See the [module docs](self).
#[derive(Clone)]
pub struct AiGateway {
    config: OpenAIConfig,
    headers: Vec<(&'static str, HeaderValue)>,
    limits: HttpLimits,
}

impl AiGateway {
    /// A builder for the gateway `gateway` of `account`.
    pub fn builder(account: AccountId, gateway: GatewayId) -> AiGatewayBuilder {
        AiGatewayBuilder {
            account,
            gateway,
            provider_key: None,
            gateway_token: None,
            options: GatewayOptions::default(),
            limits: HttpLimits::default(),
        }
    }

    /// The chat model `model`, written `{provider}/{model}`, served by
    /// `POST …/compat/chat/completions`.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) when `model` is not
    /// `{provider}/{model}`.
    pub fn chat(&self, model: &str) -> Result<RigModel> {
        let (model, info) = self.chat_model(model, transport::http_client(self.limits)?)?;
        Ok(RigModel::new(model, info))
    }

    fn chat_model(
        &self,
        model: &str,
        http: impl HttpClientExt + 'static,
    ) -> Result<(DynModel<Completion>, ModelInfo)> {
        let info = match ModelRef::parse(model)? {
            third_party @ ModelRef::ThirdParty(_) => third_party.info(),
            ModelRef::WorkersAi(_) => {
                return Err(Error::invalid_input(format!(
                    "AI Gateway names Workers AI models `workers-ai/{model}`"
                )));
            }
        };
        let client = connect(self.config.clone(), &self.headers, http);
        Ok((client.chat(model).into(), info))
    }
}

impl fmt::Debug for AiGateway {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AiGateway")
            .field("base_url", &self.config.base_url)
            .finish_non_exhaustive()
    }
}

/// Builds an [`AiGateway`]. Made by [`AiGateway::builder`].
#[derive(Debug, Clone)]
pub struct AiGatewayBuilder {
    account: AccountId,
    gateway: GatewayId,
    provider_key: Option<ApiToken>,
    gateway_token: Option<ApiToken>,
    options: GatewayOptions,
    limits: HttpLimits,
}

impl AiGatewayBuilder {
    /// The upstream provider's API key, sent as `Authorization: Bearer …`. Leave it out when
    /// the gateway holds the key (BYOK) or bills through Unified Billing.
    #[must_use]
    pub fn provider_key(mut self, key: ApiToken) -> Self {
        self.provider_key = Some(key);
        self
    }

    /// The token of an authenticated gateway, sent as `cf-aig-authorization: Bearer …`.
    #[must_use]
    pub fn gateway_token(mut self, token: ApiToken) -> Self {
        self.gateway_token = Some(token);
        self
    }

    /// How AI Gateway caches responses.
    #[must_use]
    pub fn cache(mut self, cache: CachePolicy) -> Self {
        self.options.cache = cache;
        self
    }

    /// Adds a `cf-aig-metadata` entry to every request's log. A repeated key keeps its last
    /// value.
    #[must_use]
    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        self.options.set_metadata(key.into(), value.into());
        self
    }

    /// Limits on every HTTP call of the models built from it. Default:
    /// [`HttpLimits::default()`], a unary call taking at most 10 minutes and reading at
    /// most 64 MiB; see [`transport`].
    #[must_use]
    pub fn http_limits(mut self, limits: HttpLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The configured endpoint.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) for a cache TTL under
    /// one second, more than [`MAX_METADATA_ENTRIES`] metadata entries, or more than
    /// [`MAX_METADATA_BYTES`] of metadata.
    pub fn build(self) -> Result<AiGateway> {
        let mut headers = self.options.headers()?;
        if let Some(token) = &self.gateway_token {
            let mut value = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
                // `InvalidHeaderValue` never quotes the value, so the token stays out.
                .map_err(|err| Error::invalid_input("invalid AI Gateway token").with_source(err))?;
            value.set_sensitive(true);
            headers.insert(0, ("cf-aig-authorization", value));
        }
        let key = self
            .provider_key
            .as_ref()
            .map(ApiToken::expose)
            .unwrap_or_default();
        let config = OpenAIConfig::with_key(&AI_GATEWAY_DIALECT, key).with_base_url(format!(
            "{GATEWAY_BASE}/{}/{}/compat",
            self.account, self.gateway
        ));
        Ok(AiGateway {
            config,
            headers,
            limits: self.limits,
        })
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use krusta_core::connector::{
        EmbeddingModel, FinishReason, ModelEvent, ModelProvider, ModelRequest, ModelResponse,
        ModelSettings,
    };
    use krusta_core::id::{ToolCallId, ToolName};
    use krusta_core::message::{ContentPart, Message};
    use krusta_core::run::Usage;
    use krusta_core::tool::ToolSpec;
    use rig_core::completion::CompletionRequest;
    use rig_core::http_client::{Bytes, StatusCode};
    use rig_core::message::AssistantContent;
    use rig_core::test_utils::{
        CapturedHttpRequest, MockHttpResponse, RecordingHttpClient, SequencedHttpClient,
    };
    use serde_json::{Value, json};

    use super::*;

    const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
    const WORKERS_MODEL: &str = "@cf/meta/llama-3.3-70b-instruct-fp8-fast";

    const CHAT_REPLY: &str = r#"{
        "id": "chatcmpl-1",
        "object": "chat.completion",
        "created": 1700000000,
        "model": "@cf/meta/llama-3.3-70b-instruct-fp8-fast",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "pong"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6}
    }"#;

    const EMBEDDING_REPLY: &str = r#"{
        "object": "list",
        "data": [
            {"object": "embedding", "index": 0, "embedding": [0.5, -0.25, 0.125]},
            {"object": "embedding", "index": 1, "embedding": [0.0, 1.0, -1.0]}
        ],
        "model": "@cf/baai/bge-base-en-v1.5"
    }"#;

    fn account() -> AccountId {
        AccountId::try_from(ACCOUNT).unwrap()
    }

    fn token(value: &str) -> ApiToken {
        ApiToken::try_from(value).unwrap()
    }

    fn gateway() -> GatewayId {
        GatewayId::try_from("my-gateway").unwrap()
    }

    fn header<'a>(request: &'a CapturedHttpRequest, name: &str) -> Option<&'a str> {
        request.headers.get(name).and_then(|v| v.to_str().ok())
    }

    fn body(request: &CapturedHttpRequest) -> Value {
        serde_json::from_slice(&request.body).unwrap()
    }

    fn only_request(http: &RecordingHttpClient) -> CapturedHttpRequest {
        let mut requests = http.requests();
        assert_eq!(requests.len(), 1);
        requests.remove(0)
    }

    async fn chat_once(model: DynModel<Completion>) -> rig_core::completion::CompletionResponse {
        model
            .call(CompletionRequest::new("ping"))
            .await
            .expect("the reply decodes")
    }

    fn text(response: &rig_core::completion::CompletionResponse) -> Vec<AssistantContent> {
        response
            .choice
            .iter()
            .map(AssistantContent::canonical)
            .collect()
    }

    #[test]
    fn account_ids_are_32_hex_digits() {
        assert_eq!(account().as_str(), ACCOUNT);
        assert!(AccountId::try_from(ACCOUNT.to_uppercase()).is_ok());
        assert!(ACCOUNT.parse::<AccountId>().is_ok());
        for bad in [
            "",
            "0123",
            &format!("{ACCOUNT}0"),
            "g123456789abcdef0123456789abcdef",
        ] {
            let err = AccountId::try_from(bad).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput, "{bad}");
        }
    }

    #[test]
    fn gateway_ids_are_short_url_safe_names() {
        assert_eq!(gateway().as_str(), "my-gateway");
        assert!(GatewayId::try_from("default_2").is_ok());
        assert!(GatewayId::try_from("a".repeat(64)).is_ok());
        for bad in [
            String::new(),
            "a".repeat(65),
            "a/b".into(),
            "a b".into(),
            "é".into(),
        ] {
            assert!(GatewayId::try_from(bad.as_str()).is_err(), "{bad}");
        }
    }

    #[test]
    fn tokens_are_validated_and_never_shown() {
        let secret = token("s3cr3t-value");
        assert_eq!(format!("{secret:?}"), "ApiToken(<redacted>)");
        for bad in ["", "has space", "new\nline", "naïve"] {
            let err = ApiToken::try_from(bad).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
            assert!(!err.to_string().contains(bad) || bad.is_empty());
        }
        assert_eq!(token(" s3cr3t-value\n"), secret);
    }

    #[test]
    fn debug_output_never_contains_secrets() {
        let workers = WorkersAi::new(account(), token("cf-api-secret"));
        let gateway = AiGateway::builder(account(), gateway())
            .provider_key(token("provider-secret"))
            .gateway_token(token("gateway-secret"))
            .build()
            .unwrap();
        let builder = AiGateway::builder(account(), self::gateway())
            .provider_key(token("provider-secret"))
            .gateway_token(token("gateway-secret"));
        let printed = format!("{workers:?} {gateway:?} {builder:?}");
        for secret in ["cf-api-secret", "provider-secret", "gateway-secret"] {
            assert!(!printed.contains(secret), "{printed}");
        }
        let model = workers.chat(WORKERS_MODEL).unwrap();
        assert!(!format!("{model:?}").contains("cf-api-secret"));
    }

    #[test]
    fn model_ids_pick_the_provider_name() {
        let workers = WorkersAi::new(account(), token("t"));
        let (_, info) = workers
            .chat_model(WORKERS_MODEL, RecordingHttpClient::default())
            .unwrap();
        assert_eq!(info.provider, WORKERS_AI_PROVIDER);
        assert_eq!(info.model, WORKERS_MODEL);
        let (_, info) = workers
            .chat_model("openai/gpt-5.5", RecordingHttpClient::default())
            .unwrap();
        assert_eq!(info.provider, AI_GATEWAY_PROVIDER);
        assert_eq!(info.model, "openai/gpt-5.5");
        for bad in ["", "gpt-5", "/gpt", "openai/", "a b/c"] {
            let err = workers.chat(bad).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput, "{bad}");
        }
    }

    #[tokio::test]
    async fn workers_ai_chat_posts_to_the_account_endpoint_with_the_api_token() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let workers = WorkersAi::new(account(), token("cf-token"));
        let (model, _) = workers.chat_model(WORKERS_MODEL, http.clone()).unwrap();

        let response = chat_once(model).await;

        assert_eq!(text(&response), vec![AssistantContent::text("pong")]);
        assert_eq!(response.usage.input_tokens, Some(5));
        assert_eq!(response.usage.output_tokens, Some(1));
        let request = only_request(&http);
        assert_eq!(
            request.uri,
            format!(
                "https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/ai/v1/chat/completions"
            )
        );
        assert_eq!(header(&request, "authorization"), Some("Bearer cf-token"));
        assert!(
            request
                .headers
                .keys()
                .all(|name| !name.as_str().starts_with("cf-aig-"))
        );
        let body = body(&request);
        assert_eq!(body["model"], WORKERS_MODEL);
        assert_eq!(
            body["messages"],
            json!([{"role": "user", "content": "ping"}])
        );
    }

    #[tokio::test]
    async fn workers_ai_sends_gateway_options_as_cf_aig_headers() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let workers = WorkersAi::builder(account(), token("cf-token"))
            .gateway(gateway())
            .cache(CachePolicy::Ttl(Duration::from_millis(3_600_500)))
            .metadata("team", "search")
            .metadata("user", 42)
            .metadata("test", true)
            .metadata("team", "ads")
            .build()
            .unwrap();
        let (model, info) = workers.chat_model("openai/gpt-5.5", http.clone()).unwrap();
        assert_eq!(info.provider, AI_GATEWAY_PROVIDER);

        chat_once(model).await;

        let request = only_request(&http);
        assert_eq!(header(&request, "authorization"), Some("Bearer cf-token"));
        assert_eq!(header(&request, "cf-aig-gateway-id"), Some("my-gateway"));
        assert_eq!(header(&request, "cf-aig-cache-ttl"), Some("3600"));
        assert_eq!(header(&request, "cf-aig-skip-cache"), None);
        let metadata: Value =
            serde_json::from_str(header(&request, "cf-aig-metadata").unwrap()).unwrap();
        assert_eq!(metadata, json!({"team": "ads", "user": 42, "test": true}));
        assert_eq!(body(&request)["model"], "openai/gpt-5.5");
    }

    #[tokio::test]
    async fn workers_ai_embeddings_post_inputs_and_read_vectors() {
        let http = RecordingHttpClient::new(EMBEDDING_REPLY);
        let workers = WorkersAi::builder(account(), token("cf-token"))
            .gateway(gateway())
            .cache(CachePolicy::Skip)
            .build()
            .unwrap();
        let (model, info) = workers
            .embedding_model("@cf/baai/bge-base-en-v1.5", 3, http.clone())
            .unwrap();
        assert_eq!(info.provider, WORKERS_AI_PROVIDER);

        let response = model
            .call(vec!["first".to_owned(), "second".to_owned()])
            .await
            .expect("the reply decodes");

        let vectors: Vec<(&str, &[f64])> = response
            .embeddings
            .iter()
            .map(|e| (e.document.as_str(), e.vec.as_slice()))
            .collect();
        assert_eq!(
            vectors,
            vec![
                ("first", [0.5, -0.25, 0.125].as_slice()),
                ("second", [0.0, 1.0, -1.0].as_slice()),
            ]
        );
        let request = only_request(&http);
        assert_eq!(
            request.uri,
            format!("https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/ai/v1/embeddings")
        );
        assert_eq!(header(&request, "authorization"), Some("Bearer cf-token"));
        assert_eq!(header(&request, "cf-aig-gateway-id"), Some("my-gateway"));
        assert_eq!(header(&request, "cf-aig-skip-cache"), Some("true"));
        let body = body(&request);
        assert_eq!(body["model"], "@cf/baai/bge-base-en-v1.5");
        assert_eq!(body["input"], json!(["first", "second"]));
        assert!(body.get("dimensions").is_none());
    }

    #[test]
    fn embeddings_need_a_width() {
        let workers = WorkersAi::new(account(), token("t"));
        let err = workers
            .embedding("@cf/baai/bge-base-en-v1.5", 0)
            .unwrap_err();
        assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
        assert!(workers.embedding("@cf/baai/bge-base-en-v1.5", 768).is_ok());
    }

    #[tokio::test]
    async fn ai_gateway_chat_posts_to_compat_with_provider_key_and_gateway_token() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let gateway = AiGateway::builder(account(), gateway())
            .provider_key(token("sk-provider"))
            .gateway_token(token("cf-aig-token"))
            .cache(CachePolicy::Skip)
            .metadata("run", "r-1")
            .build()
            .unwrap();
        let (model, info) = gateway
            .chat_model("anthropic/claude-sonnet-4-5", http.clone())
            .unwrap();
        assert_eq!(info.provider, AI_GATEWAY_PROVIDER);
        assert_eq!(info.model, "anthropic/claude-sonnet-4-5");

        let response = chat_once(model).await;

        assert_eq!(text(&response), vec![AssistantContent::text("pong")]);
        let request = only_request(&http);
        assert_eq!(
            request.uri,
            format!(
                "https://gateway.ai.cloudflare.com/v1/{ACCOUNT}/my-gateway/compat/chat/completions"
            )
        );
        assert_eq!(
            header(&request, "authorization"),
            Some("Bearer sk-provider")
        );
        assert_eq!(
            header(&request, "cf-aig-authorization"),
            Some("Bearer cf-aig-token")
        );
        assert!(request.headers["cf-aig-authorization"].is_sensitive());
        assert_eq!(header(&request, "cf-aig-skip-cache"), Some("true"));
        assert_eq!(
            header(&request, "cf-aig-metadata"),
            Some(r#"{"run":"r-1"}"#)
        );
        assert_eq!(header(&request, "cf-aig-gateway-id"), None);
        let body = body(&request);
        assert_eq!(body["model"], "anthropic/claude-sonnet-4-5");
        assert_eq!(
            body["messages"],
            json!([{"role": "user", "content": "ping"}])
        );
    }

    #[tokio::test]
    async fn ai_gateway_with_stored_keys_sends_no_authorization() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let gateway = AiGateway::builder(account(), gateway())
            .gateway_token(token("cf-aig-token"))
            .build()
            .unwrap();
        let (model, _) = gateway
            .chat_model(
                "workers-ai/@cf/meta/llama-3.3-70b-instruct-fp8-fast",
                http.clone(),
            )
            .unwrap();

        chat_once(model).await;

        let request = only_request(&http);
        assert_eq!(header(&request, "authorization"), None);
        assert_eq!(
            header(&request, "cf-aig-authorization"),
            Some("Bearer cf-aig-token")
        );
    }

    #[test]
    fn ai_gateway_wants_provider_prefixed_models() {
        let gateway = AiGateway::builder(account(), gateway()).build().unwrap();
        for bad in [WORKERS_MODEL, "gpt-5", ""] {
            let err = gateway.chat(bad).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput, "{bad}");
        }
        assert!(gateway.chat("openai/gpt-5-mini").is_ok());
    }

    #[test]
    fn invalid_gateway_options_fail_the_build() {
        let zero_ttl = WorkersAi::builder(account(), token("t"))
            .cache(CachePolicy::Ttl(Duration::from_millis(999)))
            .build();
        assert!(zero_ttl.is_err());

        let too_many = (0..=MAX_METADATA_ENTRIES)
            .fold(AiGateway::builder(account(), gateway()), |b, i| {
                b.metadata(format!("k{i}"), i64::try_from(i).unwrap())
            })
            .build();
        assert_eq!(
            too_many.unwrap_err().code(),
            krusta_core::ErrorCode::InvalidInput
        );

        let too_big = AiGateway::builder(account(), gateway())
            .metadata("blob", "x".repeat(MAX_METADATA_BYTES))
            .build();
        assert!(too_big.is_err());

        let at_limit = (0..MAX_METADATA_ENTRIES)
            .fold(AiGateway::builder(account(), gateway()), |b, i| {
                b.metadata(format!("k{i}"), "v")
            })
            .build();
        assert!(at_limit.is_ok());
    }

    // --- Krusta-level: `ModelProvider` / `EmbeddingModel`, as `chat` / `embedding` wrap them ---

    /// `WorkersAi::chat` / `AiGateway::chat` on a fake transport.
    fn rig_model((model, info): (DynModel<Completion>, ModelInfo)) -> RigModel {
        RigModel::new(model, info)
    }

    fn weather_request() -> ModelRequest {
        ModelRequest {
            system: Some("Be terse.".into()),
            messages: vec![Message::user("Weather in Recife?")],
            tools: vec![ToolSpec::new(
                ToolName::from_static("get_weather"),
                "Current weather in a city.",
                json!({
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"]
                }),
            )],
            output_schema: None,
            settings: ModelSettings {
                temperature: None,
                max_output_tokens: Some(64),
                stop: vec![],
            },
        }
    }

    fn weather_call(id: &str) -> ContentPart {
        ContentPart::ToolCall {
            call_id: ToolCallId::try_from(id).unwrap(),
            name: ToolName::from_static("get_weather"),
            arguments: json!({"city": "Recife"}),
        }
    }

    fn tool_call_reply(model: &str) -> MockHttpResponse {
        let reply = json!({
            "id": "chatcmpl-2", "object": "chat.completion", "created": 1, "model": model,
            "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": "Checking.",
                "tool_calls": [{"id": "call_7", "type": "function",
                                "function": {"name": "get_weather", "arguments": "{\"city\":\"Recife\"}"}}]
            }}],
            "usage": {"prompt_tokens": 9, "completion_tokens": 4, "total_tokens": 13}
        });
        MockHttpResponse::success_typed(Bytes::from(reply.to_string()), "application/json")
    }

    fn tool_call_stream(model: &str) -> MockHttpResponse {
        let chunk = |delta: Value, finish: Option<&str>| {
            json!({"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": model,
                   "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
        };
        let events = [
            chunk(json!({"role": "assistant", "content": "Look"}), None),
            chunk(json!({"content": "ing."}), None),
            chunk(
                json!({"tool_calls": [{"index": 0, "id": "call_8", "type": "function",
                                         "function": {"name": "get_weather", "arguments": "{\"ci"}}]}),
                None,
            ),
            chunk(
                json!({"tool_calls": [{"index": 0, "function": {"arguments": "ty\":\"Recife\"}"}}]}),
                None,
            ),
            chunk(json!({}), Some("tool_calls")),
            json!({"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": model,
                   "choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 6, "total_tokens": 15}}),
        ];
        let mut sse: String = events.iter().fold(String::new(), |mut sse, event| {
            sse.push_str("data: ");
            sse.push_str(&event.to_string());
            sse.push_str("\n\n");
            sse
        });
        sse.push_str("data: [DONE]\n\n");
        MockHttpResponse::success_typed(Bytes::from(sse), "text/event-stream")
    }

    fn streamed_events() -> Vec<ModelEvent> {
        vec![
            ModelEvent::TextDelta {
                text: "Look".into(),
            },
            ModelEvent::TextDelta {
                text: "ing.".into(),
            },
            ModelEvent::ToolCall {
                call_id: ToolCallId::try_from("call_8").unwrap(),
                name: ToolName::from_static("get_weather"),
                arguments: json!({"city": "Recife"}),
            },
            ModelEvent::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: Usage {
                    input_tokens: 9,
                    output_tokens: 6,
                },
            },
        ]
    }

    fn only_sequenced(http: &SequencedHttpClient) -> CapturedHttpRequest {
        let mut requests = http.requests();
        assert_eq!(requests.len(), 1);
        requests.remove(0)
    }

    fn assert_chat_body(sent: &Value, model: &str, stream: bool) {
        assert_eq!(sent["model"], model);
        assert_eq!(sent["stream"].as_bool().unwrap_or(false), stream, "{sent}");
        assert_eq!(sent["messages"][0]["role"], "system", "{sent}");
        assert_eq!(sent["messages"][1]["role"], "user");
        assert_eq!(sent["tools"][0]["function"]["name"], "get_weather");
        assert_eq!(
            sent["tools"][0]["function"]["parameters"]["required"],
            json!(["city"])
        );
    }

    fn assert_generated(response: &ModelResponse) {
        assert_eq!(
            response.message.content,
            vec![ContentPart::text("Checking."), weather_call("call_7")]
        );
        assert_eq!(response.finish_reason, FinishReason::ToolCalls);
        assert_eq!(
            response.usage,
            Usage {
                input_tokens: 9,
                output_tokens: 4
            }
        );
    }

    async fn collect(model: &RigModel) -> Vec<ModelEvent> {
        model
            .stream(&weather_request())
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await
    }

    #[tokio::test]
    async fn workers_ai_generate_returns_krusta_text_tool_call_finish_and_usage() {
        let http = SequencedHttpClient::new([tool_call_reply(WORKERS_MODEL)]);
        let model = rig_model(
            WorkersAi::new(account(), token("cf-token"))
                .chat_model(WORKERS_MODEL, http.clone())
                .unwrap(),
        );
        assert_eq!(model.info().provider, WORKERS_AI_PROVIDER);
        assert_eq!(model.info().model, WORKERS_MODEL);

        let response = model.generate(&weather_request()).await.unwrap();

        assert_generated(&response);
        let request = only_sequenced(&http);
        assert_eq!(
            request.uri,
            format!(
                "https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/ai/v1/chat/completions"
            )
        );
        assert_eq!(header(&request, "authorization"), Some("Bearer cf-token"));
        assert_chat_body(&body(&request), WORKERS_MODEL, false);
    }

    #[tokio::test]
    async fn workers_ai_stream_yields_text_whole_tool_call_and_finish() {
        let http = SequencedHttpClient::new([tool_call_stream(WORKERS_MODEL)]);
        let model = rig_model(
            WorkersAi::builder(account(), token("cf-token"))
                .gateway(gateway())
                .build()
                .unwrap()
                .chat_model(WORKERS_MODEL, http.clone())
                .unwrap(),
        );

        assert_eq!(collect(&model).await, streamed_events());
        let request = only_sequenced(&http);
        assert_eq!(header(&request, "authorization"), Some("Bearer cf-token"));
        assert_eq!(header(&request, "cf-aig-gateway-id"), Some("my-gateway"));
        assert_chat_body(&body(&request), WORKERS_MODEL, true);
    }

    #[tokio::test]
    async fn ai_gateway_generate_and_stream_through_compat() {
        const MODEL: &str = "anthropic/claude-sonnet-4-5";
        let gateway = AiGateway::builder(account(), gateway())
            .provider_key(token("sk-provider"))
            .gateway_token(token("cf-aig-token"))
            .build()
            .unwrap();
        let url = format!(
            "https://gateway.ai.cloudflare.com/v1/{ACCOUNT}/my-gateway/compat/chat/completions"
        );

        let http = SequencedHttpClient::new([tool_call_reply(MODEL)]);
        let model = rig_model(gateway.chat_model(MODEL, http.clone()).unwrap());
        assert_eq!(model.info().provider, AI_GATEWAY_PROVIDER);
        assert_generated(&model.generate(&weather_request()).await.unwrap());
        let request = only_sequenced(&http);
        assert_eq!(request.uri, url);
        assert_eq!(
            header(&request, "authorization"),
            Some("Bearer sk-provider")
        );
        assert_eq!(
            header(&request, "cf-aig-authorization"),
            Some("Bearer cf-aig-token")
        );
        assert_chat_body(&body(&request), MODEL, false);

        let http = SequencedHttpClient::new([tool_call_stream(MODEL)]);
        let model = rig_model(gateway.chat_model(MODEL, http.clone()).unwrap());
        assert_eq!(collect(&model).await, streamed_events());
        let request = only_sequenced(&http);
        assert_eq!(request.uri, url);
        assert_chat_body(&body(&request), MODEL, true);
    }

    #[tokio::test]
    async fn chat_errors_map_to_krusta_codes() {
        let http = RecordingHttpClient::with_error(
            StatusCode::UNAUTHORIZED,
            r#"{"errors":[{"message":"Authentication error"}]}"#,
        );
        let error = rig_model(
            WorkersAi::new(account(), token("cf-token"))
                .chat_model(WORKERS_MODEL, http)
                .unwrap(),
        )
        .generate(&weather_request())
        .await
        .unwrap_err();
        assert_eq!(
            error.code(),
            krusta_core::ErrorCode::Unauthorized,
            "{error}"
        );
        assert!(!error.to_string().contains("cf-token"));
    }

    #[tokio::test]
    async fn workers_ai_embed_returns_f32_vectors_in_order() {
        let http = RecordingHttpClient::new(EMBEDDING_REPLY);
        let (model, info) = WorkersAi::new(account(), token("cf-token"))
            .embedding_model("@cf/baai/bge-base-en-v1.5", 3, http.clone())
            .unwrap();
        // As `WorkersAi::embedding` wraps it.
        let model = RigEmbedding::new(model, info, 3);
        assert_eq!(model.info().provider, WORKERS_AI_PROVIDER);
        assert_eq!(model.dimensions(), 3);

        let vectors = model
            .embed(&["first".to_owned(), "second".to_owned()])
            .await
            .unwrap();

        assert_eq!(
            vectors,
            vec![vec![0.5_f32, -0.25, 0.125], vec![0.0, 1.0, -1.0]]
        );
        let request = only_request(&http);
        assert_eq!(
            request.uri,
            format!("https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/ai/v1/embeddings")
        );
        assert_eq!(header(&request, "authorization"), Some("Bearer cf-token"));
        assert_eq!(body(&request)["input"], json!(["first", "second"]));
    }

    #[tokio::test]
    async fn workers_ai_embed_refuses_vectors_of_the_wrong_width() {
        let http = RecordingHttpClient::new(EMBEDDING_REPLY);
        let (model, info) = WorkersAi::new(account(), token("cf-token"))
            .embedding_model("@cf/baai/bge-base-en-v1.5", 768, http)
            .unwrap();
        let error = RigEmbedding::new(model, info, 768)
            .embed(&["first".to_owned(), "second".to_owned()])
            .await
            .unwrap_err();
        assert_eq!(error.code(), krusta_core::ErrorCode::Backend, "{error}");
    }

    #[test]
    fn non_ascii_metadata_is_sent_as_utf8_json() {
        let headers = {
            let mut options = GatewayOptions::default();
            options.set_metadata("name".into(), "Zoë\n".into());
            options.headers().unwrap()
        };
        let (name, value) = &headers[0];
        assert_eq!(*name, "cf-aig-metadata");
        assert_eq!(value.as_bytes(), "{\"name\":\"Zoë\\n\"}".as_bytes());
    }

    #[test]
    fn http_limits_default_and_can_be_set() {
        let limits = HttpLimits::new(
            std::time::Duration::from_secs(5),
            std::num::NonZeroUsize::MIN,
        )
        .unwrap();
        assert_eq!(
            WorkersAi::new(account(), token("t")).limits,
            HttpLimits::default()
        );
        let workers = WorkersAi::builder(account(), token("t"))
            .http_limits(limits)
            .build()
            .unwrap();
        assert_eq!(workers.limits, limits);
        let ai_gateway = AiGateway::builder(account(), gateway())
            .http_limits(limits)
            .build()
            .unwrap();
        assert_eq!(ai_gateway.limits, limits);
        let default = AiGateway::builder(account(), gateway()).build().unwrap();
        assert_eq!(default.limits, HttpLimits::default());
    }
}
