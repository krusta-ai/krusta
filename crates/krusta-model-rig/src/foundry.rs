//! Microsoft Foundry (formerly Azure AI Foundry) models through the OpenAI-compatible
//! **v1** API, authenticated with an API key or Microsoft Entra ID.
//!
//! ```no_run
//! use krusta_model_rig::foundry::{ApiKey, DeploymentName, Foundry, FoundryAuth, FoundryEndpoint};
//!
//! # fn run() -> krusta_core::Result<()> {
//! let endpoint = FoundryEndpoint::try_from("https://my-resource.openai.azure.com")?;
//! let key = ApiKey::try_from(std::env::var("AZURE_OPENAI_API_KEY").unwrap_or_default())?;
//! let foundry = Foundry::new(endpoint, FoundryAuth::api_key(key));
//! let chat = foundry.chat(&DeploymentName::try_from("gpt-4.1-nano")?)?;
//! let embedder = foundry.embedding(&DeploymentName::try_from("text-embedding-3-small")?, 1536)?;
//! # let _ = (chat, embedder);
//! # Ok(())
//! # }
//! ```
//!
//! # Endpoint shape (checked December 2026)
//!
//! - Base URL: `https://<resource>.openai.azure.com/openai/v1/` or
//!   `https://<resource>.services.ai.azure.com/openai/v1/`; both are accepted by the
//!   service. Requests go to `<base>/chat/completions` and `<base>/embeddings`, with
//!   the **deployment name** in the body's `model` field (no deployment in the URL).
//! - `api-version` is no longer required with the v1 GA API, so none is sent.
//!   (Microsoft Learn, "Azure OpenAI in Microsoft Foundry Models v1 API":
//!   <https://learn.microsoft.com/azure/foundry/openai/api-version-lifecycle>.)
//! - API key: sent as the `api-key` header, Azure's documented key header.
//! - Entra ID: `Authorization: Bearer <token>` for the scope
//!   `https://ai.azure.com/.default` ([`FOUNDRY_SCOPE`]), the scope the current
//!   Foundry docs use (<https://learn.microsoft.com/azure/foundry/foundry-models/how-to/configure-entra-id>).
//!   Older Azure OpenAI resources use `https://cognitiveservices.azure.com/.default`:
//!   set it with [`EntraId::with_scope`].
//!
//! Completions use the Chat Completions route, which every Foundry model serves
//! (OpenAI and partner models alike); the Responses API serves OpenAI models only.
//!
//! # Reasoning deployments
//!
//! OpenAI's reasoning models (the o-series, GPT-5 and later) refuse `max_tokens` and
//! take `max_completion_tokens` instead. Rig picks the field from the `model` string,
//! which on Foundry is a deployment name: a deployment called `o4-mini` is recognized,
//! one called `prod-reasoner` is not. Say so with [`Foundry::chat_with`] and
//! [`DeploymentKind::Reasoning`]:
//!
//! ```no_run
//! use krusta_model_rig::foundry::{
//!     ApiKey, DeploymentKind, DeploymentName, Foundry, FoundryAuth, FoundryEndpoint,
//! };
//!
//! # fn run() -> krusta_core::Result<()> {
//! let foundry = Foundry::new(
//!     FoundryEndpoint::try_from("https://my-resource.openai.azure.com")?,
//!     FoundryAuth::api_key(ApiKey::try_from("<key>")?),
//! );
//! let deployment = DeploymentName::try_from("prod-reasoner")?;
//! let chat = foundry.chat_with(&deployment, DeploymentKind::Reasoning)?;
//! # let _ = chat;
//! # Ok(())
//! # }
//! ```
//!
//! The legacy Azure AI Inference endpoint (`https://<resource>.services.ai.azure.com/models`)
//! is not supported: Microsoft recommends migrating from it to the v1 API.
//!
//! # Telemetry
//!
//! [`ModelInfo::provider`] is `azure.ai.openai`, the OpenTelemetry `gen_ai.provider.name`
//! well-known value for "Azure OpenAI". The other Azure value, `azure.ai.inference`,
//! names the Azure AI Inference API, which this module does not call.
//!
//! # Entra ID tokens
//!
//! Tokens expire (about an hour). Every request asks a [`TokenCredential`] for a token
//! (through a per-client cache that refreshes it five minutes before it expires), so a
//! long-lived model never sends a stale token. Krusta does not depend on
//! `azure_identity`; plug it in by implementing [`TokenCredential`]:
//!
//! ```ignore
//! // Cargo.toml: azure_identity, azure_core (versions as of late 2026; check their docs).
//! use std::sync::Arc;
//! use std::time::SystemTime;
//! use krusta_core::{Error, Result, async_trait};
//! use krusta_model_rig::foundry::{AccessToken, EntraId, Foundry, FoundryAuth, FoundryEndpoint, TokenCredential};
//!
//! struct AzureIdentity(Arc<dyn azure_core::credentials::TokenCredential>);
//!
//! #[async_trait]
//! impl TokenCredential for AzureIdentity {
//!     async fn token(&self, scope: &str) -> Result<AccessToken> {
//!         let token = self.0.get_token(&[scope], None).await.map_err(Error::backend)?;
//!         Ok(AccessToken::new(token.token.secret(), SystemTime::from(token.expires_on)))
//!     }
//! }
//!
//! let credential = azure_identity::DeveloperToolsCredential::new(None)?;
//! let auth = FoundryAuth::EntraId(EntraId::new(Arc::new(AzureIdentity(credential))));
//! let foundry = Foundry::new(FoundryEndpoint::try_from("https://my-resource.openai.azure.com")?, auth);
//! ```

use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use krusta_core::connector::ModelInfo;
use krusta_core::{Error, Result, async_trait};
use rig_core::DynModel;
use rig_core::catalog::{ModelFacts, ModelSpec, ReasoningSupport};
use rig_core::http_client::{
    self, DynHttpClient, Exchange, HeaderMap, HeaderValue, HttpMiddleware,
};
use rig_core::operation::{Completion, Embedding};
use rig_core::providers::openai::OpenAIConfig;
use rig_core::providers::openai::wire::{Auth, OPENAI};
use rig_core::providers::registry::ProviderId;
use rig_core::wasm_compat::WasmBoxedFuture;

use crate::providers::header_secret;
use crate::transport::{self, HttpLimits};
use crate::{RigEmbedding, RigModel};

/// OpenTelemetry `gen_ai.provider.name` reported for Foundry models.
pub const PROVIDER_NAME: &str = "azure.ai.openai";

/// The Entra ID scope Foundry's current docs request tokens for.
pub const FOUNDRY_SCOPE: &str = "https://ai.azure.com/.default";

/// How long before its expiry a cached token is replaced.
const REFRESH_MARGIN: Duration = Duration::from_mins(5);

/// The v1 API path every Foundry base URL ends with.
const V1_PATH: &str = "/openai/v1";

/// A Foundry resource's v1 base URL, such as `https://my-resource.openai.azure.com/openai/v1`.
///
/// Built with `TryFrom`/`FromStr` from either the resource root
/// (`https://my-resource.openai.azure.com`, `/openai/v1` is appended) or a URL that
/// already ends with `/openai/v1`. Only `https` is accepted; query strings and
/// fragments are refused.
///
/// ```
/// use krusta_model_rig::foundry::FoundryEndpoint;
///
/// let endpoint = FoundryEndpoint::try_from("https://my-resource.services.ai.azure.com/")?;
/// assert_eq!(endpoint.as_str(), "https://my-resource.services.ai.azure.com/openai/v1");
/// assert!(FoundryEndpoint::try_from("http://my-resource.openai.azure.com").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FoundryEndpoint(String);

impl FoundryEndpoint {
    /// The normalized base URL, ending with `/openai/v1` and no trailing slash.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FoundryEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<&str> for FoundryEndpoint {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        let value = value.trim();
        let invalid =
            |why: &str| Error::invalid_input(format!("invalid Foundry endpoint `{value}`: {why}"));
        let rest = value
            .strip_prefix("https://")
            .ok_or_else(|| invalid("it must start with `https://`"))?;
        if rest.contains(['?', '#']) || rest.chars().any(char::is_whitespace) {
            return Err(invalid(
                "it must not contain a query, a fragment or whitespace",
            ));
        }
        let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let host_ok = !host.is_empty()
            && host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':'));
        if !host_ok {
            return Err(invalid("the host is missing or malformed"));
        }
        let path = path.trim_end_matches('/');
        let path = if path.is_empty() {
            V1_PATH
        } else if path.ends_with(V1_PATH) {
            path
        } else {
            return Err(invalid(
                "the path must be empty or end with `/openai/v1` (the legacy `/models` inference API is not supported)",
            ));
        };
        Ok(Self(format!("https://{host}{path}")))
    }
}

impl TryFrom<String> for FoundryEndpoint {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::try_from(value.as_str())
    }
}

impl FromStr for FoundryEndpoint {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::try_from(s)
    }
}

/// The name of a model deployment on a Foundry resource, sent as the request's `model`.
///
/// Built with `TryFrom`/`FromStr`, which trim surrounding whitespace and refuse an empty
/// name or one containing `/`, `?` or `#`. Checked once here, so [`Foundry::chat`] and
/// [`Foundry::embedding`] never re-check it.
///
/// ```
/// use krusta_model_rig::foundry::DeploymentName;
///
/// let deployment = DeploymentName::try_from(" gpt-4.1-nano ")?;
/// assert_eq!(deployment.as_str(), "gpt-4.1-nano");
/// assert!(DeploymentName::try_from("").is_err());
/// assert!("a/b".parse::<DeploymentName>().is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeploymentName(String);

impl DeploymentName {
    /// The deployment name, trimmed.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DeploymentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<&str> for DeploymentName {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        let value = value.trim();
        if value.is_empty() || value.contains(['/', '?', '#']) || value.contains(char::is_control) {
            return Err(Error::invalid_input(format!(
                "invalid Foundry deployment name {value:?}: it must be non-empty and contain no `/`, `?`, `#` or control characters"
            )));
        }
        Ok(Self(value.to_owned()))
    }
}

impl TryFrom<String> for DeploymentName {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::try_from(value.as_str())
    }
}

impl FromStr for DeploymentName {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::try_from(s)
    }
}

/// How requests to Foundry authenticate. A closed set.
#[derive(Debug, Clone)]
pub enum FoundryAuth {
    /// A resource key, sent as the `api-key` header.
    ApiKey(ApiKey),
    /// Microsoft Entra ID, sent as `Authorization: Bearer <token>` with a token fetched
    /// (and cached until near expiry) per request.
    EntraId(EntraId),
}

impl FoundryAuth {
    /// [`FoundryAuth::ApiKey`] with `key`.
    ///
    /// ```
    /// use krusta_model_rig::foundry::{ApiKey, FoundryAuth};
    ///
    /// let auth = FoundryAuth::api_key(ApiKey::try_from("<key>")?);
    /// assert!(matches!(auth, FoundryAuth::ApiKey(_)));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn api_key(key: ApiKey) -> Self {
        Self::ApiKey(key)
    }

    /// [`FoundryAuth::EntraId`] with `credential` at the default [`FOUNDRY_SCOPE`].
    pub fn entra_id(credential: Arc<dyn TokenCredential>) -> Self {
        Self::EntraId(EntraId::new(credential))
    }
}

/// A Foundry resource key, sent as the `api-key` header.
///
/// Built with `TryFrom`, with the rules of [`ApiToken`](crate::cloudflare::ApiToken):
/// surrounding whitespace (such as the newline of a file or environment variable) is
/// trimmed, and the rest must be non-empty printable ASCII without spaces. It is never
/// shown: `Debug` prints `ApiKey(<redacted>)`, there is no `Display`, and errors never
/// include it.
///
/// ```
/// use krusta_model_rig::foundry::ApiKey;
///
/// let key = ApiKey::try_from("secret-key\n")?;
/// assert_eq!(format!("{key:?}"), "ApiKey(<redacted>)");
/// assert!(ApiKey::try_from("  ").is_err());
/// assert!(ApiKey::try_from("has space".to_owned()).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct ApiKey(String);

impl TryFrom<&str> for ApiKey {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl TryFrom<String> for ApiKey {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        header_secret("a Foundry API key", value).map(Self)
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(<redacted>)")
    }
}

/// Entra ID authentication: where tokens come from and which scope they are for.
#[derive(Clone)]
pub struct EntraId {
    credential: Arc<dyn TokenCredential>,
    scope: String,
}

impl EntraId {
    /// Tokens from `credential` for [`FOUNDRY_SCOPE`].
    pub fn new(credential: Arc<dyn TokenCredential>) -> Self {
        Self {
            credential,
            scope: FOUNDRY_SCOPE.to_owned(),
        }
    }

    /// Request tokens for `scope` instead, such as
    /// `https://cognitiveservices.azure.com/.default` for older Azure OpenAI resources.
    #[must_use]
    pub fn with_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = scope.into();
        self
    }

    /// The scope tokens are requested for.
    pub fn scope(&self) -> &str {
        &self.scope
    }
}

impl fmt::Debug for EntraId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EntraId")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

/// An Entra ID access token. `Debug` never shows the secret.
#[derive(Clone, PartialEq, Eq)]
pub struct AccessToken {
    secret: String,
    expires_at: SystemTime,
}

impl AccessToken {
    /// A token valid until `expires_at`.
    pub fn new(secret: impl Into<String>, expires_at: SystemTime) -> Self {
        Self {
            secret: secret.into(),
            expires_at,
        }
    }

    /// The bearer token itself. Do not log it.
    pub fn secret(&self) -> &str {
        &self.secret
    }

    /// When the token stops being valid.
    pub fn expires_at(&self) -> SystemTime {
        self.expires_at
    }

    /// Whether the token is still good at `now`, with the refresh margin to spare.
    fn is_fresh(&self, now: SystemTime) -> bool {
        now.checked_add(REFRESH_MARGIN)
            .is_some_and(|deadline| self.expires_at > deadline)
    }
}

impl fmt::Debug for AccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccessToken")
            .field("secret", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// A source of Entra ID tokens, such as an `azure_identity` credential behind an adapter
/// (see the [module docs](self)).
///
/// Called before a request whenever the cached token is missing or within five minutes
/// of expiry. Implementations may cache too; they must not block.
#[async_trait]
pub trait TokenCredential: Send + Sync {
    /// A token for `scope` (for example [`FOUNDRY_SCOPE`]).
    async fn token(&self, scope: &str) -> Result<AccessToken>;
}

/// A fixed token, for scripts and tests: every call returns the same [`AccessToken`],
/// so requests fail with an authentication error once it expires.
///
/// ```
/// use std::sync::Arc;
/// use std::time::{Duration, SystemTime};
/// use krusta_model_rig::foundry::{AccessToken, FoundryAuth, StaticToken};
///
/// let token = AccessToken::new("<token>", SystemTime::now() + Duration::from_secs(3600));
/// let auth = FoundryAuth::entra_id(Arc::new(StaticToken::new(token)));
/// assert!(!format!("{auth:?}").contains("<token>"));
/// ```
#[derive(Debug, Clone)]
pub struct StaticToken(AccessToken);

impl StaticToken {
    /// Always answers `token`.
    pub fn new(token: AccessToken) -> Self {
        Self(token)
    }
}

#[async_trait]
impl TokenCredential for StaticToken {
    async fn token(&self, _scope: &str) -> Result<AccessToken> {
        Ok(self.0.clone())
    }
}

/// What a chat deployment serves, as far as the request body is concerned. A closed set.
///
/// ```
/// use krusta_model_rig::foundry::DeploymentKind;
///
/// assert_eq!(DeploymentKind::default(), DeploymentKind::ByName);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum DeploymentKind {
    /// Rig judges by the deployment name, as it judges an OpenAI model id: a name such as
    /// `o4-mini` or `gpt-5-mini` is a reasoning model, any other name is not.
    #[default]
    ByName,
    /// An OpenAI reasoning model (o-series, GPT-5 and later), whatever the deployment is
    /// called: the output cap is sent as `max_completion_tokens`, and stop sequences
    /// (which these models refuse) fail with `unsupported` before anything is sent.
    Reasoning,
}

/// Microsoft Foundry models on one resource: build completion and embedding models by
/// deployment name. Cheap to clone; clones share the Entra ID token cache.
#[derive(Clone)]
pub struct Foundry {
    endpoint: FoundryEndpoint,
    auth: Credentials,
    /// A test's transport, used as is; `None` uses Rig's shared reqwest client bounded by
    /// `limits`.
    http: Option<DynHttpClient>,
    /// Bounds every call on Rig's shared client.
    limits: HttpLimits,
}

/// [`FoundryAuth`] as the client uses it: the Entra ID cache is shared by every model.
#[derive(Clone)]
enum Credentials {
    ApiKey(ApiKey),
    EntraId(Arc<TokenCache>),
}

impl Foundry {
    /// Models on `endpoint`, authenticated with `auth`.
    pub fn new(endpoint: FoundryEndpoint, auth: FoundryAuth) -> Self {
        let auth = match auth {
            FoundryAuth::ApiKey(key) => Credentials::ApiKey(key),
            FoundryAuth::EntraId(entra) => Credentials::EntraId(Arc::new(TokenCache::new(entra))),
        };
        Self {
            endpoint,
            auth,
            http: None,
            limits: HttpLimits::default(),
        }
    }

    /// These models with `limits` on every HTTP call. Default: [`HttpLimits::default()`], a
    /// unary call taking at most 10 minutes and reading at most 64 MiB; see
    /// [`transport`].
    #[must_use]
    pub fn with_http_limits(mut self, limits: HttpLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The resource's v1 base URL.
    pub fn endpoint(&self) -> &FoundryEndpoint {
        &self.endpoint
    }

    /// The chat model served by `deployment` (Chat Completions route), judged a
    /// reasoning model or not by its name ([`DeploymentKind::ByName`]).
    pub fn chat(&self, deployment: &DeploymentName) -> Result<RigModel> {
        self.chat_with(deployment, DeploymentKind::ByName)
    }

    /// The chat model served by `deployment`, of the given `kind`. Use
    /// [`DeploymentKind::Reasoning`] for a reasoning model whose deployment name does
    /// not say so.
    pub fn chat_with(&self, deployment: &DeploymentName, kind: DeploymentKind) -> Result<RigModel> {
        let deployment = deployment.as_str();
        Ok(RigModel::new(
            self.chat_model(deployment, kind)?,
            model_info(deployment),
        ))
    }

    /// The embedding model served by `deployment`, returning vectors of `dimensions`.
    /// `dimensions` is also sent to the service, which shortens vectors for models that
    /// support it (`text-embedding-3-*`).
    pub fn embedding(
        &self,
        deployment: &DeploymentName,
        dimensions: usize,
    ) -> Result<RigEmbedding> {
        if dimensions == 0 {
            return Err(Error::invalid_input(
                "embedding dimensions must be positive",
            ));
        }
        let deployment = deployment.as_str();
        Ok(RigEmbedding::new(
            self.embedding_model(deployment, dimensions)?,
            model_info(deployment),
            dimensions,
        ))
    }

    fn chat_model(&self, deployment: &str, kind: DeploymentKind) -> Result<DynModel<Completion>> {
        let mut model = self.client()?.chat(deployment);
        match kind {
            DeploymentKind::ByName => {}
            DeploymentKind::Reasoning => {
                model.wire = model.wire.with_facts(reasoning_facts(deployment)?);
            }
        }
        Ok(model.into())
    }

    fn embedding_model(&self, deployment: &str, dimensions: usize) -> Result<DynModel<Embedding>> {
        Ok(self
            .client()?
            .embedding(deployment, Some(dimensions))
            .into())
    }

    /// An OpenAI-shaped Rig client on the v1 base URL with this resource's credential.
    fn client(&self) -> Result<rig_core::providers::openai::OpenAI> {
        let http = match &self.http {
            Some(http) => http.clone(),
            None => transport::http_client(self.limits)?,
        };
        let base = self.endpoint.as_str();
        Ok(match &self.auth {
            Credentials::ApiKey(ApiKey(key)) => OpenAIConfig::with_key(&OPENAI, key.as_str())
                .with_base_url(base)
                .with_auth(Auth::ApiKeyHeader)
                .connect(http),
            // Rig sends no credential (empty optional bearer); the middleware adds a
            // fresh token to every request.
            Credentials::EntraId(cache) => OpenAIConfig::with_key(&OPENAI, "")
                .with_base_url(base)
                .with_auth(Auth::OptionalBearer)
                .connect(http.with_middleware(EntraMiddleware(Arc::clone(cache)))),
        })
    }

    #[cfg(test)]
    fn with_http(mut self, http: impl http_client::HttpClientExt + 'static) -> Self {
        self.http = Some(DynHttpClient::new(http));
        self
    }
}

impl fmt::Debug for Foundry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let auth = match &self.auth {
            Credentials::ApiKey(_) => "api_key",
            Credentials::EntraId(_) => "entra_id",
        };
        f.debug_struct("Foundry")
            .field("endpoint", &self.endpoint)
            .field("auth", &auth)
            .finish_non_exhaustive()
    }
}

/// Rig's model facts for an OpenAI reasoning model served as `deployment`.
///
/// Rig reads them to spell the output cap (`max_completion_tokens`) and to refuse stop
/// sequences. Images stay allowed, as Rig allows them for an unknown deployment name;
/// reasoning controls are left unknown, so Rig refuses none.
fn reasoning_facts(deployment: &str) -> Result<ModelFacts> {
    let openai = ProviderId::catalog(OPENAI.name)
        .ok_or_else(|| Error::unsupported("rig-core no longer lists the OpenAI provider"))?;
    let mut spec = ModelSpec::new(openai, deployment)
        .with_reasoning(ReasoningSupport::Unknown { default: None })
        .with_tools(true);
    spec.input.image = true;
    Ok(ModelFacts::new(spec))
}

fn model_info(deployment: &str) -> ModelInfo {
    ModelInfo {
        provider: PROVIDER_NAME.to_owned(),
        model: deployment.to_owned(),
    }
}

/// The last token from a credential, reused until it nears expiry.
struct TokenCache {
    entra: EntraId,
    cached: Mutex<Option<AccessToken>>,
}

impl TokenCache {
    fn new(entra: EntraId) -> Self {
        Self {
            entra,
            cached: Mutex::new(None),
        }
    }

    /// A token fresh at `now`: the cached one, or a new one from the credential.
    ///
    /// The lock is not held across the fetch, so concurrent requests on an expired
    /// cache may each fetch once; the last one wins.
    async fn token(&self, now: SystemTime) -> Result<AccessToken> {
        if let Ok(cached) = self.cached.lock()
            && let Some(token) = cached.as_ref()
            && token.is_fresh(now)
        {
            return Ok(token.clone());
        }
        let token = self.entra.credential.token(&self.entra.scope).await?;
        if let Ok(mut cached) = self.cached.lock() {
            *cached = Some(token.clone());
        }
        Ok(token)
    }
}

/// Puts `Authorization: Bearer <token>` on every request, from the shared cache.
struct EntraMiddleware(Arc<TokenCache>);

impl HttpMiddleware for EntraMiddleware {
    fn before_request_headers<'a>(
        &'a self,
        _exchange: Exchange<'a>,
        headers: &'a mut HeaderMap,
    ) -> WasmBoxedFuture<'a, http_client::Result<()>> {
        Box::pin(async move {
            let token = self.0.token(SystemTime::now()).await.map_err(|error| {
                if error.is_retryable() {
                    http_client::Error::transient(error)
                } else {
                    http_client::Error::permanent(error)
                }
            })?;
            // Neither the message nor `InvalidHeaderValue` (the source) echoes the token.
            let mut value =
                HeaderValue::from_str(&format!("Bearer {}", token.secret())).map_err(|err| {
                    http_client::Error::permanent(
                        Error::invalid_input("the Entra ID token is not a valid HTTP header value")
                            .with_source(err),
                    )
                })?;
            value.set_sensitive(true);
            headers.insert("authorization", value);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::StreamExt;
    use krusta_core::ErrorCode;
    use krusta_core::connector::{
        EmbeddingModel, FinishReason, ModelEvent, ModelProvider, ModelRequest, ModelSettings,
    };
    use krusta_core::id::{ToolCallId, ToolName};
    use krusta_core::message::{ContentPart, Message, Role};
    use krusta_core::run::Usage;
    use krusta_core::tool::ToolSpec;
    use rig_core::completion::CompletionRequest;
    use rig_core::http_client::{Bytes, StatusCode};
    use rig_core::test_utils::{
        CapturedHttpRequest, MockHttpResponse, RecordingHttpClient, SequencedHttpClient,
    };
    use serde_json::{Value, json};

    use super::*;

    const CHAT_REPLY: &str = r#"{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"gpt-4.1-nano","choices":[{"index":0,"message":{"role":"assistant","content":"pong"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":1,"total_tokens":6}}"#;
    const EMBED_REPLY: &str = r#"{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.5,0.25,0.125]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":2,"total_tokens":2}}"#;

    fn endpoint() -> FoundryEndpoint {
        FoundryEndpoint::try_from("https://res.openai.azure.com").unwrap()
    }

    fn key(value: &str) -> ApiKey {
        ApiKey::try_from(value).unwrap()
    }

    fn deployment(value: &str) -> DeploymentName {
        DeploymentName::try_from(value).unwrap()
    }

    /// Hands out `tok-1`, `tok-2`, ... each valid for `ttl`.
    struct Counting {
        calls: AtomicUsize,
        ttl: Duration,
        scopes: Mutex<Vec<String>>,
    }

    impl Counting {
        fn new(ttl: Duration) -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                ttl,
                scopes: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl TokenCredential for Counting {
        async fn token(&self, scope: &str) -> Result<AccessToken> {
            self.scopes.lock().unwrap().push(scope.to_owned());
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(AccessToken::new(
                format!("tok-{n}"),
                SystemTime::now() + self.ttl,
            ))
        }
    }

    struct Failing;

    #[async_trait]
    impl TokenCredential for Failing {
        async fn token(&self, _scope: &str) -> Result<AccessToken> {
            Err(Error::unauthorized("no login"))
        }
    }

    fn body(http: &RecordingHttpClient, index: usize) -> Value {
        serde_json::from_slice(&http.requests()[index].body).unwrap()
    }

    fn header(http: &RecordingHttpClient, index: usize, name: &str) -> Option<String> {
        http.requests()[index]
            .headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    }

    #[test]
    fn endpoint_normalizes_both_hosts_and_paths() {
        for (input, expected) in [
            (
                "https://res.openai.azure.com",
                "https://res.openai.azure.com/openai/v1",
            ),
            (
                "https://res.openai.azure.com/",
                "https://res.openai.azure.com/openai/v1",
            ),
            (
                "https://res.openai.azure.com/openai/v1/",
                "https://res.openai.azure.com/openai/v1",
            ),
            (
                " https://res.services.ai.azure.com/openai/v1 ",
                "https://res.services.ai.azure.com/openai/v1",
            ),
            (
                "https://res.services.ai.azure.com/api/projects/p/openai/v1",
                "https://res.services.ai.azure.com/api/projects/p/openai/v1",
            ),
        ] {
            assert_eq!(
                FoundryEndpoint::try_from(input).unwrap().as_str(),
                expected,
                "{input}"
            );
        }
        assert_eq!(
            "https://res.openai.azure.com"
                .parse::<FoundryEndpoint>()
                .unwrap(),
            endpoint()
        );
    }

    #[test]
    fn endpoint_refuses_bad_urls() {
        for input in [
            "",
            "res.openai.azure.com",
            "http://res.openai.azure.com",
            "https://",
            "https:///openai/v1",
            "https://res.services.ai.azure.com/models",
            "https://res.openai.azure.com/openai/v1?api-version=1",
            "https://res.openai.azure.com/#x",
            "https://bad host/",
            "https://user@res.openai.azure.com",
        ] {
            let error = FoundryEndpoint::try_from(input).unwrap_err();
            assert_eq!(error.code(), ErrorCode::InvalidInput, "{input}");
        }
    }

    #[test]
    fn model_info_uses_the_azure_openai_semconv_value() {
        let foundry = Foundry::new(endpoint(), FoundryAuth::api_key(key("k")));
        let model = foundry.chat(&deployment("my-gpt")).unwrap();
        assert_eq!(model_info("my-gpt").provider, "azure.ai.openai");
        assert!(format!("{model:?}").contains("azure.ai.openai"));
        assert!(format!("{model:?}").contains("my-gpt"));
    }

    #[test]
    fn invalid_deployments_and_dimensions_are_refused() {
        for bad in ["", "  ", "a/b", "a?b", "a#b", "a\nb", "a\u{1b}[31mb"] {
            assert_eq!(
                DeploymentName::try_from(bad).unwrap_err().code(),
                ErrorCode::InvalidInput,
                "{bad:?}"
            );
            assert!(bad.parse::<DeploymentName>().is_err());
        }
        assert_eq!(deployment(" my-gpt\n").as_str(), "my-gpt");
        assert_eq!(deployment("my-gpt").to_string(), "my-gpt");

        let foundry = Foundry::new(endpoint(), FoundryAuth::api_key(key("k")));
        assert_eq!(
            foundry.embedding(&deployment("e"), 0).unwrap_err().code(),
            ErrorCode::InvalidInput
        );
    }

    #[test]
    fn api_keys_are_trimmed_and_invalid_ones_refused_without_echoing() {
        assert_eq!(key(" sk-1\n"), key("sk-1"));
        for bad in ["", " \t", "sk secret", "sk-naïve", "sk-\u{7f}"] {
            let error = ApiKey::try_from(bad).unwrap_err();
            assert_eq!(error.code(), ErrorCode::InvalidInput, "{bad:?}");
            assert!(bad.trim().is_empty() || !error.to_string().contains(bad.trim()));
            assert!(ApiKey::try_from(bad.to_owned()).is_err());
        }
    }

    #[tokio::test]
    async fn trimmed_api_key_is_sent_as_is() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let foundry =
            Foundry::new(endpoint(), FoundryAuth::api_key(key("  sk-1\n"))).with_http(http.clone());
        foundry
            .chat_model("gpt-4.1-nano", DeploymentKind::ByName)
            .unwrap()
            .call(CompletionRequest::new("ping"))
            .await
            .unwrap();
        assert_eq!(header(&http, 0, "api-key").as_deref(), Some("sk-1"));
    }

    #[test]
    fn debug_never_shows_secrets() {
        let keyed = Foundry::new(endpoint(), FoundryAuth::api_key(key("sk-secret")));
        let token = AccessToken::new("tok-secret", SystemTime::now());
        let entra = FoundryAuth::entra_id(Arc::new(StaticToken::new(token.clone())));
        for text in [
            format!("{keyed:?}"),
            format!("{:?}", FoundryAuth::api_key(key("sk-secret"))),
            format!("{:?}", key("sk-secret")),
            format!("{token:?}"),
            format!("{entra:?}"),
            format!("{:?}", Foundry::new(endpoint(), entra.clone())),
            format!("{:?}", keyed.chat(&deployment("d")).unwrap()),
        ] {
            assert!(
                !text.contains("sk-secret") && !text.contains("tok-secret"),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn api_key_chat_sends_v1_url_api_key_header_and_body() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let foundry =
            Foundry::new(endpoint(), FoundryAuth::api_key(key("sk-1"))).with_http(http.clone());
        let response = foundry
            .chat_model("gpt-4.1-nano", DeploymentKind::ByName)
            .unwrap()
            .call(CompletionRequest::new("ping"))
            .await
            .unwrap();

        let request = &http.requests()[0];
        assert_eq!(
            request.uri,
            "https://res.openai.azure.com/openai/v1/chat/completions"
        );
        assert_eq!(header(&http, 0, "api-key").as_deref(), Some("sk-1"));
        assert_eq!(header(&http, 0, "authorization"), None);
        let sent = body(&http, 0);
        assert_eq!(sent["model"], "gpt-4.1-nano");
        assert_eq!(sent["messages"][0]["role"], "user");
        assert_eq!(sent["messages"][0]["content"], "ping");

        assert_eq!(response.text(), "pong");
        assert_eq!(response.usage.input_tokens, Some(5));
        assert_eq!(response.usage.output_tokens, Some(1));
    }

    #[tokio::test]
    async fn api_key_embedding_sends_model_dimensions_and_maps_vectors() {
        let http = RecordingHttpClient::new(EMBED_REPLY);
        let foundry =
            Foundry::new(endpoint(), FoundryAuth::api_key(key("sk-1"))).with_http(http.clone());
        let response = foundry
            .embedding_model("text-embedding-3-small", 3)
            .unwrap()
            .call(vec!["hello".to_owned()])
            .await
            .unwrap();

        assert_eq!(
            http.requests()[0].uri,
            "https://res.openai.azure.com/openai/v1/embeddings"
        );
        assert_eq!(header(&http, 0, "api-key").as_deref(), Some("sk-1"));
        let sent = body(&http, 0);
        assert_eq!(sent["model"], "text-embedding-3-small");
        assert_eq!(sent["input"], json!(["hello"]));
        assert_eq!(sent["dimensions"], 3);
        assert_eq!(response.embeddings[0].vec, vec![0.5, 0.25, 0.125]);
    }

    #[tokio::test]
    async fn entra_sends_bearer_and_reuses_a_fresh_token() {
        let credential = Counting::new(Duration::from_secs(3600));
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let foundry = Foundry::new(endpoint(), FoundryAuth::entra_id(credential.clone()))
            .with_http(http.clone());
        // Two models from one client share the cache.
        for _ in 0..2 {
            foundry
                .chat_model("gpt-4.1-nano", DeploymentKind::ByName)
                .unwrap()
                .call(CompletionRequest::new("ping"))
                .await
                .unwrap();
        }
        assert_eq!(credential.calls.load(Ordering::SeqCst), 1);
        for index in 0..2 {
            assert_eq!(
                header(&http, index, "authorization").as_deref(),
                Some("Bearer tok-1")
            );
            assert_eq!(header(&http, index, "api-key"), None);
            assert!(http.requests()[index].headers["authorization"].is_sensitive());
        }
        assert_eq!(
            *credential.scopes.lock().unwrap(),
            vec![FOUNDRY_SCOPE.to_owned()]
        );
    }

    #[tokio::test]
    async fn entra_refreshes_a_token_near_expiry_per_request() {
        // Valid for 4 minutes: inside the 5-minute margin, so every request refreshes.
        let credential = Counting::new(Duration::from_mins(4));
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let auth = FoundryAuth::EntraId(
            EntraId::new(credential.clone())
                .with_scope("https://cognitiveservices.azure.com/.default"),
        );
        let model = Foundry::new(endpoint(), auth)
            .with_http(http.clone())
            .chat_model("gpt-4.1-nano", DeploymentKind::ByName)
            .unwrap();
        for _ in 0..2 {
            model.call(CompletionRequest::new("ping")).await.unwrap();
        }
        assert_eq!(credential.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            header(&http, 0, "authorization").as_deref(),
            Some("Bearer tok-1")
        );
        assert_eq!(
            header(&http, 1, "authorization").as_deref(),
            Some("Bearer tok-2")
        );
        assert_eq!(
            credential.scopes.lock().unwrap()[0],
            "https://cognitiveservices.azure.com/.default"
        );
    }

    #[tokio::test]
    async fn entra_embedding_carries_the_bearer_token() {
        let credential = Counting::new(Duration::from_secs(3600));
        let http = RecordingHttpClient::new(EMBED_REPLY);
        Foundry::new(endpoint(), FoundryAuth::entra_id(credential))
            .with_http(http.clone())
            .embedding_model("text-embedding-3-small", 3)
            .unwrap()
            .call(vec!["hello".to_owned()])
            .await
            .unwrap();
        assert_eq!(
            header(&http, 0, "authorization").as_deref(),
            Some("Bearer tok-1")
        );
    }

    #[tokio::test]
    async fn a_failing_credential_sends_nothing() {
        let http = RecordingHttpClient::new(CHAT_REPLY);
        let result = Foundry::new(endpoint(), FoundryAuth::entra_id(Arc::new(Failing)))
            .with_http(http.clone())
            .chat_model("gpt-4.1-nano", DeploymentKind::ByName)
            .unwrap()
            .call(CompletionRequest::new("ping"))
            .await;
        let error = crate::convert::from_provider_error(result.unwrap_err());
        assert_eq!(error.code(), ErrorCode::Unauthorized);
        assert_eq!(error.message(), "no login");
        assert_eq!(http.requests().len(), 0);

        // The same through the public `ModelProvider`, streaming or not.
        let model = Foundry::new(endpoint(), FoundryAuth::entra_id(Arc::new(Failing)))
            .with_http(http.clone())
            .chat(&deployment("gpt-4.1-nano"))
            .unwrap();
        let error = model.generate(&weather_request()).await.unwrap_err();
        assert_eq!(error.code(), ErrorCode::Unauthorized);
        let error = match model.stream(&weather_request()).await {
            Err(error) => error,
            Ok(stream) => stream
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .find_map(std::result::Result::err)
                .unwrap(),
        };
        assert_eq!(error.code(), ErrorCode::Unauthorized);
        assert_eq!(http.requests().len(), 0);
    }

    #[tokio::test]
    async fn cache_refreshes_only_after_the_margin() {
        let now = SystemTime::now();
        let cache = TokenCache::new(EntraId::new(Counting::new(Duration::from_secs(3600))));
        let first = cache.token(now).await.unwrap();
        assert_eq!(
            cache.token(now + Duration::from_mins(50)).await.unwrap(),
            first
        );
        let later = cache.token(now + Duration::from_mins(56)).await.unwrap();
        assert_eq!(later.secret(), "tok-2");
    }

    // --- Krusta-level: `ModelProvider` / `EmbeddingModel` through the public constructors ---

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
                temperature: Some(0.5),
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

    fn assert_chat_body(sent: &Value, stream: bool) {
        assert_eq!(sent["model"], "gpt-4.1-nano");
        assert_eq!(sent["stream"].as_bool().unwrap_or(false), stream, "{sent}");
        assert_eq!(sent["temperature"], 0.5);
        assert_eq!(sent["messages"][0]["role"], "system");
        assert_eq!(sent["messages"][0]["content"][0]["text"], "Be terse.");
        assert_eq!(sent["messages"][1]["role"], "user");
        assert_eq!(sent["tools"][0]["function"]["name"], "get_weather");
        assert_eq!(
            sent["tools"][0]["function"]["parameters"]["required"],
            json!(["city"])
        );
    }

    fn sequenced(
        foundry_auth: FoundryAuth,
        reply: MockHttpResponse,
    ) -> (SequencedHttpClient, Foundry) {
        let http = SequencedHttpClient::new([reply]);
        let foundry = Foundry::new(endpoint(), foundry_auth).with_http(http.clone());
        (http, foundry)
    }

    fn only_request(http: &SequencedHttpClient) -> CapturedHttpRequest {
        let requests = http.requests();
        assert_eq!(requests.len(), 1);
        requests.into_iter().next().unwrap()
    }

    /// The body `kind` sends to `deployment` for [`weather_request`] (`max_output_tokens: 64`).
    async fn sent_cap(deployment: &str, kind: DeploymentKind) -> Value {
        let (http, foundry) = sequenced(
            FoundryAuth::api_key(key("sk-1")),
            MockHttpResponse::success_typed(Bytes::from(CHAT_REPLY), "application/json"),
        );
        foundry
            .chat_with(&self::deployment(deployment), kind)
            .unwrap()
            .generate(&weather_request())
            .await
            .unwrap();
        serde_json::from_slice(&only_request(&http).body).unwrap()
    }

    #[tokio::test]
    async fn a_reasoning_deployment_sends_max_completion_tokens() {
        let sent = sent_cap("prod-reasoner", DeploymentKind::Reasoning).await;
        assert_eq!(sent["model"], "prod-reasoner");
        assert_eq!(sent["max_completion_tokens"], 64, "{sent}");
        assert!(sent.get("max_tokens").is_none(), "{sent}");
        // Everything else is sent as for any deployment.
        assert_eq!(sent["temperature"], 0.5);
        assert_eq!(sent["tools"][0]["function"]["name"], "get_weather");
    }

    #[tokio::test]
    async fn a_deployment_is_judged_by_its_name_by_default() {
        let sent = sent_cap("prod-reasoner", DeploymentKind::ByName).await;
        assert_eq!(sent["max_tokens"], 64, "{sent}");
        assert!(sent.get("max_completion_tokens").is_none(), "{sent}");
        let sent = sent_cap("o4-mini", DeploymentKind::ByName).await;
        assert_eq!(sent["max_completion_tokens"], 64, "{sent}");
    }

    #[tokio::test]
    async fn a_reasoning_deployment_still_takes_images() {
        let (http, foundry) = sequenced(
            FoundryAuth::api_key(key("sk-1")),
            MockHttpResponse::success_typed(Bytes::from(CHAT_REPLY), "application/json"),
        );
        let mut request = weather_request();
        request.messages = vec![Message::new(
            Role::User,
            vec![
                ContentPart::text("What is this?"),
                ContentPart::Image {
                    media_type: "image/png".into(),
                    source: krusta_core::message::MediaSource::Url {
                        url: "https://example.com/a.png".into(),
                    },
                },
            ],
        )];
        foundry
            .chat_with(&deployment("prod-reasoner"), DeploymentKind::Reasoning)
            .unwrap()
            .generate(&request)
            .await
            .unwrap();
        let sent: Value = serde_json::from_slice(&only_request(&http).body).unwrap();
        let content = &sent["messages"][1]["content"];
        assert_eq!(
            content[1]["image_url"]["url"], "https://example.com/a.png",
            "{sent}"
        );
    }

    #[tokio::test]
    async fn a_reasoning_deployment_refuses_stop_sequences_before_sending() {
        let (http, foundry) = sequenced(
            FoundryAuth::api_key(key("sk-1")),
            MockHttpResponse::success_typed(Bytes::from(CHAT_REPLY), "application/json"),
        );
        let mut request = weather_request();
        request.settings.stop = vec!["END".into()];
        let error = foundry
            .chat_with(&deployment("prod-reasoner"), DeploymentKind::Reasoning)
            .unwrap()
            .generate(&request)
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Unsupported);
        assert_eq!(http.requests().len(), 0);
    }

    #[tokio::test]
    async fn chat_generate_returns_krusta_text_tool_call_finish_and_usage() {
        let reply = json!({
            "id": "chatcmpl-2", "object": "chat.completion", "created": 1, "model": "gpt-4.1-nano",
            "choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": "Checking.",
                "tool_calls": [{"id": "call_7", "type": "function",
                                "function": {"name": "get_weather", "arguments": "{\"city\":\"Recife\"}"}}]
            }}],
            "usage": {"prompt_tokens": 9, "completion_tokens": 4, "total_tokens": 13}
        });
        let (http, foundry) = sequenced(
            FoundryAuth::api_key(key("sk-1")),
            MockHttpResponse::success_typed(Bytes::from(reply.to_string()), "application/json"),
        );
        let model = foundry.chat(&deployment("gpt-4.1-nano")).unwrap();
        assert_eq!(model.info(), model_info("gpt-4.1-nano"));

        let response = model.generate(&weather_request()).await.unwrap();

        let sent = only_request(&http);
        assert_eq!(
            sent.uri,
            "https://res.openai.azure.com/openai/v1/chat/completions"
        );
        assert_eq!(sent.headers["api-key"], "sk-1");
        assert_chat_body(&serde_json::from_slice(&sent.body).unwrap(), false);
        assert_eq!(response.message.role, Role::Assistant);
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

    #[tokio::test]
    async fn chat_stream_yields_text_whole_tool_call_and_finish() {
        let chunk = |delta: Value, finish: Option<&str>| {
            json!({"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": "gpt-4.1-nano",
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
            json!({"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": "gpt-4.1-nano",
                   "choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 6, "total_tokens": 15}}),
        ];
        let mut sse: String = events.iter().fold(String::new(), |mut sse, event| {
            sse.push_str("data: ");
            sse.push_str(&event.to_string());
            sse.push_str("\n\n");
            sse
        });
        sse.push_str("data: [DONE]\n\n");
        let credential = Counting::new(Duration::from_secs(3600));
        let (http, foundry) = sequenced(
            FoundryAuth::entra_id(credential),
            MockHttpResponse::success_typed(Bytes::from(sse), "text/event-stream"),
        );

        let events: Vec<ModelEvent> = foundry
            .chat(&deployment("gpt-4.1-nano"))
            .unwrap()
            .stream(&weather_request())
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await;

        let sent = only_request(&http);
        assert_eq!(
            sent.uri,
            "https://res.openai.azure.com/openai/v1/chat/completions"
        );
        assert_eq!(sent.headers["authorization"], "Bearer tok-1");
        assert_chat_body(&serde_json::from_slice(&sent.body).unwrap(), true);
        assert_eq!(
            events,
            vec![
                ModelEvent::TextDelta {
                    text: "Look".into()
                },
                ModelEvent::TextDelta {
                    text: "ing.".into()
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
                        output_tokens: 6
                    },
                },
            ]
        );
    }

    #[tokio::test]
    async fn chat_generate_maps_http_errors_to_krusta_codes() {
        let (_, foundry) = sequenced(
            FoundryAuth::api_key(key("sk-1")),
            MockHttpResponse::error(
                StatusCode::TOO_MANY_REQUESTS,
                r#"{"error":{"message":"slow"}}"#,
            ),
        );
        let error = foundry
            .chat(&deployment("gpt-4.1-nano"))
            .unwrap()
            .generate(&weather_request())
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::RateLimited, "{error}");
        assert!(!error.to_string().contains("sk-1"));
    }

    #[tokio::test]
    async fn embedding_embed_sends_inputs_and_returns_f32_vectors() {
        let http = RecordingHttpClient::new(EMBED_REPLY);
        let model = Foundry::new(endpoint(), FoundryAuth::api_key(key("sk-1")))
            .with_http(http.clone())
            .embedding(&deployment("text-embedding-3-small"), 3)
            .unwrap();
        assert_eq!(model.info(), model_info("text-embedding-3-small"));
        assert_eq!(model.dimensions(), 3);

        let vectors = model.embed(&["hello".to_owned()]).await.unwrap();

        assert_eq!(vectors, vec![vec![0.5_f32, 0.25, 0.125]]);
        assert_eq!(http.requests().len(), 1);
        assert_eq!(
            http.requests()[0].uri,
            "https://res.openai.azure.com/openai/v1/embeddings"
        );
        assert_eq!(header(&http, 0, "api-key").as_deref(), Some("sk-1"));
        let sent = body(&http, 0);
        assert_eq!(sent["model"], "text-embedding-3-small");
        assert_eq!(sent["input"], json!(["hello"]));
        assert_eq!(sent["dimensions"], 3);
    }

    #[tokio::test]
    async fn embedding_embed_maps_http_errors_to_krusta_codes() {
        let http = RecordingHttpClient::with_error(
            StatusCode::UNAUTHORIZED,
            r#"{"error":{"message":"no"}}"#,
        );
        let error = Foundry::new(endpoint(), FoundryAuth::api_key(key("sk-1")))
            .with_http(http)
            .embedding(&deployment("text-embedding-3-small"), 3)
            .unwrap()
            .embed(&["hello".to_owned()])
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Unauthorized, "{error}");
    }

    #[tokio::test]
    async fn static_token_returns_its_token() {
        let token = AccessToken::new("t", SystemTime::UNIX_EPOCH);
        let source = StaticToken::new(token.clone());
        assert_eq!(source.token(FOUNDRY_SCOPE).await.unwrap(), token);
        assert_eq!(token.expires_at(), SystemTime::UNIX_EPOCH);
    }

    #[test]
    fn http_limits_default_and_can_be_set() {
        let foundry = Foundry::new(endpoint(), FoundryAuth::api_key(key("k")));
        assert_eq!(foundry.limits, HttpLimits::default());
        let limits = HttpLimits::new(
            std::time::Duration::from_secs(5),
            std::num::NonZeroUsize::MIN,
        )
        .unwrap();
        assert_eq!(foundry.with_http_limits(limits).limits, limits);
    }
}
