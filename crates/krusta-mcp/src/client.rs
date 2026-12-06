//! [`McpClient`]: one connection to one MCP server.

use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use krusta_core::id::ToolName;
use krusta_core::tool::Tool;
use krusta_core::{Error, ErrorCode, Result};
use rmcp::model::Tool as RemoteTool;
use rmcp::service::{ClientInitializeError, RunningService, ServiceError};
use rmcp::transport::DynamicTransportError;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpClientTransportConfig, StreamableHttpError,
};
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use rmcp::{Peer, RoleClient, ServiceExt};
use url::Url;

use crate::config::{
    HttpServer, McpClientBuilder, StdioServer, Transport, ValidConfig, redact_url,
};
use crate::tool::{McpTool, Shared};

type Service = RunningService<RoleClient, ()>;

/// A server tool that was left out of [`McpClient::tools`] because of its model-facing
/// name. See [Tool names](McpClient#tool-names).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SkippedTool {
    /// The tool's name on the server.
    pub name: String,
    /// Why it was skipped.
    pub reason: SkipReason,
}

/// Why a server tool was left out of [`McpClient::tools`].
///
/// `Display` gives a lowercase sentence for logs, such as
/// ``duplicate tool name `files_read` ``.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum SkipReason {
    /// The model-facing name (`<prefix>_<server name>`) is not a valid [`ToolName`]: the
    /// server name holds characters outside `A-Z a-z 0-9 _ -`, or the whole name is longer
    /// than 64 characters. Holds the [`InvalidInput`](ErrorCode::InvalidInput) error that
    /// [`ToolName::try_from`] returned, shared so that the reason stays cheap to clone.
    InvalidName(Arc<Error>),
    /// An earlier tool of the same listing already has this model-facing name. The first
    /// one is kept.
    DuplicateName(ToolName),
}

impl fmt::Display for SkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName(err) => f.write_str(err.message()),
            Self::DuplicateName(name) => write!(f, "duplicate tool name `{name}`"),
        }
    }
}

/// The tools of a server, as last listed.
struct ToolSet {
    tools: Vec<Arc<dyn Tool>>,
    skipped: Vec<SkippedTool>,
}

/// A connection to one MCP server whose tools are exposed as [`Tool`]s.
///
/// # Tool names
///
/// The model sees `<prefix>_<server tool name>`; the prefix defaults to the client name
/// ([`McpClientBuilder::prefix`], [`McpClientBuilder::no_prefix`]). A model-facing name
/// must be a valid [`ToolName`](krusta_core::id::ToolName): 1 to 64 characters among
/// `A-Z a-z 0-9 _ -`. MCP allows more (dots, slashes, longer names), so a server tool
/// whose name does not fit is **skipped, not fatal**: one odd tool should not make the
/// whole server unusable. Skipped tools (and later duplicates of a name) are listed by
/// [`skipped_tools`](Self::skipped_tools); a caller that wants to be strict can fail when
/// that list is not empty.
///
/// # Calls
///
/// See the [crate docs](crate) for how results and errors map to Krusta.
///
/// # Lifetime
///
/// The tool list is cached: it is read on connect and again by [`refresh`](Self::refresh).
/// [`close`](Self::close) ends the session (and stops a stdio child); dropping the client
/// does the same. Tools obtained earlier then fail with
/// [`ErrorCode::Backend`](krusta_core::ErrorCode::Backend).
pub struct McpClient {
    shared: Arc<Shared>,
    prefix: Option<String>,
    service: tokio::sync::Mutex<Option<Service>>,
    tools: RwLock<ToolSet>,
}

impl fmt::Debug for McpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpClient")
            .field("name", &self.shared.server)
            .field("prefix", &self.prefix)
            .field("call_timeout", &self.shared.call_timeout)
            .finish_non_exhaustive()
    }
}

impl McpClient {
    /// Starts configuring a client. `name` identifies the server in error messages and is
    /// the default tool name prefix.
    pub fn builder(name: impl Into<String>) -> McpClientBuilder {
        McpClientBuilder::new(name.into())
    }

    pub(crate) async fn connect(config: ValidConfig) -> Result<Self> {
        let ValidConfig {
            name,
            prefix,
            transport,
            call_timeout,
            connect_timeout,
        } = config;
        let redaction = match &transport {
            Transport::Http(server) => UrlRedaction::of(&server.url),
            Transport::Stdio(_) => None,
        };
        let start = async {
            let service = match transport {
                Transport::Stdio(server) => start_stdio(&name, server).await?,
                Transport::Http(server) => start_http(&name, redaction.as_ref(), server).await?,
            };
            let listed = service.peer().list_all_tools().await.map_err(|err| {
                service_error(
                    &name,
                    redaction.as_ref(),
                    "listing tools",
                    err,
                    ErrorCode::Backend,
                )
            })?;
            Ok::<_, Error>((service, listed))
        };
        let (service, listed) = tokio::time::timeout(connect_timeout, start)
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Timeout,
                    format!("MCP server `{name}` did not connect within {connect_timeout:?}"),
                )
            })??;
        let shared = Arc::new(Shared {
            server: name,
            redaction,
            peer: service.peer().clone(),
            call_timeout,
        });
        let tools = build_tools(&shared, prefix.as_deref(), listed);
        Ok(Self {
            shared,
            prefix,
            service: tokio::sync::Mutex::new(Some(service)),
            tools: RwLock::new(tools),
        })
    }

    /// The server's tools as last listed, ready to give to an agent.
    pub fn tools(&self) -> Vec<Arc<dyn Tool>> {
        self.tools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .tools
            .clone()
    }

    /// Server tools left out of [`tools`](Self::tools) because of their names. See
    /// [Tool names](Self#tool-names).
    pub fn skipped_tools(&self) -> Vec<SkippedTool> {
        self.tools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .skipped
            .clone()
    }

    /// Lists the server's tools again and replaces the cached list. Tools obtained before
    /// keep working as long as the server still has them. Uses the call timeout.
    pub async fn refresh(&self) -> Result<()> {
        let peer: &Peer<RoleClient> = &self.shared.peer;
        let listed = tokio::time::timeout(self.shared.call_timeout, peer.list_all_tools())
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::Timeout,
                    format!(
                        "MCP server `{}` did not list its tools within {:?}",
                        self.shared.server, self.shared.call_timeout
                    ),
                )
            })?
            .map_err(|err| {
                service_error(
                    &self.shared.server,
                    self.shared.redaction.as_ref(),
                    "listing tools",
                    err,
                    ErrorCode::Backend,
                )
            })?;
        let tools = build_tools(&self.shared, self.prefix.as_deref(), listed);
        *self.tools.write().unwrap_or_else(PoisonError::into_inner) = tools;
        Ok(())
    }

    /// Ends the session and, for stdio, stops the child process. Idempotent.
    pub async fn close(&self) -> Result<()> {
        let Some(mut service) = self.service.lock().await.take() else {
            return Ok(());
        };
        service.close().await.map_err(|err| {
            build_error(
                ErrorCode::Backend,
                format!("closing MCP server `{}`: {err}", self.shared.server),
                self.shared.redaction.as_ref(),
                err,
            )
        })?;
        Ok(())
    }
}

async fn start_stdio(name: &str, server: StdioServer) -> Result<Service> {
    let mut command = tokio::process::Command::new(&server.program);
    command.args(&server.args).env_clear().kill_on_drop(true);
    for key in &server.env_from_parent {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    for (key, value) in &server.env {
        command.env(key, value.expose());
    }
    if let Some(dir) = &server.cwd {
        command.current_dir(dir);
    }
    // Arguments and environment can hold secrets: only the program is named.
    let transport = TokioChildProcess::new(command).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!(
                "could not start MCP server `{name}` (`{}`): {err}",
                server.program.to_string_lossy()
            ),
        )
        .with_source(err)
    })?;
    ().serve(transport)
        .await
        .map_err(|err| init_error(name, None, err))
}

async fn start_http(
    name: &str,
    redaction: Option<&UrlRedaction>,
    server: HttpServer,
) -> Result<Service> {
    let mut config = StreamableHttpClientTransportConfig::with_uri(server.url);
    if let Some(token) = server.bearer {
        config = config.auth_header(token.expose());
    }
    // rmcp's default client only follows same-origin 307/308 redirects, so the
    // `Authorization` header never reaches another host.
    let transport = StreamableHttpClientTransport::from_config(config);
    ().serve(transport)
        .await
        .map_err(|err| init_error(name, redaction, err))
}

fn init_error(name: &str, redaction: Option<&UrlRedaction>, err: ClientInitializeError) -> Error {
    let rejected = match &err {
        ClientInitializeError::TransportError { error, .. } => credentials_rejected(error),
        _ => false,
    };
    let code = if rejected || err.is_authorization_required() || err.auth_challenge().is_some() {
        ErrorCode::Unauthorized
    } else {
        ErrorCode::Backend
    };
    build_error(
        code,
        format!("MCP server `{name}` handshake failed: {err}"),
        redaction,
        err,
    )
}

/// Maps a request failure. `protocol` is the code for a JSON-RPC error answered by the
/// server (other than invalid params).
pub(crate) fn service_error(
    server: &str,
    redaction: Option<&UrlRedaction>,
    what: &str,
    err: ServiceError,
    protocol: ErrorCode,
) -> Error {
    let code = match &err {
        ServiceError::Timeout { .. } => ErrorCode::Timeout,
        ServiceError::Cancelled { .. } => ErrorCode::Cancelled,
        ServiceError::McpError(data) if data.code == rmcp::model::ErrorCode::INVALID_PARAMS => {
            ErrorCode::InvalidInput
        }
        ServiceError::McpError(_) => protocol,
        ServiceError::TransportSend(error) if credentials_rejected(error) => {
            ErrorCode::Unauthorized
        }
        _ if err.is_authorization_required() || err.auth_challenge().is_some() => {
            ErrorCode::Unauthorized
        }
        _ => ErrorCode::Backend,
    };
    build_error(
        code,
        format!("MCP server `{server}`, {what}: {err}"),
        redaction,
        err,
    )
}

/// Builds the error. When the URL holds secrets, the message is scrubbed and `source` is
/// dropped: transport errors quote the full request URL.
fn build_error<E>(
    code: ErrorCode,
    message: String,
    redaction: Option<&UrlRedaction>,
    source: E,
) -> Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    match redaction {
        Some(redaction) => Error::new(code, redaction.scrub(&message)),
        None => Error::new(code, message).with_source(source),
    }
}

/// Whether the HTTP server rejected the credentials: a 401 or 403, with or without a
/// `WWW-Authenticate` challenge.
///
/// rmcp turns a 401/403 *with* a challenge into `AuthRequired`/`InsufficientScope`, and
/// one *without* into `UnexpectedServerResponse("HTTP 401 Unauthorized: <body>")`; both
/// count. The transport error is only reachable by downcasting, so the client type is
/// taken from `StreamableHttpClientTransport::from_config`, the constructor used by
/// [`start_http`].
fn credentials_rejected(error: &DynamicTransportError) -> bool {
    fn check_for<C: StreamableHttpClient>(
        _constructor: fn(StreamableHttpClientTransportConfig) -> StreamableHttpClientTransport<C>,
        error: &(dyn std::error::Error + 'static),
    ) -> bool {
        let mut current = Some(error);
        while let Some(error) = current {
            if let Some(http) = error.downcast_ref::<StreamableHttpError<C::Error>>() {
                return match http {
                    StreamableHttpError::AuthRequired(_)
                    | StreamableHttpError::InsufficientScope(_) => true,
                    StreamableHttpError::HttpStatus(status) => {
                        matches!(status.status, 401 | 403)
                    }
                    StreamableHttpError::UnexpectedServerResponse(message) => {
                        message.starts_with("HTTP 401 ") || message.starts_with("HTTP 403 ")
                    }
                    _ => false,
                };
            }
            current = error.source();
        }
        false
    }
    check_for(
        StreamableHttpClientTransport::from_config,
        error.error.as_ref(),
    )
}

/// Hides the secrets of the server URL in messages, for URLs that carry a query or
/// fragment (or a user name or password, which validation rejects).
///
/// Transport errors do not always quote the URL as given (reqwest drops the user name
/// and password), so several forms are replaced: the full URL, the URL without user
/// name and password, then the bare `?<query>` and `#<fragment>`.
#[derive(Clone)]
pub(crate) struct UrlRedaction {
    /// `(secret form, shown form)`, longest forms first.
    replacements: Vec<(String, String)>,
}

/// Shows only the redacted forms, never the secret ones.
impl std::fmt::Debug for UrlRedaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.replacements.iter().map(|(_, shown)| shown))
            .finish()
    }
}

impl UrlRedaction {
    /// `None` when `url` holds nothing to hide (or does not parse; it was validated).
    fn of(url: &str) -> Option<Self> {
        let url = Url::parse(url).ok()?;
        let shown = redact_url(&url);
        if shown == url.as_str() {
            return None;
        }
        let mut replacements = vec![(url.as_str().to_owned(), shown)];
        let mut bare = url.clone();
        // Fails only for URLs without a host, which `http(s)` URLs always have.
        let _ = bare.set_username("");
        let _ = bare.set_password(None);
        if bare != url {
            let shown = redact_url(&bare);
            replacements.push((bare.into(), shown));
        }
        if let Some(query) = url.query().filter(|query| !query.is_empty()) {
            replacements.push((format!("?{query}"), "?redacted".to_owned()));
        }
        if let Some(fragment) = url.fragment().filter(|fragment| !fragment.is_empty()) {
            replacements.push((format!("#{fragment}"), "#redacted".to_owned()));
        }
        Some(Self { replacements })
    }

    fn scrub(&self, message: &str) -> String {
        self.replacements
            .iter()
            .fold(message.to_owned(), |message, (secret, shown)| {
                message.replace(secret, shown)
            })
    }
}

/// Turns a tool listing into Krusta tools, skipping names that do not fit.
fn build_tools(shared: &Arc<Shared>, prefix: Option<&str>, listed: Vec<RemoteTool>) -> ToolSet {
    let mut set = ToolSet {
        tools: Vec::with_capacity(listed.len()),
        skipped: Vec::new(),
    };
    let mut seen = std::collections::HashSet::new();
    for remote in listed {
        match McpTool::new(Arc::clone(shared), prefix, remote) {
            Ok(tool) if seen.insert(tool.model_name().clone()) => set.tools.push(Arc::new(tool)),
            Ok(tool) => set.skipped.push(SkippedTool {
                name: tool.remote_name().to_owned(),
                reason: SkipReason::DuplicateName(tool.model_name().clone()),
            }),
            Err((name, err)) => set.skipped.push(SkippedTool {
                name,
                reason: SkipReason::InvalidName(Arc::new(err)),
            }),
        }
    }
    set
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krusta_core::ErrorCode;
    use krusta_core::id::ToolName;

    use super::{SkipReason, UrlRedaction};

    #[test]
    fn skip_reason_display_and_error() {
        let err = ToolName::try_from("srv_bad.name".to_owned()).unwrap_err();
        let reason = SkipReason::InvalidName(Arc::new(err));
        let SkipReason::InvalidName(inner) = &reason else {
            panic!("expected InvalidName");
        };
        assert_eq!(inner.code(), ErrorCode::InvalidInput);
        assert!(
            reason
                .to_string()
                .starts_with(r#"tool name "srv_bad.name" must have"#),
            "{reason}"
        );

        let name = ToolName::try_from("srv_read".to_owned()).unwrap();
        let reason = SkipReason::DuplicateName(name);
        assert_eq!(reason.to_string(), "duplicate tool name `srv_read`");
    }

    #[test]
    fn scrub_hides_every_form_of_the_url_secrets() {
        let redaction =
            UrlRedaction::of("http://alice:pw@example.com:8080/mcp?api_key=k3y#fr4g").unwrap();
        for message in [
            "error sending request for url (http://alice:pw@example.com:8080/mcp?api_key=k3y#fr4g)",
            "error sending request for url (http://example.com:8080/mcp?api_key=k3y#fr4g)",
            "error sending request for url (http://example.com:8080/mcp?api_key=k3y)",
            "redirected to /other?api_key=k3y#fr4g",
        ] {
            let scrubbed = redaction.scrub(message);
            for secret in ["alice", "pw@", "k3y", "fr4g"] {
                assert!(!scrubbed.contains(secret), "{secret} in {scrubbed}");
            }
        }
        assert!(UrlRedaction::of("http://example.com/mcp").is_none());
    }

    #[test]
    fn redaction_debug_shows_no_secret() {
        let redaction =
            UrlRedaction::of("http://alice:pw@example.com:8080/mcp?api_key=k3y#fr4g").unwrap();
        let debug = format!("{redaction:?}");
        for secret in ["alice", "pw@", "k3y", "fr4g"] {
            assert!(!debug.contains(secret), "{secret} in {debug}");
        }
    }
}
