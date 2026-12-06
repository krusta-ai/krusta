//! [`McpClient`]: one connection to one MCP server.

use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use krusta_core::tool::Tool;
use krusta_core::{Error, ErrorCode, Result};
use rmcp::model::Tool as RemoteTool;
use rmcp::service::{ClientInitializeError, RunningService, ServiceError};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use rmcp::{Peer, RoleClient, ServiceExt};

use crate::config::{HttpServer, McpClientBuilder, StdioServer, Transport, ValidConfig};
use crate::tool::{McpTool, Shared};

type Service = RunningService<RoleClient, ()>;

/// A server tool that was left out of [`McpClient::tools`] because its model-facing name
/// is not a valid [`ToolName`](krusta_core::id::ToolName).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SkippedTool {
    /// The tool's name on the server.
    pub name: String,
    /// Why it was skipped.
    pub reason: String,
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
        let start = async {
            let service = match transport {
                Transport::Stdio(server) => start_stdio(&name, server).await?,
                Transport::Http(server) => start_http(&name, server).await?,
            };
            let listed =
                service.peer().list_all_tools().await.map_err(|err| {
                    service_error(&name, "listing tools", err, ErrorCode::Backend)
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
            Error::new(
                ErrorCode::Backend,
                format!("closing MCP server `{}`: {err}", self.shared.server),
            )
            .with_source(err)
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
                server.program
            ),
        )
        .with_source(err)
    })?;
    ().serve(transport)
        .await
        .map_err(|err| init_error(name, err))
}

async fn start_http(name: &str, server: HttpServer) -> Result<Service> {
    let mut config = StreamableHttpClientTransportConfig::with_uri(server.url);
    if let Some(token) = server.bearer {
        config = config.auth_header(token.expose());
    }
    // rmcp's default client only follows same-origin 307/308 redirects, so the
    // `Authorization` header never reaches another host.
    let transport = StreamableHttpClientTransport::from_config(config);
    ().serve(transport)
        .await
        .map_err(|err| init_error(name, err))
}

fn init_error(name: &str, err: ClientInitializeError) -> Error {
    let code = if err.is_authorization_required() || err.auth_challenge().is_some() {
        ErrorCode::Unauthorized
    } else {
        ErrorCode::Backend
    };
    Error::new(code, format!("MCP server `{name}` handshake failed: {err}")).with_source(err)
}

/// Maps a request failure. `protocol` is the code for a JSON-RPC error answered by the
/// server (other than invalid params).
pub(crate) fn service_error(
    server: &str,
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
        _ if err.is_authorization_required() || err.auth_challenge().is_some() => {
            ErrorCode::Unauthorized
        }
        _ => ErrorCode::Backend,
    };
    Error::new(code, format!("MCP server `{server}`, {what}: {err}")).with_source(err)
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
                reason: format!("duplicate tool name `{}`", tool.model_name()),
            }),
            Err((name, err)) => set.skipped.push(SkippedTool {
                name,
                reason: err.message().to_owned(),
            }),
        }
    }
    set
}
