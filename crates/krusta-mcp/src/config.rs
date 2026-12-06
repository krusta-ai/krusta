//! [`McpClientBuilder`]: how to reach an MCP server and how to expose its tools.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use krusta_core::id::MAX_TOOL_NAME_LEN;
use krusta_core::{Error, Result};

use crate::client::McpClient;

/// Default deadline of one tool call (and of [`McpClient::refresh`]): 60 seconds.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Default deadline to start or reach the server, run the MCP handshake and list its
/// tools: 30 seconds.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// A string that never shows up in `Debug` output (bearer tokens, environment values).
#[derive(Clone)]
pub(crate) struct Secret(String);

impl Secret {
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"<redacted>\"")
    }
}

/// How the client reaches the server.
#[derive(Debug, Clone)]
pub(crate) enum Transport {
    /// A child process speaking MCP over its stdin and stdout.
    Stdio(StdioServer),
    /// A server speaking MCP streamable HTTP.
    Http(HttpServer),
}

/// A server started as a child process. No shell is involved.
#[derive(Debug, Clone)]
pub(crate) struct StdioServer {
    pub(crate) program: String,
    pub(crate) args: Vec<String>,
    pub(crate) env: Vec<(String, Secret)>,
    pub(crate) env_from_parent: Vec<String>,
    pub(crate) cwd: Option<PathBuf>,
}

/// A server reached over streamable HTTP.
#[derive(Debug, Clone)]
pub(crate) struct HttpServer {
    pub(crate) url: String,
    pub(crate) bearer: Option<Secret>,
}

/// Builds an [`McpClient`]. Start with [`McpClient::builder`].
///
/// Setters never fail; [`connect`](Self::connect) validates everything before it starts a
/// process or opens a connection, and answers [`ErrorCode::InvalidInput`] when:
///
/// - no transport was chosen ([`stdio`](Self::stdio) or [`http`](Self::http));
/// - the name or prefix is not 1 to 64 characters among `A-Z a-z 0-9 _ -`;
/// - [`bearer`](Self::bearer) is used with stdio, or [`env`](Self::env),
///   [`env_from_parent`](Self::env_from_parent) or [`current_dir`](Self::current_dir)
///   with HTTP;
/// - the URL is not `http://` or `https://`, or the token is empty or not visible ASCII;
/// - a timeout is zero.
///
/// `Debug` never prints the bearer token or environment values.
///
/// [`ErrorCode::InvalidInput`]: krusta_core::ErrorCode::InvalidInput
#[derive(Debug, Clone)]
pub struct McpClientBuilder {
    pub(crate) name: String,
    pub(crate) prefix: Option<String>,
    pub(crate) transport: Option<Transport>,
    pub(crate) env: Vec<(String, Secret)>,
    pub(crate) env_from_parent: Vec<String>,
    pub(crate) cwd: Option<PathBuf>,
    pub(crate) bearer: Option<Secret>,
    pub(crate) call_timeout: Duration,
    pub(crate) connect_timeout: Duration,
}

impl McpClientBuilder {
    pub(crate) fn new(name: String) -> Self {
        Self {
            prefix: Some(name.clone()),
            name,
            transport: None,
            env: Vec::new(),
            env_from_parent: Vec::new(),
            cwd: None,
            bearer: None,
            call_timeout: DEFAULT_CALL_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
        }
    }

    /// Starts the server as a child process: `program` with `args`, exactly as given (no
    /// shell, no globbing, no variable expansion). The server speaks MCP over its stdin and
    /// stdout; its stderr goes to this process's stderr.
    ///
    /// The child gets an **empty environment** plus what [`env`](Self::env) and
    /// [`env_from_parent`](Self::env_from_parent) add. A bare program name is looked up in
    /// the `PATH` given to the child if there is one, else in this process's `PATH`.
    #[must_use]
    pub fn stdio<I, S>(mut self, program: impl Into<String>, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.transport = Some(Transport::Stdio(StdioServer {
            program: program.into(),
            args: args.into_iter().map(Into::into).collect(),
            env: Vec::new(),
            env_from_parent: Vec::new(),
            cwd: None,
        }));
        self
    }

    /// Connects to a streamable HTTP server at `url` (for example
    /// `https://example.com/mcp`).
    ///
    /// Same-origin `307`/`308` redirects are followed; any other redirect, and every
    /// redirect to another origin, fails the request, so the bearer token is never sent
    /// to another host.
    #[must_use]
    pub fn http(mut self, url: impl Into<String>) -> Self {
        self.transport = Some(Transport::Http(HttpServer {
            url: url.into(),
            bearer: None,
        }));
        self
    }

    /// HTTP only: sends `Authorization: Bearer <token>` with every request. Pass the token
    /// without the `Bearer ` prefix.
    #[must_use]
    pub fn bearer(mut self, token: impl Into<String>) -> Self {
        self.bearer = Some(Secret(token.into()));
        self
    }

    /// Stdio only: sets the environment variable `key` of the child to `value`.
    #[must_use]
    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), Secret(value.into())));
        self
    }

    /// Stdio only: copies the variable `key` (for example `PATH` or `HOME`) from this
    /// process's environment to the child's, when it is set. [`env`](Self::env) wins if
    /// both set the same variable.
    #[must_use]
    pub fn env_from_parent(mut self, key: impl Into<String>) -> Self {
        self.env_from_parent.push(key.into());
        self
    }

    /// Stdio only: working directory of the child. Defaults to this process's.
    #[must_use]
    pub fn current_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.cwd = Some(dir.into());
        self
    }

    /// Prefix of the model-facing tool names: a server tool `read` becomes
    /// `<prefix>_read`. Defaults to the client name given to [`McpClient::builder`].
    #[must_use]
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Exposes the server's tool names unchanged. Two servers with a tool of the same name
    /// then clash in one agent.
    #[must_use]
    pub fn no_prefix(mut self) -> Self {
        self.prefix = None;
        self
    }

    /// Deadline of one tool call, and of the listing done by [`McpClient::refresh`].
    /// Defaults to [`DEFAULT_CALL_TIMEOUT`]. A call that misses it fails with
    /// [`ErrorCode::Timeout`](krusta_core::ErrorCode::Timeout) and is cancelled on the
    /// server.
    #[must_use]
    pub fn call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = timeout;
        self
    }

    /// Deadline of [`connect`](Self::connect): start or reach the server, handshake and
    /// list the tools. Defaults to [`DEFAULT_CONNECT_TIMEOUT`].
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Validates the configuration, starts or reaches the server, runs the MCP handshake
    /// and lists its tools. See [`McpClient`] for how tools are named.
    ///
    /// Errors: [`InvalidInput`] for a bad configuration (see the type docs),
    /// [`Timeout`] when the connect deadline passes, [`Unauthorized`] when the HTTP server
    /// asks for (other) credentials, [`Backend`] when the process cannot start or the
    /// transport or handshake fails.
    ///
    /// [`InvalidInput`]: krusta_core::ErrorCode::InvalidInput
    /// [`Timeout`]: krusta_core::ErrorCode::Timeout
    /// [`Unauthorized`]: krusta_core::ErrorCode::Unauthorized
    /// [`Backend`]: krusta_core::ErrorCode::Backend
    pub async fn connect(self) -> Result<McpClient> {
        let config = self.validate()?;
        McpClient::connect(config).await
    }

    /// Checks everything and folds the transport-specific settings into the transport.
    fn validate(self) -> Result<ValidConfig> {
        check_identifier("client name", &self.name)?;
        if let Some(prefix) = &self.prefix {
            check_identifier("tool name prefix", prefix)?;
            // `<prefix>_x` must still fit in a tool name.
            if prefix.len() + 2 > MAX_TOOL_NAME_LEN {
                return Err(Error::invalid_input(format!(
                    "tool name prefix `{prefix}` leaves no room for tool names (max {} characters)",
                    MAX_TOOL_NAME_LEN - 2
                )));
            }
        }
        if self.call_timeout.is_zero() || self.connect_timeout.is_zero() {
            return Err(Error::invalid_input(
                "MCP timeouts must be greater than zero",
            ));
        }
        let transport = match self.transport {
            None => {
                return Err(Error::invalid_input(format!(
                    "MCP client `{}` has no transport: call `stdio` or `http`",
                    self.name
                )));
            }
            Some(Transport::Stdio(mut server)) => {
                if self.bearer.is_some() {
                    return Err(Error::invalid_input(
                        "`bearer` only applies to HTTP MCP servers",
                    ));
                }
                if server.program.is_empty() {
                    return Err(Error::invalid_input("MCP server program is empty"));
                }
                server.env = self.env;
                server.env_from_parent = self.env_from_parent;
                server.cwd = self.cwd;
                Transport::Stdio(server)
            }
            Some(Transport::Http(mut server)) => {
                if !self.env.is_empty() || !self.env_from_parent.is_empty() || self.cwd.is_some() {
                    return Err(Error::invalid_input(
                        "`env`, `env_from_parent` and `current_dir` only apply to stdio MCP servers",
                    ));
                }
                if !(server.url.starts_with("http://") || server.url.starts_with("https://")) {
                    return Err(Error::invalid_input(format!(
                        "MCP server URL `{}` must start with http:// or https://",
                        server.url
                    )));
                }
                if let Some(token) = &self.bearer {
                    let valid = !token.expose().is_empty()
                        && token.expose().bytes().all(|b| b.is_ascii_graphic());
                    if !valid {
                        // Never echo the token.
                        return Err(Error::invalid_input(
                            "bearer token must be non-empty visible ASCII, without spaces",
                        ));
                    }
                }
                server.bearer = self.bearer;
                Transport::Http(server)
            }
        };
        Ok(ValidConfig {
            name: self.name,
            prefix: self.prefix,
            transport,
            call_timeout: self.call_timeout,
            connect_timeout: self.connect_timeout,
        })
    }
}

/// A configuration that passed [`McpClientBuilder::validate`].
#[derive(Debug)]
pub(crate) struct ValidConfig {
    pub(crate) name: String,
    pub(crate) prefix: Option<String>,
    pub(crate) transport: Transport,
    pub(crate) call_timeout: Duration,
    pub(crate) connect_timeout: Duration,
}

/// Same rule as [`ToolName`](krusta_core::id::ToolName).
fn check_identifier(what: &str, value: &str) -> Result<()> {
    let valid = !value.is_empty()
        && value.len() <= MAX_TOOL_NAME_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "{what} {value:?} must have 1 to {MAX_TOOL_NAME_LEN} characters among A-Z a-z 0-9 _ -"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::ErrorCode;

    fn builder() -> McpClientBuilder {
        McpClientBuilder::new("srv".into())
    }

    #[test]
    fn debug_redacts_token_and_env_values() {
        let b = builder()
            .http("http://127.0.0.1:1/mcp")
            .bearer("s3cret-token")
            .env("API_KEY", "hunter2");
        let text = format!("{b:?}");
        assert!(!text.contains("s3cret-token"), "{text}");
        assert!(!text.contains("hunter2"), "{text}");
        assert!(text.contains("API_KEY"));
    }

    #[test]
    fn missing_transport_is_invalid_input() {
        let err = builder().validate().unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }

    #[test]
    fn invalid_prefix_and_name_are_invalid_input() {
        let cases = [
            builder().stdio("x", ["y"]).prefix("has.dot"),
            builder().stdio("x", ["y"]).prefix("p".repeat(63)),
            McpClientBuilder::new(String::new()).stdio("x", ["y"]),
        ];
        for case in cases {
            assert_eq!(case.validate().unwrap_err().code(), ErrorCode::InvalidInput);
        }
        assert!(
            builder()
                .stdio("x", ["y"])
                .prefix("p".repeat(62))
                .validate()
                .is_ok()
        );
        // The name is checked even without a prefix: it shows up in error messages.
        assert!(
            McpClientBuilder::new("bad name".into())
                .stdio("x", ["y"])
                .no_prefix()
                .validate()
                .is_err()
        );
    }

    #[test]
    fn transport_specific_options_are_checked() {
        let cases = [
            builder().stdio("x", ["y"]).bearer("t"),
            builder().http("http://h/mcp").env("A", "b"),
            builder().http("http://h/mcp").current_dir("/tmp"),
            builder().http("ftp://h/mcp"),
            builder().http("http://h/mcp").bearer("has space"),
            builder().http("http://h/mcp").bearer(""),
            builder().stdio("", Vec::<String>::new()),
            builder().stdio("x", ["y"]).call_timeout(Duration::ZERO),
        ];
        for case in cases {
            assert_eq!(case.validate().unwrap_err().code(), ErrorCode::InvalidInput);
        }
    }

    #[test]
    fn bearer_error_does_not_echo_the_token() {
        let err = builder()
            .http("http://h/mcp")
            .bearer("secret value")
            .validate()
            .unwrap_err();
        assert!(!err.to_string().contains("secret value"));
    }
}
