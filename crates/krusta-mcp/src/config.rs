//! [`McpClientBuilder`]: how to reach an MCP server and how to expose its tools.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use krusta_core::id::MAX_TOOL_NAME_LEN;
use krusta_core::{Error, Result};
use url::{Host, Url};

use crate::client::McpClient;

/// Default deadline of one tool call (and of [`McpClient::refresh`]): 60 seconds.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Default deadline to start or reach the server, run the MCP handshake and list its
/// tools: 30 seconds.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// A value that never shows up in `Debug` output: a bearer token (`String`) or an
/// environment value (`OsString`).
#[derive(Clone)]
pub(crate) struct Secret<T = String>(T);

impl<T> Secret<T> {
    pub(crate) fn expose(&self) -> &T {
        &self.0
    }
}

impl<T> fmt::Debug for Secret<T> {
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
    pub(crate) program: OsString,
    pub(crate) args: Vec<OsString>,
    pub(crate) env: Vec<(OsString, Secret<OsString>)>,
    pub(crate) env_from_parent: Vec<OsString>,
    pub(crate) cwd: Option<PathBuf>,
}

/// A server reached over streamable HTTP.
#[derive(Clone)]
pub(crate) struct HttpServer {
    /// As given before validation; normalized ([`Url::as_str`]) after.
    pub(crate) url: String,
    pub(crate) bearer: Option<Secret>,
}

impl fmt::Debug for HttpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let url = Url::parse(&self.url)
            .map_or_else(|_| "<invalid URL>".to_owned(), |url| redact_url(&url));
        f.debug_struct("HttpServer")
            .field("url", &url)
            .field("bearer", &self.bearer)
            .finish()
    }
}

/// `url` without what may hold secrets: the user name and password, the query and the
/// fragment are replaced by `redacted`.
pub(crate) fn redact_url(url: &Url) -> String {
    let mut shown = url.clone();
    if !shown.username().is_empty() || shown.password().is_some() {
        // Fails only for URLs without a host, which `http(s)` URLs always have.
        let _ = shown.set_password(None);
        let _ = shown.set_username("redacted");
    }
    if shown.query().is_some() {
        shown.set_query(Some("redacted"));
    }
    if shown.fragment().is_some() {
        shown.set_fragment(Some("redacted"));
    }
    shown.into()
}

/// Whether `url` points at this machine: `localhost`, `127.0.0.0/8` or `::1`.
fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// Parses the server URL: `https://`, or `http://` when there is no bearer token or the
/// host is loopback, never with a user name or password. Errors never quote the user
/// name, password, query or fragment.
fn check_http_url(raw: &str, has_bearer: bool) -> Result<Url> {
    // The parse error never quotes the input.
    let url = Url::parse(raw).map_err(|err| {
        Error::invalid_input(format!("MCP server URL is not a valid URL: {err}")).with_source(err)
    })?;
    if !url.username().is_empty() || url.password().is_some() {
        // They would be sent as HTTP Basic auth, in clear text over `http://`. Never echo
        // the URL.
        return Err(Error::invalid_input(
            "MCP server URL must not hold a user name or password: use `bearer` for credentials",
        ));
    }
    match url.scheme() {
        "https" => Ok(url),
        "http" if !has_bearer || is_loopback(&url) => Ok(url),
        "http" => Err(Error::invalid_input(format!(
            "`bearer` needs https:// unless the server is on this machine \
             (localhost, 127.0.0.0/8, ::1); got `{}`",
            redact_url(&url)
        ))),
        _ => Err(Error::invalid_input(format!(
            "MCP server URL `{}` must start with http:// or https://",
            redact_url(&url)
        ))),
    }
}

/// Checks the names of all variables and the values set explicitly (no NUL).
fn check_env(env: &[(OsString, Secret<OsString>)], from_parent: &[OsString]) -> Result<()> {
    for key in from_parent {
        check_env_key(key)?;
    }
    for (key, value) in env {
        check_env_key(key)?;
        if value.expose().as_encoded_bytes().contains(&0) {
            // Never echo the value.
            return Err(Error::invalid_input(format!(
                "environment variable `{}` has a NUL byte in its value",
                key.to_string_lossy()
            )));
        }
    }
    Ok(())
}

/// An environment variable name the OS accepts: non-empty, without `=` or NUL.
fn check_env_key(key: &OsStr) -> Result<()> {
    // `=` and NUL are ASCII, so they show up as themselves in the encoded bytes on every
    // platform.
    if key.is_empty() || key.as_encoded_bytes().iter().any(|&b| b == b'=' || b == 0) {
        return Err(Error::invalid_input(format!(
            "environment variable name {:?} must be non-empty, without `=` or NUL",
            key.to_string_lossy()
        )));
    }
    Ok(())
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
/// - the URL does not parse, is not `http://` or `https://`, or holds a user name or
///   password (`https://user:pass@host/`): the supported credential is
///   [`bearer`](Self::bearer);
/// - the token is empty or not visible ASCII, or is used with a plain `http://` URL whose
///   host is not loopback (`localhost`, `127.0.0.0/8`, `::1`): it would cross the network
///   in clear text;
/// - an environment variable name is empty or holds `=` or NUL, or a value holds NUL;
/// - a timeout is zero.
///
/// `Debug` never prints the bearer token or environment values, and shows the URL
/// without its user name, password, query and fragment. Errors do the same.
///
/// [`ErrorCode::InvalidInput`]: krusta_core::ErrorCode::InvalidInput
#[derive(Debug, Clone)]
pub struct McpClientBuilder {
    pub(crate) name: String,
    pub(crate) prefix: Option<String>,
    pub(crate) transport: Option<Transport>,
    pub(crate) env: Vec<(OsString, Secret<OsString>)>,
    pub(crate) env_from_parent: Vec<OsString>,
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
    ///
    /// Like [`std::process::Command`], the program and arguments are OS strings, so paths
    /// that are not valid UTF-8 work: pass a `&str`, `String`, `&Path`, `PathBuf`,
    /// `&OsStr` or `OsString`. Error messages show them with invalid UTF-8 replaced
    /// by `U+FFFD`.
    #[must_use]
    pub fn stdio<I, S>(mut self, program: impl Into<OsString>, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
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
    /// `https://example.com/mcp`). Plain `http://` is meant for servers on this machine:
    /// with [`bearer`](Self::bearer) it is only accepted for a loopback host.
    ///
    /// The URL must not hold a user name or password; use [`bearer`](Self::bearer). Only
    /// the bearer token gets the `https://`-or-loopback requirement: a secret put in the
    /// query of a plain `http://` URL crosses the network in clear text, and that is the
    /// caller's choice.
    ///
    /// Same-origin `307`/`308` redirects are followed; any other redirect, and every
    /// redirect to another origin, fails the request, so the bearer token is never sent
    /// to another host. After a redirect, error messages may quote the URL chosen by the
    /// server, which is not redacted.
    #[must_use]
    pub fn http(mut self, url: impl Into<String>) -> Self {
        self.transport = Some(Transport::Http(HttpServer {
            url: url.into(),
            bearer: None,
        }));
        self
    }

    /// HTTP only: sends `Authorization: Bearer <token>` with every request. Pass the token
    /// without the `Bearer ` prefix. Requires `https://`, or `http://` to a loopback host.
    #[must_use]
    pub fn bearer(mut self, token: impl Into<String>) -> Self {
        self.bearer = Some(Secret(token.into()));
        self
    }

    /// Stdio only: sets the environment variable `key` of the child to `value`. Both are
    /// OS strings, as in [`std::process::Command::env`].
    #[must_use]
    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.env.push((key.into(), Secret(value.into())));
        self
    }

    /// Stdio only: copies the variable `key` (for example `PATH` or `HOME`) from this
    /// process's environment to the child's, when it is set. [`env`](Self::env) wins if
    /// both set the same variable.
    #[must_use]
    pub fn env_from_parent(mut self, key: impl Into<OsString>) -> Self {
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
                check_env(&self.env, &self.env_from_parent)?;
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
                server.url = check_http_url(&server.url, self.bearer.is_some())?.into();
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
            builder().http("https://h/mcp").bearer("has space"),
            builder().http("https://h/mcp").bearer(""),
            builder().stdio("", Vec::<OsString>::new()),
            builder().stdio("x", ["y"]).call_timeout(Duration::ZERO),
        ];
        for case in cases {
            assert_eq!(case.validate().unwrap_err().code(), ErrorCode::InvalidInput);
        }
    }

    #[test]
    fn bearer_error_does_not_echo_the_token() {
        let err = builder()
            .http("https://h/mcp")
            .bearer("secret value")
            .validate()
            .unwrap_err();
        assert!(!err.to_string().contains("secret value"));
    }

    #[test]
    fn bearer_over_plain_http_needs_a_loopback_host() {
        for url in [
            "http://127.0.0.1:8080/mcp",
            "http://127.1.2.3/mcp",
            "http://[::1]:8080/mcp",
            "http://localhost/mcp",
            "http://LocalHost:9/mcp",
            "https://example.com/mcp",
        ] {
            assert!(builder().http(url).bearer("t").validate().is_ok(), "{url}");
        }
        for url in [
            "http://example.com/mcp",
            "http://10.0.0.1/mcp",
            "http://[::2]/mcp",
            "http://localhost.example.com/mcp",
        ] {
            let err = builder().http(url).bearer("t").validate().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{url}");
        }
        // Without a token, plain HTTP to any host is allowed.
        assert!(builder().http("http://example.com/mcp").validate().is_ok());
    }

    #[test]
    fn malformed_urls_are_invalid_input() {
        for url in [
            "",
            "not a url",
            "http://",
            "http://exa mple.com/",
            "mcp.example.com/mcp",
            "http://[::1/mcp",
        ] {
            let err = builder().http(url).validate().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{url:?}");
        }
    }

    #[test]
    fn url_secrets_are_redacted_in_errors_and_debug() {
        let url = "ftp://alice:pa55word@h/mcp?api_key=k3y#frag";
        let err = builder()
            .http("ftp://h/mcp?api_key=k3y#frag")
            .validate()
            .unwrap_err();
        let debug = format!("{:?}", builder().http(url));
        for text in [err.to_string(), debug] {
            for secret in ["alice", "pa55word", "k3y", "frag"] {
                assert!(!text.contains(secret), "{secret} in {text}");
            }
            assert!(text.contains("redacted"), "{text}");
        }
        let err = builder()
            .http("http://example.com/mcp?api_key=k3y#frag")
            .bearer("t")
            .validate()
            .unwrap_err();
        let text = err.to_string();
        assert!(!text.contains("k3y") && !text.contains("frag"), "{text}");
        assert!(text.contains("example.com"), "{text}");
    }

    #[test]
    fn url_user_name_or_password_is_invalid_input_without_echo() {
        for url in [
            "https://alice:pa55word@example.com/mcp?api_key=k3y",
            "http://alice@127.0.0.1/mcp",
            "https://:pa55word@example.com/mcp",
        ] {
            for b in [builder().http(url), builder().http(url).bearer("t")] {
                let err = b.validate().unwrap_err();
                assert_eq!(err.code(), ErrorCode::InvalidInput, "{url}");
                let text = format!("{err} {err:?}");
                for secret in ["alice", "pa55word", "k3y", "example.com"] {
                    assert!(!text.contains(secret), "{secret} in {text}");
                }
            }
        }
    }

    #[test]
    fn env_names_and_values_are_checked() {
        let cases = [
            builder().stdio("x", ["y"]).env("", "v"),
            builder().stdio("x", ["y"]).env("A=B", "v"),
            builder().stdio("x", ["y"]).env("A\0B", "v"),
            builder().stdio("x", ["y"]).env("A", "v\0w"),
            builder().stdio("x", ["y"]).env_from_parent(""),
            builder().stdio("x", ["y"]).env_from_parent("PA=TH"),
        ];
        for case in cases {
            assert_eq!(case.validate().unwrap_err().code(), ErrorCode::InvalidInput);
        }
        let err = builder()
            .stdio("x", ["y"])
            .env("TOKEN", "se\0cret")
            .validate()
            .unwrap_err();
        assert!(!err.to_string().contains("cret"), "{err}");
        assert!(
            builder()
                .stdio("x", ["y"])
                .env("A_B", "v=w")
                .validate()
                .is_ok()
        );
    }

    #[cfg(unix)]
    #[test]
    fn stdio_settings_accept_non_utf8_os_strings() {
        use std::os::unix::ffi::OsStrExt;

        let program = OsStr::from_bytes(b"/opt/caf\xe9/server");
        let b = builder()
            .stdio(program, [OsStr::from_bytes(b"--root=/data/\xff")])
            .env(
                OsStr::from_bytes(b"NAME_\xff"),
                OsStr::from_bytes(b"value\xfe"),
            )
            .env_from_parent(OsStr::from_bytes(b"HOME_\xff"));
        let config = b.validate().unwrap();
        let Transport::Stdio(server) = config.transport else {
            panic!("expected stdio");
        };
        assert_eq!(server.program, program);
        assert_eq!(server.args, [OsStr::from_bytes(b"--root=/data/\xff")]);

        // Errors show the name with invalid UTF-8 replaced, never the value.
        let err = builder()
            .stdio(program, Vec::<OsString>::new())
            .env(
                OsStr::from_bytes(b"BAD=\xff"),
                OsStr::from_bytes(b"se\xffcret"),
            )
            .validate()
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert!(err.message().contains("BAD=\u{fffd}"), "{err}");
        assert!(!err.message().contains("cret"), "{err}");
    }

    #[test]
    fn invalid_url_keeps_the_parse_error_as_source() {
        let err = check_http_url("not a url", false).unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert!(std::error::Error::source(&err).is_some());
    }
}
