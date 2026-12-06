//! The `http_fetch` tool: `GET` a URL and return its text, with SSRF protection.

mod address;

use std::collections::HashSet;
use std::error::Error as StdError;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use krusta_core::id::ToolName;
use krusta_core::tool::{ToolContext, TypedTool};
use krusta_core::{Error, ErrorCode, Result, async_trait};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use url::{Host, Url};

/// Default for [`HttpFetchBuilder::max_chars`]: 100,000 characters.
pub const DEFAULT_MAX_CHARS: usize = 100_000;

/// Default for [`HttpFetchBuilder::timeout`]: 15 seconds for the whole request, redirects
/// and body included.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);

/// Default for [`HttpFetchBuilder::connect_timeout`]: 5 seconds per connection.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Largest [`HttpFetchBuilder::max_chars`]: 10,000,000 characters (at most 40 MB read).
pub const MAX_CHARS_LIMIT: usize = 10_000_000;

/// Most redirects one call follows. Every hop is checked like the first URL.
pub const MAX_REDIRECTS: usize = 5;

/// Which addresses `http_fetch` may connect to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum NetworkAccess {
    /// Only public, globally routable addresses (the default). Loopback, private,
    /// link-local (cloud metadata endpoints included), shared, multicast, documentation and
    /// reserved addresses are refused, whether written in the URL or returned by DNS, and
    /// the host name `localhost` is refused outright.
    #[default]
    Public,
    /// Any address, private networks and this machine included. Only for tools that must
    /// reach an intranet service, together with an allow-list of hosts
    /// ([`HttpFetchBuilder::allow_host`]): without one, a model can reach anything the
    /// agent's machine can.
    Unrestricted,
}

/// Arguments of `http_fetch`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct HttpFetchInput {
    /// Absolute `http` or `https` URL to fetch, for example `https://example.com/page`.
    pub url: String,
}

/// Result of `http_fetch`. Any HTTP status is a result (a `404` is not an error): the
/// model reads `status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
pub struct HttpFetchOutput {
    /// URL of the final response, after redirects.
    pub url: String,
    /// HTTP status code.
    pub status: u16,
    /// `Content-Type` header of the response, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Body as text (UTF-8, invalid bytes replaced with `U+FFFD`), at most
    /// [`max_chars`](HttpFetchBuilder::max_chars) characters.
    pub content: String,
    /// Whether the body was longer than `content`.
    pub truncated: bool,
}

/// Fetches a URL with `GET` and returns its text: the `http_fetch` tool.
///
/// Only `http` and `https` URLs without credentials are fetched. With the default
/// [`NetworkAccess::Public`], addresses that are not public are refused, both in the URL
/// and in DNS answers: the connection only ever uses the addresses that were checked, so a
/// name that resolves to a private address (or starts to, DNS rebinding) is refused too.
/// System proxies are ignored, since a proxy would resolve names itself. At most
/// [`MAX_REDIRECTS`] redirects are followed, each checked like the first URL. The body is
/// read up to a limit and cut there (`truncated: true`).
///
/// A refused URL fails with `invalid_input`, a request that runs out of time with
/// `timeout`, and any other failure (refused redirect or DNS answer, connection error)
/// with `tool`. The agent's tool loop hands those to the model, which can recover.
///
/// ```
/// use krusta_core::id::{RunId, ToolCallId};
/// use krusta_core::tool::{Tool, ToolContext};
/// use krusta_core::ErrorCode;
/// use krusta_tools::HttpFetch;
/// use serde_json::json;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> krusta_core::Result<()> {
/// let fetch = HttpFetch::builder().allow_host("docs.rs").max_chars(20_000).build()?;
/// assert_eq!(fetch.spec().name.as_str(), "http_fetch");
///
/// // Refused before any connection: the host is not in the allow-list...
/// let ctx = ToolContext::new(RunId::generate(), ToolCallId::generate());
/// let err = fetch.call(&ctx, json!({"url": "https://example.com/"})).await.unwrap_err();
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
///
/// // ...and cloud metadata endpoints are never reachable.
/// let open = HttpFetch::new()?;
/// let err = open.call(&ctx, json!({"url": "http://169.254.169.254/"})).await.unwrap_err();
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct HttpFetch {
    client: reqwest::Client,
    policy: Arc<UrlPolicy>,
    max_chars: usize,
    timeout: Duration,
    connect_timeout: Duration,
}

impl HttpFetch {
    /// `http_fetch` with every default: any public host, [`DEFAULT_MAX_CHARS`],
    /// [`DEFAULT_TIMEOUT`] and [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn new() -> Result<Self> {
        Self::builder().build()
    }

    /// A builder, to restrict hosts or change limits.
    pub fn builder() -> HttpFetchBuilder {
        HttpFetchBuilder::default()
    }
}

/// Builds an [`HttpFetch`]. Defaults: no allow-list (any host the [`NetworkAccess`]
/// permits), [`DEFAULT_MAX_CHARS`], [`DEFAULT_TIMEOUT`], [`DEFAULT_CONNECT_TIMEOUT`] and
/// [`NetworkAccess::Public`].
#[derive(Debug, Clone)]
#[must_use]
pub struct HttpFetchBuilder {
    allowed_hosts: Vec<String>,
    max_chars: usize,
    timeout: Duration,
    connect_timeout: Duration,
    network: NetworkAccess,
}

impl Default for HttpFetchBuilder {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            max_chars: DEFAULT_MAX_CHARS,
            timeout: DEFAULT_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            network: NetworkAccess::default(),
        }
    }
}

impl HttpFetchBuilder {
    /// Adds a host to the allow-list. Once a host is added, only listed hosts are fetched,
    /// on every redirect too. A host is a domain name (`example.com`, which does not cover
    /// its subdomains) or an IP address (`[::1]` for IPv6), matched case-insensitively and
    /// on any port. The allow-list narrows [`NetworkAccess`], it never widens it:
    /// [`build`](Self::build) refuses wildcards, ports, paths, userinfo, and hosts the
    /// network access refuses (`localhost` or a private address under
    /// [`NetworkAccess::Public`]).
    pub fn allow_host(mut self, host: impl Into<String>) -> Self {
        self.allowed_hosts.push(host.into());
        self
    }

    /// Adds several hosts to the allow-list, as [`allow_host`](Self::allow_host).
    pub fn allow_hosts<I, S>(mut self, hosts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.allowed_hosts.extend(hosts.into_iter().map(Into::into));
        self
    }

    /// Most characters of body text returned; longer bodies are cut and marked
    /// `truncated`. At most four times this many bytes are read. Default
    /// [`DEFAULT_MAX_CHARS`]; zero or more than [`MAX_CHARS_LIMIT`] fails
    /// [`build`](Self::build).
    pub fn max_chars(mut self, max_chars: usize) -> Self {
        self.max_chars = max_chars;
        self
    }

    /// Time limit of one call, from the first connection to the end of the body,
    /// redirects included. Default [`DEFAULT_TIMEOUT`]; zero fails [`build`](Self::build).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Time limit of each connection (TCP and TLS). Default [`DEFAULT_CONNECT_TIMEOUT`];
    /// zero fails [`build`](Self::build).
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Which addresses may be reached. Default [`NetworkAccess::Public`].
    pub fn network_access(mut self, network: NetworkAccess) -> Self {
        self.network = network;
        self
    }

    /// Builds the tool. Fails with `invalid_input` when a limit is zero, `max_chars` is
    /// above [`MAX_CHARS_LIMIT`], or an allow-list entry is not a valid host or names one
    /// the network access refuses.
    pub fn build(self) -> Result<HttpFetch> {
        self.build_with(PublicResolver::default())
    }

    /// [`build`](Self::build), with the resolver used under [`NetworkAccess::Public`].
    fn build_with(self, resolver: PublicResolver) -> Result<HttpFetch> {
        if self.max_chars == 0 || self.max_chars > MAX_CHARS_LIMIT {
            return Err(Error::invalid_input(format!(
                "http_fetch max_chars must be between 1 and {MAX_CHARS_LIMIT}"
            )));
        }
        if self.timeout.is_zero() || self.connect_timeout.is_zero() {
            return Err(Error::invalid_input("http_fetch timeouts must not be zero"));
        }
        let allowed_hosts = if self.allowed_hosts.is_empty() {
            None
        } else {
            Some(
                self.allowed_hosts
                    .iter()
                    .map(|host| normalize_allowed_host(host, self.network))
                    .collect::<Result<HashSet<_>>>()?,
            )
        };
        let policy = Arc::new(UrlPolicy {
            allowed_hosts,
            network: self.network,
        });
        let redirect_policy = {
            let policy = Arc::clone(&policy);
            redirect::Policy::custom(move |attempt| {
                if attempt.previous().len() > MAX_REDIRECTS {
                    return attempt.error(Refused(format!("more than {MAX_REDIRECTS} redirects")));
                }
                match policy.check(attempt.url()) {
                    Ok(()) => attempt.follow(),
                    Err(refused) => attempt.error(refused),
                }
            })
        };
        let mut builder = reqwest::Client::builder()
            .user_agent(concat!("krusta-http-fetch/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(self.connect_timeout)
            .timeout(self.timeout)
            .redirect(redirect_policy)
            // A proxy resolves names itself, out of reach of the DNS check.
            .no_proxy();
        if self.network == NetworkAccess::Public {
            builder = builder.dns_resolver(Arc::new(resolver));
        }
        let client = builder.build().map_err(|err| {
            Error::new(
                ErrorCode::Internal,
                format!("cannot build the http_fetch HTTP client: {err}"),
            )
            .with_source(err)
        })?;
        Ok(HttpFetch {
            client,
            policy,
            max_chars: self.max_chars,
            timeout: self.timeout,
            connect_timeout: self.connect_timeout,
        })
    }
}

#[async_trait]
impl TypedTool for HttpFetch {
    type Input = HttpFetchInput;
    type Output = HttpFetchOutput;
    const NAME: ToolName = ToolName::from_static("http_fetch");
    const DESCRIPTION: &'static str = "Fetches a public web page or file with an HTTP GET and \
        returns its final URL, HTTP status, content type and body text. Long bodies are cut \
        (`truncated` is true). Only `http` and `https` URLs on hosts the tool allows.";

    async fn run(&self, _ctx: &ToolContext, input: HttpFetchInput) -> Result<HttpFetchOutput> {
        let url = Url::parse(input.url.trim()).map_err(|err| {
            Error::invalid_input(format!("`{}` is not an absolute URL: {err}", input.url))
                .with_source(err)
        })?;
        self.policy.check(&url).map_err(|refused| {
            Error::invalid_input(format!("cannot fetch `{url}`: {refused}")).with_source(refused)
        })?;
        let response = self
            .client
            .get(url.clone())
            .send()
            .await
            .map_err(|err| self.request_error(&url, err))?;
        let final_url = response.url().to_string();
        let status = response.status().as_u16();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let (content, truncated) = self
            .read_text(response)
            .await
            .map_err(|err| self.request_error(&url, err))?;
        Ok(HttpFetchOutput {
            url: final_url,
            status,
            content_type,
            content,
            truncated,
        })
    }
}

impl HttpFetch {
    /// Reads the body, at most `4 * max_chars` bytes (enough for `max_chars` characters
    /// of UTF-8), and decodes it.
    async fn read_text(
        &self,
        mut response: reqwest::Response,
    ) -> std::result::Result<(String, bool), reqwest::Error> {
        let byte_limit = self.max_chars.saturating_mul(4);
        let mut body = Vec::new();
        let mut cut = false;
        while let Some(chunk) = response.chunk().await? {
            let room = byte_limit - body.len();
            if chunk.len() > room {
                body.extend_from_slice(&chunk[..room]);
                cut = true;
                break;
            }
            body.extend_from_slice(&chunk);
        }
        // Each character takes at most 4 bytes (and each replacement character at most 3),
        // so a body cut at 4 * max_chars bytes still has max_chars whole characters before
        // a character the cut split.
        let mut text = String::from_utf8_lossy(&body).into_owned();
        if let Some((end, _)) = text.char_indices().nth(self.max_chars) {
            text.truncate(end);
            cut = true;
        }
        Ok((text, cut))
    }

    /// Maps a `reqwest` failure: `timeout` when it ran out of time, otherwise `tool`, with
    /// the whole cause chain in the message so the model sees why (for example a refused
    /// redirect or DNS answer).
    fn request_error(&self, url: &Url, err: reqwest::Error) -> Error {
        if err.is_timeout() {
            return Error::new(
                ErrorCode::Timeout,
                format!(
                    "fetching `{url}` timed out (limits: {:?} to connect, {:?} in all)",
                    self.connect_timeout, self.timeout
                ),
            )
            .with_source(err);
        }
        let mut reason = String::new();
        let mut cause: Option<&(dyn StdError + 'static)> = err.source();
        while let Some(current) = cause {
            reason.push_str(": ");
            reason.push_str(&current.to_string());
            cause = current.source();
        }
        let what = if err.is_redirect() {
            "redirect refused"
        } else if err.is_connect() {
            "cannot connect"
        } else {
            "request failed"
        };
        Error::tool(format!("cannot fetch `{url}`: {what}{reason}")).with_source(err)
    }
}

/// Why a URL or a DNS answer was refused.
#[derive(Debug)]
struct Refused(String);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for Refused {}

/// The checks every URL passes before it is requested, the redirects' included.
#[derive(Debug)]
struct UrlPolicy {
    /// Normalized hosts (see [`normalize_allowed_host`]); `None` allows any host.
    allowed_hosts: Option<HashSet<String>>,
    network: NetworkAccess,
}

impl UrlPolicy {
    /// Whether `host` is `localhost` (or a subdomain) or an address that is not public.
    /// Domains are already lowercase (the URL and host parsers lowercase them).
    fn is_local<S: AsRef<str>>(host: &Host<S>) -> bool {
        match host {
            Host::Domain(name) => {
                let name = name.as_ref().trim_end_matches('.');
                name == "localhost" || name.ends_with(".localhost")
            }
            Host::Ipv4(ip) => !address::is_public((*ip).into()),
            Host::Ipv6(ip) => !address::is_public((*ip).into()),
        }
    }

    fn check(&self, url: &Url) -> std::result::Result<(), Refused> {
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Refused(format!(
                "only http and https URLs can be fetched, not `{}`",
                url.scheme()
            )));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(Refused("URLs with credentials are not fetched".to_owned()));
        }
        let host = url
            .host()
            .ok_or_else(|| Refused("the URL has no host".to_owned()))?;
        if self.network == NetworkAccess::Public && Self::is_local(&host) {
            return Err(Refused(format!(
                "`{host}` is a local, private or reserved address"
            )));
        }
        if let Some(allowed) = &self.allowed_hosts {
            let key = host_key(&host);
            if !allowed.contains(&key) {
                return Err(Refused(format!("`{host}` is not in the allowed hosts")));
            }
        }
        Ok(())
    }
}

/// The form hosts are compared in: the URL parser's (lowercase, IDNA, canonical IP
/// addresses), without a trailing dot.
fn host_key<S: AsRef<str>>(host: &Host<S>) -> String {
    host.to_string().trim_end_matches('.').to_owned()
}

/// Parses an allow-list entry like the host of a URL, so that both compare equal, and
/// refuses entries that could never match under `network`.
fn normalize_allowed_host(host: &str, network: NetworkAccess) -> Result<String> {
    let invalid =
        |why: &str| Error::invalid_input(format!("`{host}` is not a valid http_fetch host: {why}"));
    let trimmed = host.trim();
    if trimmed.is_empty() || trimmed.contains('*') {
        return Err(invalid(
            "give one exact host name or IP address, without wildcards",
        ));
    }
    let parsed = Host::parse(trimmed).map_err(|err| invalid("not a host").with_source(err))?;
    if network == NetworkAccess::Public && UrlPolicy::is_local(&parsed) {
        return Err(invalid(
            "a local, private or reserved address is never fetched with NetworkAccess::Public",
        ));
    }
    Ok(host_key(&parsed))
}

/// DNS resolution that fails when any address of the answer is not public, so a
/// connection only ever goes to checked addresses.
#[derive(Debug, Clone, Default)]
struct PublicResolver {
    /// Test-only DNS answers, by host name, used instead of a real lookup.
    #[cfg(test)]
    fixed: std::collections::HashMap<String, std::net::IpAddr>,
}

impl PublicResolver {
    async fn lookup(&self, host: &str) -> std::io::Result<Vec<SocketAddr>> {
        #[cfg(test)]
        if let Some(ip) = self.fixed.get(host) {
            return Ok(vec![SocketAddr::new(*ip, 0)]);
        }
        Ok(tokio::net::lookup_host((host, 0)).await?.collect())
    }
}

impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let resolver = self.clone();
        Box::pin(async move {
            let addrs = resolver.lookup(&host).await?;
            if addrs.iter().any(|addr| !address::is_public(addr.ip())) {
                // The address itself stays out of the message: the model reads it, and
                // could otherwise map a private network through refused names.
                return Err(Box::new(Refused(format!(
                    "`{host}` resolves to a local, private or reserved address"
                ))) as Box<dyn StdError + Send + Sync>);
            }
            if addrs.is_empty() {
                return Err(Box::new(Refused(format!("`{host}` has no address"))) as _);
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(hosts: &[&str], network: NetworkAccess) -> UrlPolicy {
        UrlPolicy {
            allowed_hosts: (!hosts.is_empty()).then(|| {
                hosts
                    .iter()
                    .map(|host| normalize_allowed_host(host, network).unwrap())
                    .collect()
            }),
            network,
        }
    }

    fn check(policy: &UrlPolicy, url: &str) -> std::result::Result<(), Refused> {
        policy.check(&Url::parse(url).unwrap())
    }

    #[test]
    fn refuses_other_schemes_and_credentials() {
        let open = policy(&[], NetworkAccess::Public);
        for url in [
            "ftp://example.com/",
            "file:///etc/passwd",
            "gopher://example.com/",
            "https://user:pass@example.com/",
            "https://user@example.com/",
        ] {
            assert!(check(&open, url).is_err(), "{url} must be refused");
        }
        assert!(check(&open, "https://example.com/a?b=c").is_ok());
        assert!(check(&open, "http://example.com:8080/").is_ok());
    }

    #[test]
    fn refuses_local_hosts_in_any_spelling() {
        let open = policy(&[], NetworkAccess::Public);
        for url in [
            "http://localhost/",
            "http://LOCALHOST./",
            "http://api.localhost/",
            "http://127.0.0.1:8080/",
            "http://0x7f.1/",
            "http://2130706433/",
            "http://0/",
            "http://[::1]/",
            "http://[::ffff:7f00:1]/",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/",
        ] {
            assert!(check(&open, url).is_err(), "{url} must be refused");
        }
    }

    #[test]
    fn unrestricted_access_allows_local_hosts() {
        let open = policy(&[], NetworkAccess::Unrestricted);
        assert!(check(&open, "http://127.0.0.1:8080/").is_ok());
        assert!(check(&open, "http://localhost/").is_ok());
        assert!(check(&open, "ftp://127.0.0.1/").is_err());
    }

    #[test]
    fn allow_list_matches_normalized_hosts_only() {
        let list = policy(
            &["Example.COM", "[2606:4700::1111]", "8.8.8.8"],
            NetworkAccess::Public,
        );
        for url in [
            "https://example.com/",
            "https://EXAMPLE.com.:443/x",
            "http://example.com:8080/",
            "https://[2606:4700:0::1111]/",
            "http://8.8.8.8/",
        ] {
            assert!(check(&list, url).is_ok(), "{url} must be allowed");
        }
        for url in [
            "https://www.example.com/",
            "https://example.com.evil.net/",
            "https://example.org/",
            "http://8.8.4.4/",
        ] {
            assert!(check(&list, url).is_err(), "{url} must be refused");
        }
    }

    #[test]
    fn public_access_refuses_local_allow_list_entries() {
        for host in [
            "127.0.0.1",
            "10.0.0.1",
            "[::1]",
            "localhost",
            "api.localhost",
        ] {
            let err = HttpFetch::builder().allow_host(host).build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{host}");
            HttpFetch::builder()
                .network_access(NetworkAccess::Unrestricted)
                .allow_host(host)
                .build()
                .unwrap();
        }
    }

    #[test]
    fn invalid_allowed_hosts_fail_the_build() {
        for host in [
            "",
            "  ",
            "https://example.com",
            "example.com/path",
            "example.com:443",
            "example.com?x",
            "example.com#f",
            "[::1]@evil.com",
            "*.example.com",
            "user@example.com",
            "exa mple.com",
        ] {
            let err = HttpFetch::builder().allow_host(host).build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{host:?}");
        }
    }

    #[test]
    fn the_largest_max_chars_builds() {
        HttpFetch::builder()
            .max_chars(MAX_CHARS_LIMIT)
            .build()
            .unwrap();
    }

    #[test]
    fn out_of_range_limits_fail_the_build() {
        for builder in [
            HttpFetch::builder().max_chars(0),
            HttpFetch::builder().max_chars(MAX_CHARS_LIMIT + 1),
            HttpFetch::builder().timeout(Duration::ZERO),
            HttpFetch::builder().connect_timeout(Duration::ZERO),
        ] {
            assert_eq!(builder.build().unwrap_err().code(), ErrorCode::InvalidInput);
        }
    }

    #[tokio::test]
    async fn resolver_refuses_names_with_private_addresses() {
        let err = PublicResolver::default()
            .resolve("localhost".parse().unwrap())
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("private or reserved"), "{err}");
        assert!(!err.to_string().contains("127.0.0.1"), "{err}");
    }

    /// A `Public` tool whose DNS answers `rebind.test` with the local test server.
    fn rebinding_tool() -> HttpFetch {
        let resolver = PublicResolver {
            fixed: [("rebind.test".to_owned(), [127, 0, 0, 1].into())].into(),
        };
        HttpFetch::builder().build_with(resolver).unwrap()
    }

    #[tokio::test]
    async fn names_resolving_to_private_addresses_are_never_connected() {
        use wiremock::matchers::any;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let tool = rebinding_tool();
        let url = format!("http://rebind.test:{}/", server.address().port());
        let err = krusta_core::tool::Tool::call(&tool, &ctx(), serde_json::json!({ "url": url }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Tool, "{err}");
        assert!(err.message().contains("private or reserved"), "{err}");
        assert!(!err.message().contains("127.0.0.1"), "{err}");
    }

    fn ctx() -> ToolContext {
        use krusta_core::id::{RunId, ToolCallId};
        ToolContext::new(RunId::generate(), ToolCallId::generate())
    }
}
