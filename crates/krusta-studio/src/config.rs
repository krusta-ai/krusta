//! Where the Studio is served, where its assets come from and which servers it talks to.

use axum::http::{HeaderValue, Uri};
use krusta_core::{Error, Result};

/// Path the Studio is served under when [`StudioBuilder::base_path`] is not called.
pub const DEFAULT_BASE_PATH: &str = "/studio";

/// Path of the HTTP API v1 on a server, used when [`StudioBuilder::api_prefix`] is not
/// called.
pub const DEFAULT_API_PREFIX: &str = "/v1";

/// Longest accepted path or URL, in bytes. Real ones are far shorter; the cap keeps a
/// mistaken value (a whole file pasted into a flag) out of every HTML page and header.
const MAX_LEN: usize = 2048;

/// The Studio's settings: its base path, the servers it may call and where its static
/// assets are hosted. Build one with [`Studio::builder`]; [`Studio::default`] is the
/// Studio under `/studio` calling the API of its own origin.
///
/// ```
/// use krusta_studio::Studio;
///
/// let studio = Studio::builder()
///     .base_path("/tools/studio")
///     .server_url("https://agents.example.com")
///     .build()?;
/// assert_eq!(studio.base_path(), "/tools/studio");
/// assert_eq!(studio.api_urls(), ["https://agents.example.com/v1"]);
/// let app: axum::Router = studio.router();
/// # let _ = app;
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Studio {
    /// `""` for the root, otherwise `/a/b` without a trailing slash.
    base_path: String,
    /// The API URLs the UI may call; the first is the default. Same-origin
    /// (`/v1`) when no server was given.
    api_urls: Vec<String>,
    /// The API prefix (`/v1`), so a Studio at the root leaves those paths to the API.
    api_prefix: String,
    /// Where `assets/` and the other built files are fetched from, without a trailing
    /// slash: the base path, or the asset URL.
    asset_base: String,
    /// The `Content-Security-Policy` of every response.
    csp: HeaderValue,
}

impl Default for Studio {
    fn default() -> Self {
        let api_urls = vec![DEFAULT_API_PREFIX.to_owned()];
        Self {
            base_path: DEFAULT_BASE_PATH.to_owned(),
            api_urls,
            api_prefix: DEFAULT_API_PREFIX.to_owned(),
            asset_base: DEFAULT_BASE_PATH.to_owned(),
            csp: content_security_policy(&[], None),
        }
    }
}

impl Studio {
    /// Starts a [`StudioBuilder`] with the defaults: base path `/studio`, API prefix `/v1`,
    /// the API of the Studio's own origin, assets served by the Studio itself.
    pub fn builder() -> StudioBuilder {
        StudioBuilder::default()
    }

    /// The path the Studio is served under: `/` for the root, otherwise without a
    /// trailing slash (`/studio`).
    pub fn base_path(&self) -> &str {
        if self.base_path.is_empty() {
            "/"
        } else {
            &self.base_path
        }
    }

    /// The API URLs the UI may call, the default first: each server URL followed by the
    /// API prefix, or only the prefix (same origin) when no server was given.
    pub fn api_urls(&self) -> &[String] {
        &self.api_urls
    }

    /// The base path as a route prefix: `""` for the root.
    pub(crate) fn route_prefix(&self) -> &str {
        &self.base_path
    }

    /// The API prefix, `/v1` by default.
    pub(crate) fn api_prefix(&self) -> &str {
        &self.api_prefix
    }

    /// Where the built files are fetched from, without a trailing slash.
    pub(crate) fn asset_base(&self) -> &str {
        &self.asset_base
    }

    /// The `Content-Security-Policy` header value.
    pub(crate) fn csp(&self) -> &HeaderValue {
        &self.csp
    }
}

/// Configures a [`Studio`]. Every value is checked in [`StudioBuilder::build`], which
/// answers `invalid_input` for the first bad one; nothing is corrected silently.
#[derive(Debug, Clone, Default)]
#[must_use]
pub struct StudioBuilder {
    base_path: Option<String>,
    api_prefix: Option<String>,
    servers: Vec<String>,
    asset_url: Option<String>,
}

impl StudioBuilder {
    /// The path to serve the Studio under, for example `/studio` (the default),
    /// `/tools/studio` behind a proxy, or `/` for the root of its own host. One trailing
    /// slash is dropped. Segments may hold ASCII letters, digits, `-`, `.`, `_` and `~`.
    pub fn base_path(mut self, path: impl Into<String>) -> Self {
        self.base_path = Some(path.into());
        self
    }

    /// The path of the HTTP API v1 on every server (default `/v1`), for a server that
    /// mounts the API elsewhere.
    pub fn api_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.api_prefix = Some(prefix.into());
        self
    }

    /// Adds a Krusta server the UI may call, as an `http` or `https` URL with an optional
    /// path (`https://agents.example.com`, `https://example.com/krusta`). The first one
    /// added is the default; Settings and the connect form offer the others. Without
    /// any, the UI calls the API of its own origin. Only these servers pass the
    /// `Content-Security-Policy`, and each must allow the Studio's origin in its CORS
    /// settings.
    pub fn server_url(mut self, url: impl Into<String>) -> Self {
        self.servers.push(url.into());
        self
    }

    /// Serves the built files (scripts, styles, fonts, icons) from a CDN instead of the
    /// Studio itself: the URL of a copy of the whole built folder
    /// (`crates/krusta-studio/assets/`), for example
    /// `https://cdn.example.com/krusta-studio/0.1.0`. `index.html` is still served by the
    /// Studio. The CDN must answer CORS requests from the Studio's origin, because the
    /// scripts are modules.
    pub fn asset_url(mut self, url: impl Into<String>) -> Self {
        self.asset_url = Some(url.into());
        self
    }

    /// Checks every value and builds the [`Studio`].
    ///
    /// Fails with `invalid_input` when a path or URL is malformed, when a URL is not
    /// `http` or `https`, carries a user name, a query or a fragment, or is longer than
    /// 2048 bytes.
    pub fn build(self) -> Result<Studio> {
        let base_path = match self.base_path {
            Some(path) => parse_path("base path", &path, Root::Allowed)?,
            None => DEFAULT_BASE_PATH.to_owned(),
        };
        let api_prefix = match self.api_prefix {
            Some(prefix) => parse_path("API prefix", &prefix, Root::Rejected)?,
            None => DEFAULT_API_PREFIX.to_owned(),
        };
        let servers = self
            .servers
            .iter()
            .map(|url| HttpUrl::parse("server URL", url))
            .collect::<Result<Vec<_>>>()?;
        let asset_url = self
            .asset_url
            .map(|url| HttpUrl::parse("asset URL", &url))
            .transpose()?;

        let api_urls = if servers.is_empty() {
            vec![api_prefix.clone()]
        } else {
            servers
                .iter()
                .map(|server| format!("{}{api_prefix}", server.url))
                .collect()
        };
        let asset_base = asset_url
            .as_ref()
            .map_or_else(|| base_path.clone(), |url| url.url.clone());
        let csp = content_security_policy(&servers, asset_url.as_ref());
        Ok(Studio {
            base_path,
            api_urls,
            api_prefix,
            asset_base,
            csp,
        })
    }
}

/// Whether a path may be `/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Root {
    /// `/` is accepted and kept as `""`.
    Allowed,
    /// `/` is an error.
    Rejected,
}

/// Checks a URL path and returns it without its trailing slash (`""` for the root).
fn parse_path(what: &str, value: &str, root: Root) -> Result<String> {
    if value.len() > MAX_LEN {
        return Err(Error::invalid_input(format!(
            "{what} is longer than {MAX_LEN} bytes"
        )));
    }
    let Some(rest) = value.strip_prefix('/') else {
        return Err(Error::invalid_input(format!(
            "{what} `{value}` must start with `/`"
        )));
    };
    // One trailing slash: `//` keeps its second slash and fails below.
    let rest = match rest.strip_suffix('/') {
        Some(trimmed) if !trimmed.is_empty() => trimmed,
        _ => rest,
    };
    if rest.is_empty() {
        return match root {
            Root::Allowed => Ok(String::new()),
            Root::Rejected => Err(Error::invalid_input(format!("{what} must not be `/`"))),
        };
    }
    let valid = rest.split('/').all(|segment| {
        !matches!(segment, "" | "." | "..")
            && segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
    });
    if !valid {
        return Err(Error::invalid_input(format!(
            "{what} `{value}` may only hold segments of ASCII letters, digits, `-`, `.`, `_` and `~`"
        )));
    }
    Ok(format!("/{rest}"))
}

/// An `http` or `https` URL without user name, query or fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HttpUrl {
    /// The whole URL without a trailing slash.
    url: String,
    /// `scheme://host[:port]`, for the `Content-Security-Policy`.
    origin: String,
}

impl HttpUrl {
    fn parse(what: &str, value: &str) -> Result<Self> {
        if value.len() > MAX_LEN {
            return Err(Error::invalid_input(format!(
                "{what} is longer than {MAX_LEN} bytes"
            )));
        }
        let invalid = |reason: &str| Error::invalid_input(format!("{what} `{value}` {reason}"));
        // `Uri` drops a fragment without a word, so look for one first.
        if value.contains('#') {
            return Err(invalid("must not have a fragment"));
        }
        let uri = Uri::try_from(value).map_err(|err| invalid("is not a URL").with_source(err))?;
        let Some(scheme @ ("http" | "https")) = uri.scheme_str() else {
            return Err(invalid("must start with `http://` or `https://`"));
        };
        let Some(authority) = uri.authority() else {
            return Err(invalid("has no host"));
        };
        if authority.as_str().contains('@') {
            return Err(invalid("must not hold a user name or password"));
        }
        // `Uri` accepts sub-delimiters (`;`, `,`, `'`) in a host, which would break the
        // Content-Security-Policy the origin goes into: allow only DNS names, IPv4 and
        // bracketed IPv6 literals, and a numeric port.
        let host = authority.host();
        let host_ok = if let Some(ip) = host.strip_prefix('[') {
            ip.strip_suffix(']')
                .is_some_and(|ip| ip.parse::<std::net::Ipv6Addr>().is_ok())
        } else {
            host.bytes().any(|b| b.is_ascii_alphanumeric())
                && host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
        };
        if !host_ok {
            return Err(invalid("has an invalid host"));
        }
        // Without `@`, the authority is exactly `host[:port]`. `Uri` does not check the
        // port: it must be ASCII digits for 1 to 65535, and is kept in its plain form.
        let port = match authority.as_str().get(host.len()..) {
            None | Some("") => None,
            Some(rest) => {
                let digits = rest.strip_prefix(':').unwrap_or(rest);
                let port = digits
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                    .then(|| digits.parse::<u16>().ok())
                    .flatten()
                    .filter(|port| *port != 0);
                let Some(port) = port else {
                    return Err(invalid("has an invalid port"));
                };
                Some(port)
            }
        };
        if uri.query().is_some() {
            return Err(invalid("must not have a query"));
        }
        let path = parse_path(what, uri.path(), Root::Allowed)
            .map_err(|err| invalid("has an invalid path").with_source(err))?;
        let port = port.map(|port| format!(":{port}")).unwrap_or_default();
        let origin = format!("{scheme}://{}{port}", host.to_ascii_lowercase());
        Ok(Self {
            url: format!("{origin}{path}"),
            origin,
        })
    }
}

/// The Content-Security-Policy: scripts, styles, fonts and images from the Studio's own
/// origin (and the asset URL), API calls to its own origin and the given servers.
/// Inline styles are allowed for the not-built page and React `style` props.
fn content_security_policy(servers: &[HttpUrl], assets: Option<&HttpUrl>) -> HeaderValue {
    let assets = assets
        .map(|url| format!(" {}", url.origin))
        .unwrap_or_default();
    let mut connect = String::new();
    for server in servers {
        let source = format!(" {}", server.origin);
        if !connect.contains(&source) {
            connect.push_str(&source);
        }
    }
    let policy = format!(
        "default-src 'self'{assets}; script-src 'self'{assets}; \
         style-src 'self' 'unsafe-inline'{assets}; img-src 'self' data:{assets}; \
         connect-src 'self'{connect}; object-src 'none'; base-uri 'self'; \
         form-action 'self'; frame-ancestors 'none'"
    );
    // Every origin passed the host and port checks of `HttpUrl::parse` (letters, digits,
    // `-`, `.`, `:`, brackets), so the value is always a valid
    // header; the fallback keeps the strictest policy regardless.
    HeaderValue::from_str(&policy).unwrap_or_else(|_| {
        HeaderValue::from_static(
            "default-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'",
        )
    })
}

#[cfg(test)]
mod tests {
    use krusta_core::ErrorCode;

    use super::*;

    fn csp(studio: &Studio) -> &str {
        studio.csp().to_str().unwrap()
    }

    #[test]
    fn defaults() {
        let studio = Studio::builder().build().unwrap();
        assert_eq!(studio, Studio::default());
        assert_eq!(studio.base_path(), "/studio");
        assert_eq!(studio.route_prefix(), "/studio");
        assert_eq!(studio.api_urls(), ["/v1"]);
        assert_eq!(studio.asset_base(), "/studio");
        assert!(
            csp(&studio).contains("connect-src 'self';"),
            "{}",
            csp(&studio)
        );
        assert!(
            csp(&studio).contains("script-src 'self';"),
            "{}",
            csp(&studio)
        );
    }

    #[test]
    fn base_path_is_normalized_once() {
        for (input, base, prefix) in [
            ("/", "/", ""),
            ("/studio/", "/studio", "/studio"),
            ("/tools/studio", "/tools/studio", "/tools/studio"),
            ("/a-b/c.d/e_f/~g", "/a-b/c.d/e_f/~g", "/a-b/c.d/e_f/~g"),
        ] {
            let studio = Studio::builder().base_path(input).build().unwrap();
            assert_eq!(studio.base_path(), base, "{input}");
            assert_eq!(studio.route_prefix(), prefix, "{input}");
            assert_eq!(studio.asset_base(), prefix, "{input}");
        }
    }

    #[test]
    fn rejects_bad_paths() {
        for input in [
            "", "studio", "//", "/a//b", "/a/../b", "/./a", "/a b", "/a?b", "/é", "/a\"b", "/a<b",
        ] {
            let err = Studio::builder().base_path(input).build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{input}");
        }
        let long = format!("/{}", "a".repeat(MAX_LEN));
        let err = Studio::builder().base_path(long).build().unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }

    #[test]
    fn api_prefix_cannot_be_root() {
        let err = Studio::builder().api_prefix("/").build().unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let studio = Studio::builder().api_prefix("/api/v1/").build().unwrap();
        assert_eq!(studio.api_urls(), ["/api/v1"]);
    }

    #[test]
    fn servers_join_the_prefix_and_the_policy() {
        let studio = Studio::builder()
            .server_url("https://Agents.Example.com/")
            .server_url("http://127.0.0.1:4111/krusta/")
            .server_url("https://agents.example.com/other")
            .api_prefix("/api")
            .build()
            .unwrap();
        assert_eq!(
            studio.api_urls(),
            [
                "https://agents.example.com/api",
                "http://127.0.0.1:4111/krusta/api",
                "https://agents.example.com/other/api",
            ]
        );
        assert!(
            csp(&studio)
                .contains("connect-src 'self' https://agents.example.com http://127.0.0.1:4111;"),
            "{}",
            csp(&studio)
        );
    }

    #[test]
    fn rejects_bad_urls() {
        for input in [
            "agents.example.com",
            "ftp://agents.example.com",
            "https://",
            "https://user:pass@agents.example.com",
            "https://agents.example.com/?a=b",
            "https://agents.example.com/#top",
            "https://agents.example.com/a/../b",
            "https://agents example.com",
            "https://a;b.example.com",
            "https://a,b.example.com",
            "https://a'b",
            "https://x.com:",
            "https://cdn;script-src",
            "https://[zz]",
            "https://x.com:1;b",
            "https://x.com:a'b",
            "http://[::1]:x;y",
            "https://x.com:99999",
            "https://x.com:+80",
            "https://x.com:0",
            "https://[:]",
            "https://[...]",
            "https://..",
            "https://-",
            "javascript:alert(1)",
        ] {
            let err = Studio::builder().server_url(input).build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{input}");
            let err = Studio::builder().asset_url(input).build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{input}");
        }
    }

    #[test]
    fn accepts_ip_hosts_and_ports() {
        let studio = Studio::builder()
            .server_url("http://[::1]:4111")
            .server_url("http://127.0.0.1:004111/")
            .build()
            .unwrap();
        assert_eq!(
            studio.api_urls(),
            ["http://[::1]:4111/v1", "http://127.0.0.1:4111/v1"]
        );
    }

    #[test]
    fn url_errors_name_the_whole_url() {
        let err = Studio::builder()
            .server_url("https://a.example.com/a%20b")
            .build()
            .unwrap_err();
        assert!(
            err.to_string().contains("https://a.example.com/a%20b"),
            "{err}"
        );
    }

    #[test]
    fn studio_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Studio>();
        assert_send_sync::<StudioBuilder>();
    }

    #[test]
    fn asset_url_moves_the_assets_and_the_policy() {
        let studio = Studio::builder()
            .asset_url("https://cdn.example.com/krusta-studio/0.1.0/")
            .build()
            .unwrap();
        assert_eq!(
            studio.asset_base(),
            "https://cdn.example.com/krusta-studio/0.1.0"
        );
        let csp = csp(&studio);
        assert!(
            csp.contains("script-src 'self' https://cdn.example.com;"),
            "{csp}"
        );
        assert!(
            csp.contains("default-src 'self' https://cdn.example.com;"),
            "{csp}"
        );
        assert!(csp.contains("connect-src 'self';"), "{csp}");
    }
}
