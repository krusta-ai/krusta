//! Connection settings and TLS for [`connect_pool`](crate::connect_pool), with libpq's
//! `sslmode` semantics on top of `tokio-postgres`, which only knows `disable`, `prefer` and
//! `require`.

use std::iter::Peekable;
use std::ops::Range;
use std::str::CharIndices;
use std::sync::Arc;

use krusta_core::{Error, ErrorCode, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Parses `url` and builds its TLS connector. Blocking: may read the OS root store.
pub(crate) fn config(url: &str) -> Result<(tokio_postgres::Config, MakeRustlsConnect)> {
    let (url, certificates) = to_tokio_postgres(url)?;
    // A fixed message: the URL, and its password, never land in the error message.
    let config = url
        .parse()
        .map_err(|err| Error::invalid_input("invalid connection URL").with_source(err))?;
    Ok((config, MakeRustlsConnect::new(client_config(certificates)?)))
}

/// Rewrites the libpq-only `sslmode` values (`verify-ca`, `verify-full`), which
/// `tokio-postgres` rejects, to `require`, and says how certificates must be checked.
///
/// The connection string is tokenized the way `tokio-postgres` reads it, so only the
/// values of actual `sslmode` parameters change: never a password or another value that
/// merely contains the text. As in libpq, the last `sslmode` wins.
fn to_tokio_postgres(url: &str) -> Result<(String, Certificates)> {
    let params = sslmode_params(url)?;
    let certificates = match params.last() {
        Some(param) if is_verifying(&param.mode) => Certificates::Verify,
        _ => Certificates::AcceptAny,
    };
    let mut rewritten = String::with_capacity(url.len());
    let mut copied = 0;
    for param in params.iter().filter(|param| is_verifying(&param.mode)) {
        rewritten.push_str(&url[copied..param.span.start]);
        rewritten.push_str("require");
        copied = param.span.end;
    }
    rewritten.push_str(&url[copied..]);
    Ok((rewritten, certificates))
}

/// Whether `mode` is an `sslmode` that verifies the server certificate.
fn is_verifying(mode: &str) -> bool {
    matches!(mode, "verify-full" | "verify-ca")
}

/// One `sslmode` parameter of a connection string.
#[derive(Debug)]
struct SslModeParam {
    /// Bytes of the raw value in the connection string (quotes included).
    span: Range<usize>,
    /// The value once unquoted or percent-decoded.
    mode: String,
}

/// The `sslmode` parameters of `url`, in order, for both forms `tokio-postgres` accepts.
fn sslmode_params(url: &str) -> Result<Vec<SslModeParam>> {
    let url_form = ["postgres://", "postgresql://"]
        .iter()
        .find_map(|prefix| url.strip_prefix(prefix).map(|_| prefix.len()));
    match url_form {
        Some(start) => url_sslmode_params(url, start),
        None => key_value_sslmode_params(url),
    }
}

/// `sslmode` parameters of a `postgres://` URL whose prefix ends at byte `start`.
///
/// Mirrors `tokio-postgres`: the credentials end at the first `@` of the whole string
/// (even one inside the query), and the query starts at the first `?` after them.
fn url_sslmode_params(url: &str, start: usize) -> Result<Vec<SslModeParam>> {
    let after_credentials = url[start..].find('@').map_or(start, |at| start + at + 1);
    let Some(question) = url[after_credentials..].find('?') else {
        return Ok(Vec::new());
    };
    let mut params = Vec::new();
    let mut pos = after_credentials + question + 1;
    while pos < url.len() {
        // A key runs to the next `=`, even past an `&`, as in `tokio-postgres`.
        let Some(eq) = url[pos..].find('=').map(|eq| pos + eq) else {
            return Err(Error::invalid_input(
                "connection string has a query parameter without `=`",
            ));
        };
        let value_start = eq + 1;
        let (value_end, next) = match url[value_start..].find('&') {
            Some(amp) => (value_start + amp, value_start + amp + 1),
            None => (url.len(), url.len()),
        };
        if percent_decode(&url[pos..eq])? == "sslmode" {
            params.push(SslModeParam {
                span: value_start..value_end,
                mode: percent_decode(&url[value_start..value_end])?,
            });
        }
        pos = next;
    }
    Ok(params)
}

/// `sslmode` parameters of a libpq `key=value` string.
///
/// Mirrors `tokio-postgres`: parameters are separated by whitespace, `=` may be surrounded
/// by whitespace, and a value is either single-quoted or runs to the next whitespace; in
/// both, a backslash escapes the next character.
fn key_value_sslmode_params(url: &str) -> Result<Vec<SslModeParam>> {
    let mut chars = url.char_indices().peekable();
    let mut params = Vec::new();
    loop {
        skip_whitespace(&mut chars);
        let key_start = position(&mut chars, url);
        while chars
            .next_if(|&(_, c)| !c.is_whitespace() && c != '=')
            .is_some()
        {}
        let key = &url[key_start..position(&mut chars, url)];
        if key.is_empty() {
            return Ok(params);
        }
        skip_whitespace(&mut chars);
        if chars.next_if(|&(_, c)| c == '=').is_none() {
            return Err(Error::invalid_input(format!(
                "connection string parameter at byte {key_start} has no `=`"
            )));
        }
        skip_whitespace(&mut chars);
        let value_start = position(&mut chars, url);
        let mode = if chars.next_if(|&(_, c)| c == '\'').is_some() {
            let value = unescape_while(&mut chars, |c| c != '\'');
            if chars.next().is_none() {
                return Err(Error::invalid_input(format!(
                    "connection string parameter at byte {key_start} has an unterminated quoted value"
                )));
            }
            value
        } else {
            let value = unescape_while(&mut chars, |c| !c.is_whitespace());
            if value.is_empty() {
                return Err(Error::invalid_input(format!(
                    "connection string parameter at byte {key_start} has no value"
                )));
            }
            value
        };
        if key == "sslmode" {
            params.push(SslModeParam {
                span: value_start..position(&mut chars, url),
                mode,
            });
        }
    }
}

/// Characters of a connection string with their byte offsets.
type Chars<'a> = Peekable<CharIndices<'a>>;

/// Byte offset of the next character of `chars` (the end of `url` when there is none).
fn position(chars: &mut Chars<'_>, url: &str) -> usize {
    chars.peek().map_or(url.len(), |&(i, _)| i)
}

/// Advances `chars` past whitespace.
fn skip_whitespace(chars: &mut Chars<'_>) {
    while chars.next_if(|&(_, c)| c.is_whitespace()).is_some() {}
}

/// Reads characters while `keep` holds, dropping each backslash and keeping the character
/// it escapes.
fn unescape_while(chars: &mut Chars<'_>, keep: impl Fn(char) -> bool) -> String {
    let mut value = String::new();
    while let Some((_, c)) = chars.next_if(|&(_, c)| keep(c)) {
        if c == '\\' {
            value.extend(chars.next().map(|(_, escaped)| escaped));
        } else {
            value.push(c);
        }
    }
    value
}

/// Decodes `%XX` escapes (a `%` not followed by two hex digits stays as is) and checks
/// that the result is UTF-8, as `tokio-postgres` does.
fn percent_decode(raw: &str) -> Result<String> {
    let bytes = raw.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%')
            .then(|| bytes.get(i + 1..i + 3))
            .flatten()
            .filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(byte) = escaped {
            decoded.push(byte);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    // Keep only the `Utf8Error`: the `FromUtf8Error` holds the decoded bytes, password included.
    String::from_utf8(decoded).map_err(|err| {
        Error::invalid_input("connection string is not UTF-8 once percent-decoded")
            .with_source(err.utf8_error())
    })
}

/// How the server certificate is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Certificates {
    /// Any certificate is accepted (libpq's `prefer` and `require`).
    AcceptAny,
    /// Verified against the OS root store, host name included (`verify-ca`, `verify-full`).
    Verify,
}

/// A rustls configuration with the ring provider.
fn client_config(certificates: Certificates) -> Result<ClientConfig> {
    // ring, like the workspace's other rustls users; rustls 0.23.48 deprecates it only for
    // lacking post-quantum key exchange, which aws-lc-rs (and its C build) would bring.
    #[expect(
        deprecated,
        reason = "ring is deprecated only for lacking post-quantum key exchange"
    )]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(Error::backend)?;
    Ok(match certificates {
        Certificates::AcceptAny => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerification(provider)))
            .with_no_client_auth(),
        Certificates::Verify => builder
            .with_root_certificates(native_roots()?)
            .with_no_client_auth(),
    })
}

/// The OS root certificates; an error when none can be used.
fn native_roots() -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    let (added, _) = roots.add_parsable_certificates(native.certs);
    if added == 0 {
        return Err(Error::new(
            ErrorCode::Backend,
            format!(
                "no usable root certificates in the OS store ({} errors)",
                native.errors.len()
            ),
        ));
    }
    Ok(roots)
}

/// Accepts any server certificate but still checks handshake signatures, so the
/// connection is encrypted without proving who the server is (libpq's `require`).
#[derive(Debug)]
struct NoVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for NoVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use tokio_postgres::config::SslMode;

    use super::*;

    /// What `tokio-postgres` sees, and how certificates are checked, for `url`.
    fn parse(url: &str) -> (tokio_postgres::Config, Certificates) {
        let (rewritten, certificates) = to_tokio_postgres(url).unwrap();
        (rewritten.parse().unwrap(), certificates)
    }

    #[test]
    fn verifying_mode_in_a_password_is_not_rewritten() {
        for url in [
            "postgres://user:sslmode=verify-full@localhost/app",
            "postgres://user:x?sslmode=verify-full@localhost/app",
            "host=localhost password=sslmode=verify-full",
            "host=localhost password='a sslmode=verify-ca b'",
            "host=localhost password=a\\ sslmode=verify-ca",
        ] {
            let (parsed, certificates) = parse(url);
            let password = String::from_utf8(parsed.get_password().unwrap().to_vec()).unwrap();
            assert!(password.contains("sslmode=verify-"), "{url}: {password}");
            assert_eq!(parsed.get_ssl_mode(), SslMode::Prefer, "{url}");
            assert_eq!(certificates, Certificates::AcceptAny, "{url}");
        }
    }

    #[test]
    fn disable_in_a_password_does_not_disable_tls() {
        for url in [
            "postgres://user:sslmode=disable@localhost/app?sslmode=verify-full",
            "password=sslmode=disable host=localhost sslmode=verify-full",
        ] {
            let (parsed, certificates) = parse(url);
            assert_eq!(
                parsed.get_password(),
                Some(&b"sslmode=disable"[..]),
                "{url}"
            );
            assert_eq!(parsed.get_ssl_mode(), SslMode::Require, "{url}");
            assert_eq!(certificates, Certificates::Verify, "{url}");
        }
    }

    #[test]
    fn last_sslmode_wins() {
        for (url, mode, certificates) in [
            (
                "postgres://localhost/app?sslmode=disable&sslmode=verify-full",
                SslMode::Require,
                Certificates::Verify,
            ),
            (
                "postgres://localhost/app?sslmode=verify-full&sslmode=disable",
                SslMode::Disable,
                Certificates::AcceptAny,
            ),
            (
                "host=localhost sslmode=disable sslmode=verify-ca",
                SslMode::Require,
                Certificates::Verify,
            ),
            (
                "host=localhost sslmode=verify-ca sslmode=require",
                SslMode::Require,
                Certificates::AcceptAny,
            ),
        ] {
            let (parsed, checked) = parse(url);
            assert_eq!(
                (parsed.get_ssl_mode(), checked),
                (mode, certificates),
                "{url}"
            );
        }
    }

    #[test]
    fn only_sslmode_values_are_rewritten() {
        let url = "host=localhost application_name=verify-full sslmode = 'verify-ca'";
        assert_eq!(
            to_tokio_postgres(url).unwrap(),
            (
                "host=localhost application_name=verify-full sslmode = require".to_owned(),
                Certificates::Verify
            )
        );
        let url = "postgres://u:p@localhost/app?application_name=sslmode%3Dverify-full&ssl%6dode=verify%2Dca";
        assert_eq!(
            to_tokio_postgres(url).unwrap(),
            (
                "postgres://u:p@localhost/app?application_name=sslmode%3Dverify-full&ssl%6dode=require"
                    .to_owned(),
                Certificates::Verify
            )
        );
    }

    #[test]
    fn malformed_strings_are_rejected() {
        for url in [
            "host=localhost sslmode",
            "host=localhost sslmode='verify-full",
            "host=localhost sslmode=",
            "postgres://localhost/app?sslmode",
            "postgres://localhost/app?sslmode=%FF",
        ] {
            assert!(to_tokio_postgres(url).is_err(), "{url}");
            assert!(url.parse::<tokio_postgres::Config>().is_err(), "{url}");
        }
    }

    #[test]
    fn unparsable_urls_are_invalid_input() {
        for url in [
            "postgres://localhost:notaport/app",
            "host=localhost port=notaport",
        ] {
            let Err(err) = config(url) else {
                panic!("{url} parsed");
            };
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{url}");
            assert!(std::error::Error::source(&err).is_some(), "{url}");
        }
    }

    #[test]
    fn non_utf8_decoding_keeps_a_source_without_the_bytes() {
        let err = percent_decode("pw%ffsecret").unwrap_err();
        let source = std::error::Error::source(&err).expect("a source");
        let shown = format!("{err:?} {source:?}");
        // A `FromUtf8Error` would show `bytes: [112, 119, 255, 115, ...]`.
        assert!(!shown.contains("bytes"), "{shown}");
    }

    #[test]
    fn percent_decoding_matches_tokio_postgres() {
        assert_eq!(percent_decode("a%2Db%2dc").unwrap(), "a-b-c");
        assert_eq!(percent_decode("100%").unwrap(), "100%");
        assert_eq!(percent_decode("%+f%zz%4").unwrap(), "%+f%zz%4");
    }

    #[test]
    fn verifying_modes_become_require() {
        for mode in ["verify-full", "verify-ca"] {
            let (parsed, _) = config(&format!("postgres://localhost/app?sslmode={mode}")).unwrap();
            assert_eq!(parsed.get_ssl_mode(), SslMode::Require);
        }
    }

    #[test]
    fn other_modes_pass_through() {
        let (disabled, _) = config("host=localhost sslmode=disable").unwrap();
        assert_eq!(disabled.get_ssl_mode(), SslMode::Disable);
        let (default, _) = config("postgres://localhost/app").unwrap();
        assert_eq!(default.get_ssl_mode(), SslMode::Prefer);
    }
}
