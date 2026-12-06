//! Built-in tools for Krusta agents.
//!
//! Each tool is an ordinary [`Tool`](krusta_core::tool::Tool): register it on an agent like
//! any other.
//!
//! | Tool | Does |
//! |---|---|
//! | [`http_fetch`](HttpFetch) | `GET`s a public URL and returns its text, with SSRF protection |
//!
//! # Security
//!
//! A model chooses the arguments, and a prompt injection can choose them for it, so every
//! tool here assumes hostile input. `http_fetch` refuses local, private and reserved
//! addresses (in the URL, in DNS answers and on every redirect), can be restricted to an
//! allow-list of hosts, and caps both the time and the size of what it reads. See
//! [`HttpFetch`].

mod http_fetch;

pub use http_fetch::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_MAX_CHARS, DEFAULT_TIMEOUT, HttpFetch, HttpFetchBuilder,
    HttpFetchInput, HttpFetchOutput, MAX_CHARS_LIMIT, MAX_REDIRECTS, NetworkAccess,
};

#[cfg(test)]
mod tests {
    use super::*;

    const fn assert_send_sync<T: Send + Sync>() {}
    const _: () = assert_send_sync::<HttpFetch>();
    const _: () = assert_send_sync::<HttpFetchBuilder>();
}
