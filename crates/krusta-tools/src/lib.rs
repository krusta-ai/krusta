//! Built-in tools for Krusta agents.
//!
//! Each tool is an ordinary [`Tool`](krusta_core::tool::Tool): register it on an agent like
//! any other.
//!
//! | Tool | Does |
//! |---|---|
//! | [`http_fetch`](HttpFetch) | `GET`s a public URL and returns its text, with SSRF protection |
//! | [`ask_user`](AskUser) | asks a person a question (free text, single or multi select) and waits for the answer |
//!
//! # Security
//!
//! A model chooses the arguments, and a prompt injection can choose them for it, so every
//! tool here assumes hostile input. `http_fetch` refuses local, private and reserved
//! addresses (in the URL, in DNS answers and on every redirect), can be restricted to an
//! allow-list of hosts, and caps both the time and the size of what it reads. See
//! [`HttpFetch`]. `ask_user` hands the model's question to the client as it is, so clients
//! show it as plain text.

mod ask_user;
mod http_fetch;

pub use ask_user::{AskUser, AskUserAnswer, AskUserInput, AskUserOption, SelectionMode};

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
    const _: () = assert_send_sync::<AskUser>();
}
