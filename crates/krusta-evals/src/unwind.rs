//! Running user code (targets, scorers, hooks) without letting its panic escape.

use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use krusta_core::{Error, Result};

/// Runs user code, turning a panic into an `internal` error that names `what` and
/// carries the panic's message. Only a panic while `work` is polled is caught, which
/// covers `#[async_trait]` methods, whose bodies run on poll.
pub(crate) async fn unwinding<T>(what: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("no message");
            Err(Error::internal(format!("{what} panicked: {message}")))
        })
}
