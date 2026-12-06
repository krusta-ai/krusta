//! [`CancellationToken`]: tells a tool that its run was cancelled.
//!
//! Dropping a run already drops the tool futures it polls, so a plain `async fn` tool stops
//! by itself. The token is for work a tool started elsewhere (a spawned task, a remote job,
//! a child process) that must stop too.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

#[derive(Default)]
struct Inner {
    cancelled: AtomicBool,
    /// Tasks waiting in [`CancellationToken::cancelled`]; woken (and cleared) by `cancel`.
    wakers: Mutex<Vec<Waker>>,
}

/// A flag shared by clones: once [`cancel`](Self::cancel) is called, every clone reports
/// [`is_cancelled`](Self::is_cancelled) and every [`cancelled`](Self::cancelled) future
/// completes. Cancelling twice does nothing more.
///
/// ```
/// use krusta_core::cancel::CancellationToken;
///
/// let token = CancellationToken::new();
/// let seen_by_tool = token.clone();
/// assert!(!seen_by_tool.is_cancelled());
/// token.cancel();
/// assert!(seen_by_tool.is_cancelled());
/// # futures_util::FutureExt::now_or_never(seen_by_tool.cancelled()).expect("ready");
/// ```
#[derive(Clone, Default)]
pub struct CancellationToken {
    inner: Arc<Inner>,
}

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl CancellationToken {
    /// A token that is not cancelled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Cancels the token and wakes every task waiting in [`cancelled`](Self::cancelled).
    pub fn cancel(&self) {
        if self.inner.cancelled.swap(true, Ordering::SeqCst) {
            return;
        }
        let wakers = std::mem::take(
            &mut *self
                .inner
                .wakers
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for waker in wakers {
            waker.wake();
        }
    }

    /// Whether [`cancel`](Self::cancel) was called on this token or a clone.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// Completes once the token is cancelled (at once if it already is). Use it in a
    /// `select!` next to the work to stop.
    pub fn cancelled(&self) -> Cancelled {
        Cancelled {
            token: self.clone(),
        }
    }
}

/// The future of [`CancellationToken::cancelled`].
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct Cancelled {
    token: CancellationToken,
}

impl Future for Cancelled {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        let mut wakers = self
            .token
            .inner
            .wakers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Checked again under the lock: `cancel` sets the flag before taking the wakers, so
        // a waker pushed here is either taken by it or the flag is already visible.
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Cancels its token when dropped: ties a token to the lifetime of the value that holds the
/// guard (for example a run).
#[derive(Debug)]
pub struct CancelOnDrop(CancellationToken);

impl CancelOnDrop {
    /// A guard for `token`.
    #[must_use]
    pub fn new(token: CancellationToken) -> Self {
        Self(token)
    }

    /// The guarded token.
    #[must_use]
    pub fn token(&self) -> &CancellationToken {
        &self.0
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_waiting_task_wakes_on_cancel() {
        let token = CancellationToken::new();
        let waiter = tokio::spawn({
            let token = token.clone();
            async move { token.cancelled().await }
        });
        tokio::task::yield_now().await;
        token.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("woken")
            .expect("no panic");
    }

    #[test]
    fn dropping_the_guard_cancels() {
        let guard = CancelOnDrop::new(CancellationToken::new());
        let token = guard.token().clone();
        drop(guard);
        assert!(token.is_cancelled());
    }
}
