//! `krusta studio`: serve Studio on its own, for remote Krusta servers (RFC 0005).
//!
//! One of the two commands with an async runtime (with `krusta traces`): it serves
//! `krusta_studio::Studio::router` with axum until Ctrl-C or `SIGTERM`. The settings
//! were validated while parsing the arguments. A binary built without the UI (for
//! example by `cargo install --git`) says so right after the URL, instead of leaving the
//! user to find a `503` page in the browser.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::watch;

use krusta_core::{Error, ErrorCode, Result};

use crate::args::{Open, StudioArgs};
use crate::{dev, io_error, say};

/// How long open connections may take to finish after a stop signal. Studio serves small
/// static files, so anything still open by then is stuck (or a client that never finishes
/// its request).
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Serves Studio until Ctrl-C or `SIGTERM` (or a failed listener).
pub(crate) fn run(args: &StudioArgs) -> Result<()> {
    // Static files need no worker pool; `spawn_blocking` still has its own threads.
    // Before the runtime starts: in debug builds the check reads the disk.
    let ui_built = krusta_studio::ui_built();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(io_error("cannot start the async runtime"))?;
    let result = runtime.block_on(serve(args, ui_built));
    // Do not wait long for a file read still on the blocking pool.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

async fn serve(args: &StudioArgs, ui_built: bool) -> Result<()> {
    // Before anything is printed: a signal sent once the URL shows up must be handled.
    let mut signals = Signals::install()?;
    let listener = TcpListener::bind(args.addr)
        .await
        .map_err(|err| bind_error(args, err))?;
    let addr = listener
        .local_addr()
        .map_err(io_error("cannot read the listening address"))?;
    let base = args.studio.base_path().trim_end_matches('/');
    let url = format!("http://{}{base}/", dev::connect_addr(addr));
    for line in startup_lines(&url, ui_built, args.studio.api_urls()) {
        say(&line);
    }
    if args.open == Open::Browser {
        dev::open_browser(&url);
    }

    let app: axum::Router = args.studio.router();
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut graceful = stop_rx;
    let serve = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = graceful.wait_for(|stop| *stop).await;
    });
    tokio::select! {
        result = serve => result.map_err(io_error("Studio stopped")),
        () = async move {
            signals.next().await;
            say("stopping");
            stop_tx.send_replace(true);
            // Open connections get a grace period; a second signal ends it at once.
            tokio::select! {
                () = tokio::time::sleep(SHUTDOWN_GRACE) => {
                    say("closing connections still open after the grace period");
                }
                () = signals.next() => {}
            }
        } => Ok(()),
    }
}

/// What `krusta studio` prints once it listens: the URL, the hint when the UI is missing
/// (right after the URL, where the user looks), then the API URLs.
fn startup_lines(url: &str, ui_built: bool, api_urls: &[String]) -> Vec<String> {
    let mut lines = vec![format!("Studio: {url}  (Ctrl-C to stop)")];
    if !ui_built {
        lines.push(krusta_studio::NOT_BUILT_HINT.to_owned());
    }
    lines.extend(api_urls.iter().map(|api| format!("server: {api}")));
    lines
}

/// Maps a bind error like `krusta-server` does: a taken port is a `conflict`.
fn bind_error(args: &StudioArgs, err: std::io::Error) -> Error {
    let message = format!("cannot listen on {}: {err}", args.addr);
    let code = match err.kind() {
        std::io::ErrorKind::AddrInUse => ErrorCode::Conflict,
        _ => ErrorCode::Backend,
    };
    Error::new(code, message).with_source(err)
}

/// The stop signals: Ctrl-C, and on Unix `SIGTERM` (how `docker stop` and process managers
/// ask a server to stop). On Unix both are installed eagerly, so the default action (exit by
/// signal) never applies once Studio is listening; elsewhere Ctrl-C is watched from the
/// first time [`Signals::next`] runs.
struct Signals {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
}

impl Signals {
    #[cfg(unix)]
    fn install() -> Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        let install = |kind: SignalKind, name: &str| {
            signal(kind).map_err(|err| {
                Error::new(
                    ErrorCode::Backend,
                    format!("cannot listen for {name}: {err}"),
                )
                .with_source(err)
            })
        };
        Ok(Self {
            interrupt: install(SignalKind::interrupt(), "Ctrl-C")?,
            terminate: install(SignalKind::terminate(), "SIGTERM")?,
        })
    }

    #[cfg(not(unix))]
    #[expect(
        clippy::unnecessary_wraps,
        reason = "same signature as the Unix version, which can fail"
    )]
    fn install() -> Result<Self> {
        Ok(Self {})
    }

    /// The next stop signal.
    #[cfg(unix)]
    async fn next(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }

    /// The next Ctrl-C. A handler that cannot be installed never completes.
    #[cfg(not(unix))]
    async fn next(&mut self) {
        if let Err(err) = tokio::signal::ctrl_c().await {
            say(&format!("cannot listen for Ctrl-C: {err}"));
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_warns_right_after_the_url_when_the_ui_is_missing() {
        let apis = vec!["/v1".to_owned()];
        let lines = startup_lines("http://127.0.0.1:4200/", false, &apis);
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("http://127.0.0.1:4200/"));
        assert_eq!(lines[1], krusta_studio::NOT_BUILT_HINT);
        assert_eq!(lines[2], "server: /v1");
    }

    #[test]
    fn startup_says_nothing_more_when_the_ui_is_built() {
        let apis = vec!["/v1".to_owned()];
        let lines = startup_lines("http://127.0.0.1:4200/", true, &apis);
        assert!(lines.iter().all(|line| !line.contains("not built")));
        assert_eq!(lines.len(), 2);
    }
}
