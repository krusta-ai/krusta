//! `krusta studio`: serve Studio on its own, for remote Krusta servers (RFC 0005).
//!
//! The one command with an async runtime: it serves `krusta_studio::Studio::router` with
//! axum until Ctrl-C or `SIGTERM`. The settings were validated while parsing the arguments.

use tokio::net::TcpListener;

use krusta_core::Result;

use crate::args::{Open, StudioArgs};
use crate::{dev, io_error, say};

/// Serves Studio until Ctrl-C or `SIGTERM` (or a failed listener).
pub(crate) fn run(args: &StudioArgs) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(io_error("cannot start the async runtime"))?;
    runtime.block_on(serve(args))
}

async fn serve(args: &StudioArgs) -> Result<()> {
    let context = format!("cannot listen on {}", args.addr);
    let listener = TcpListener::bind(args.addr)
        .await
        .map_err(io_error(&context))?;
    let addr = listener
        .local_addr()
        .map_err(io_error("cannot read the listening address"))?;
    let base = args.studio.base_path().trim_end_matches('/');
    // An unspecified address (0.0.0.0, a container) is reachable on loopback too: print a
    // URL that opens.
    let shown = if addr.ip().is_unspecified() {
        std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), addr.port())
    } else {
        addr
    };
    let url = format!("http://{shown}{base}/");
    say(&format!("Studio: {url}  (Ctrl-C to stop)"));
    for api in args.studio.api_urls() {
        say(&format!("server: {api}"));
    }
    if args.open == Open::Browser {
        dev::open_browser(&url);
    }
    let app: axum::Router = args.studio.router();
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await
        .map_err(io_error("Studio stopped"))
}

/// Resolves on Ctrl-C, or on `SIGTERM` (how `docker stop` and process managers ask a
/// server to stop). A signal that cannot be watched is never resolved.
async fn shutdown() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
    say("stopping");
}
