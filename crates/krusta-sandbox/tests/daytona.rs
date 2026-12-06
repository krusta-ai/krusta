//! Runs the tools conformance suite on real Daytona sandboxes.
//!
//! Skipped unless `DAYTONA_API_KEY` is set. Creates one sandbox (destroyed at the end, even
//! when a check fails), which costs a little credit.

use std::sync::Arc;

use futures_util::FutureExt;
use krusta_core::id::RunId;
use krusta_daytona::DaytonaProvider;
use krusta_sandbox::{Lifecycle, Workspace};
use krusta_testkit::sandbox_tools;

#[tokio::test]
#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
async fn tools_conform_on_daytona() {
    if std::env::var("DAYTONA_API_KEY").map_or(true, |k| k.trim().is_empty()) {
        eprintln!("skipping Daytona tools conformance: DAYTONA_API_KEY is not set");
        return;
    }
    let provider = DaytonaProvider::from_env().expect("provider from env");
    let workspace = Workspace::builder(Arc::new(provider))
        .lifecycle(Lifecycle::PerRun)
        .build()
        .expect("workspace");
    let tools = workspace.tools();
    let run = RunId::generate();
    let outcome = std::panic::AssertUnwindSafe(async {
        sandbox_tools::run_all(&tools, &run).await;
        sandbox_tools::execute_python(&tools, &run).await;
        sandbox_tools::execute_javascript(&tools, &run).await;
        sandbox_tools::execute_typescript(&tools, &run).await;
    })
    .catch_unwind()
    .await;
    workspace.shutdown().await.expect("sandbox destroyed");
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
