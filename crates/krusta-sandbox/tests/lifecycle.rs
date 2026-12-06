//! Which calls share a sandbox, and that every sandbox gets destroyed.

// Test helpers outside `#[test]` functions panic on purpose.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{LocalProvider, TempDir};
use krusta_core::ErrorCode;
use krusta_core::id::{RunId, ThreadId, ToolCallId};
use krusta_core::tool::ToolContext;
use krusta_sandbox::{Lifecycle, Workspace};
use serde_json::json;

fn setup(
    root: &TempDir,
    lifecycle: Lifecycle,
    delay: Duration,
) -> (Workspace, Arc<common::Counters>) {
    let provider = LocalProvider {
        create_delay: delay,
        ..LocalProvider::default()
    };
    let counters = Arc::clone(&provider.counters);
    let ws = Workspace::builder(Arc::new(provider))
        .root(root.str())
        .lifecycle(lifecycle)
        .build()
        .unwrap();
    (ws, counters)
}

fn ctx(run: &RunId, thread: Option<&ThreadId>) -> ToolContext {
    let mut ctx = ToolContext::new(run.clone(), ToolCallId::generate());
    ctx.thread_id = thread.cloned();
    ctx
}

async fn touch(ws: &Workspace, ctx: &ToolContext) -> krusta_core::Result<serde_json::Value> {
    let tools = ws.file_tools();
    let list = tools
        .iter()
        .find(|t| t.spec().name.as_str() == "list_dir")
        .unwrap();
    list.call(ctx, json!({ "path": "." })).await
}

#[tokio::test]
async fn per_thread_reuses_the_sandbox_across_runs() {
    let root = TempDir::new();
    let (ws, counters) = setup(&root, Lifecycle::PerThread, Duration::ZERO);
    let thread = ThreadId::generate();
    touch(&ws, &ctx(&RunId::generate(), Some(&thread)))
        .await
        .unwrap();
    touch(&ws, &ctx(&RunId::generate(), Some(&thread)))
        .await
        .unwrap();
    assert_eq!(counters.created(), 1);
    // Another thread, and a run without a thread, get their own.
    touch(&ws, &ctx(&RunId::generate(), Some(&ThreadId::generate())))
        .await
        .unwrap();
    let lone = RunId::generate();
    touch(&ws, &ctx(&lone, None)).await.unwrap();
    touch(&ws, &ctx(&lone, None)).await.unwrap();
    assert_eq!(counters.created(), 3);
    ws.destroy_thread(&thread).await.unwrap();
    ws.destroy_run(&lone).await.unwrap();
    assert_eq!(counters.destroyed(), 2);
    // The thread's next call starts a fresh sandbox.
    touch(&ws, &ctx(&RunId::generate(), Some(&thread)))
        .await
        .unwrap();
    assert_eq!(counters.created(), 4);
    ws.shutdown().await.unwrap();
    assert_eq!(counters.destroyed(), 4);
}

#[tokio::test]
async fn per_run_does_not_share_between_runs() {
    let root = TempDir::new();
    let (ws, counters) = setup(&root, Lifecycle::PerRun, Duration::ZERO);
    let thread = ThreadId::generate();
    let first = RunId::generate();
    touch(&ws, &ctx(&first, Some(&thread))).await.unwrap();
    touch(&ws, &ctx(&first, Some(&thread))).await.unwrap();
    touch(&ws, &ctx(&RunId::generate(), Some(&thread)))
        .await
        .unwrap();
    assert_eq!(counters.created(), 2);
    ws.destroy_thread(&thread).await.unwrap();
    assert_eq!(
        counters.destroyed(),
        0,
        "per-run sandboxes are keyed by run"
    );
    ws.destroy_run(&first).await.unwrap();
    ws.destroy_run(&first).await.unwrap();
    assert_eq!(counters.destroyed(), 1);
    ws.shutdown().await.unwrap();
    assert_eq!(counters.destroyed(), 2);
}

#[tokio::test]
async fn concurrent_first_calls_create_one_sandbox() {
    let root = TempDir::new();
    let (ws, counters) = setup(&root, Lifecycle::PerThread, Duration::from_millis(200));
    let thread = ThreadId::generate();
    let calls: Vec<_> = (0..8)
        .map(|_| {
            let ws = ws.clone();
            let ctx = ctx(&RunId::generate(), Some(&thread));
            tokio::spawn(async move { touch(&ws, &ctx).await })
        })
        .collect();
    for call in calls {
        call.await.unwrap().unwrap();
    }
    assert_eq!(counters.created(), 1);
    ws.shutdown().await.unwrap();
    assert_eq!(counters.destroyed(), 1);
}

#[tokio::test]
async fn shutdown_destroys_everything_and_refuses_new_calls() {
    let root = TempDir::new();
    let (ws, counters) = setup(&root, Lifecycle::PerRun, Duration::ZERO);
    for _ in 0..3 {
        touch(&ws, &ctx(&RunId::generate(), None)).await.unwrap();
    }
    ws.shutdown().await.unwrap();
    assert_eq!((counters.created(), counters.destroyed()), (3, 3));
    let err = touch(&ws, &ctx(&RunId::generate(), None))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert_eq!(counters.created(), 3);
}

#[tokio::test]
async fn destroy_during_creation_does_not_leak() {
    let root = TempDir::new();
    let (ws, counters) = setup(&root, Lifecycle::PerRun, Duration::from_millis(300));
    let run = RunId::generate();
    let call = {
        let ws = ws.clone();
        let ctx = ctx(&run, None);
        tokio::spawn(async move { touch(&ws, &ctx).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    ws.shutdown().await.unwrap();
    // The call either won the race (and its sandbox was destroyed) or was refused.
    let _ = call.await.unwrap();
    assert_eq!(counters.created(), counters.destroyed());
}

#[tokio::test]
async fn failed_root_setup_destroys_the_sandbox() {
    let root = TempDir::new();
    let file = root.path().join("file");
    std::fs::write(&file, "x").unwrap();
    let provider = LocalProvider::default();
    let counters = Arc::clone(&provider.counters);
    let ws = Workspace::builder(Arc::new(provider))
        .root(file.join("ws").to_str().unwrap())
        .build()
        .unwrap();
    let err = touch(&ws, &ctx(&RunId::generate(), None))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert_eq!((counters.created(), counters.destroyed()), (1, 1));
}
