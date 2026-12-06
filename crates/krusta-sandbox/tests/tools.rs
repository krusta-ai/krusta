//! The tools against local processes confined to a temporary workspace root.

// Test helpers outside `#[test]` functions panic on purpose.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{LocalProvider, TempDir, has, workspace};
use krusta_core::ErrorCode;
use krusta_core::id::{RunId, ToolCallId};
use krusta_core::tool::{Tool, ToolContext};
use krusta_sandbox::{Language, Workspace};
use serde_json::{Value, json};

fn ctx(run: &RunId) -> ToolContext {
    ToolContext::new(run.clone(), ToolCallId::generate())
}

async fn call(ws: &Workspace, run: &RunId, name: &str, input: Value) -> krusta_core::Result<Value> {
    let tools = ws.tools();
    let tool = tools
        .iter()
        .find(|t| t.spec().name.as_str() == name)
        .unwrap();
    tool.call(&ctx(run), input).await
}

#[tokio::test]
#[allow(clippy::print_stderr)]
async fn conformance_suite_passes_locally() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let run = RunId::generate();
    let tools = ws.tools();
    krusta_testkit::sandbox_tools::run_all(&tools, &run).await;
    if has("python3") {
        krusta_testkit::sandbox_tools::execute_python(&tools, &run).await;
    } else {
        eprintln!("skipping python check: python3 not found");
    }
    if has("node") {
        krusta_testkit::sandbox_tools::execute_javascript(&tools, &run).await;
    } else {
        eprintln!("skipping javascript check: node not found");
    }
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn file_tools_alone_exclude_execute_code() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let names: Vec<String> = ws
        .file_tools()
        .iter()
        .map(|t| t.spec().name.as_str().to_owned())
        .collect();
    assert_eq!(names, ["read_file", "write_file", "list_dir", "search"]);
    assert_eq!(ws.tools().len(), 5);
}

#[tokio::test]
async fn escapes_touch_nothing_outside_the_root() {
    let outer = TempDir::new();
    let root_path = outer.path().join("ws");
    std::fs::create_dir(&root_path).unwrap();
    let secret = outer.path().join("secret.txt");
    std::fs::write(&secret, "top secret").unwrap();
    std::os::unix::fs::symlink(outer.path(), root_path.join("out")).unwrap();
    std::os::unix::fs::symlink(&secret, root_path.join("secret-link")).unwrap();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root_path.to_str().unwrap())
        .build()
        .unwrap();
    let run = RunId::generate();
    let secret_abs = secret.to_str().unwrap();
    let cases = [
        ("read_file", json!({ "path": "../secret.txt" })),
        ("read_file", json!({ "path": secret_abs })),
        ("read_file", json!({ "path": "out/secret.txt" })),
        ("read_file", json!({ "path": "secret-link" })),
        (
            "write_file",
            json!({ "path": "../written.txt", "content": "x" }),
        ),
        (
            "write_file",
            json!({ "path": "out/written.txt", "content": "x" }),
        ),
        (
            "write_file",
            json!({ "path": "secret-link", "content": "x" }),
        ),
        ("list_dir", json!({ "path": "out" })),
        ("search", json!({ "pattern": "secret", "path": "out" })),
        (
            "search",
            json!({ "pattern": "secret", "path": "secret-link" }),
        ),
    ];
    for (name, input) in cases {
        let err = call(&ws, &run, name, input.clone()).await.unwrap_err();
        assert_eq!(
            err.code(),
            ErrorCode::InvalidInput,
            "`{name}` {input}: {err}"
        );
    }
    assert_eq!(std::fs::read_to_string(&secret).unwrap(), "top secret");
    assert!(!outer.path().join("written.txt").exists());
    // A search of the root does not follow the links either.
    let out = call(&ws, &run, "search", json!({ "pattern": "secret" }))
        .await
        .unwrap();
    assert_eq!(out["matches"], json!([]), "{out}");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn file_size_limits_are_enforced() {
    let root = TempDir::new();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root.str())
        .max_file_bytes(8)
        .build()
        .unwrap();
    let run = RunId::generate();
    let err = call(
        &ws,
        &run,
        "write_file",
        json!({ "path": "a", "content": "123456789" }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(
        !root.path().join("a").exists(),
        "nothing written on invalid input"
    );
    call(
        &ws,
        &run,
        "write_file",
        json!({ "path": "a", "content": "12345678" }),
    )
    .await
    .unwrap();
    std::fs::write(root.path().join("big"), "123456789").unwrap();
    let err = call(&ws, &run, "read_file", json!({ "path": "big" }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    std::fs::write(root.path().join("bin"), [0xff, 0xfe]).unwrap();
    let err = call(&ws, &run, "read_file", json!({ "path": "bin" }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "not UTF-8");
    let err = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell", "code": "echo 123456789" }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "code over the limit");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn output_is_truncated_on_a_char_boundary() {
    let root = TempDir::new();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root.str())
        .max_output_bytes(5)
        .build()
        .unwrap();
    let run = RunId::generate();
    let out = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell", "code": "printf 'ééé'; printf ok >&2" }),
    )
    .await
    .unwrap();
    assert_eq!(out["stdout"], "éé");
    assert_eq!(out["stderr"], "ok");
    assert_eq!(out["truncated"], true);
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_timeout_is_capped_and_zero_is_invalid() {
    let root = TempDir::new();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root.str())
        .default_timeout(Duration::from_secs(1))
        .max_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let run = RunId::generate();
    let started = Instant::now();
    let out = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell", "code": "sleep 20", "timeout_secs": 3600 }),
    )
    .await
    .unwrap();
    assert_eq!(out["timed_out"], true);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "cap not applied"
    );
    let err = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell", "code": "true", "timeout_secs": 0 }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn list_and_search_results_are_capped() {
    let root = TempDir::new();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root.str())
        .max_list_entries(3)
        .max_search_matches(2)
        .build()
        .unwrap();
    let run = RunId::generate();
    for i in 0..5 {
        std::fs::write(root.path().join(format!("f{i}.txt")), "hit\nhit\n").unwrap();
    }
    let out = call(&ws, &run, "list_dir", json!({ "path": "." }))
        .await
        .unwrap();
    assert_eq!(out["entries"].as_array().unwrap().len(), 3);
    assert_eq!(out["truncated"], true);
    let out = call(&ws, &run, "search", json!({ "pattern": "hit" }))
        .await
        .unwrap();
    assert_eq!(out["matches"].as_array().unwrap().len(), 2);
    assert_eq!(out["truncated"], true);
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn scripts_are_removed_after_running() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let run = RunId::generate();
    call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell", "code": "echo hi" }),
    )
    .await
    .unwrap();
    let left: Vec<_> = std::fs::read_dir(root.path().join(".krusta/exec"))
        .unwrap()
        .collect();
    assert!(left.is_empty(), "script left behind: {left:?}");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn interpreter_can_be_replaced() {
    let root = TempDir::new();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root.str())
        .interpreter(Language::Python, vec!["sh".into()])
        .build()
        .unwrap();
    let run = RunId::generate();
    let out = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "python", "code": "echo sh" }),
    )
    .await
    .unwrap();
    assert_eq!(out["stdout"], "sh\n");
    ws.shutdown().await.unwrap();
}

#[test]
fn builder_rejects_bad_settings() {
    let provider = || Arc::new(LocalProvider::default());
    let bad = [
        Workspace::builder(provider()).root(""),
        Workspace::builder(provider()).root("a\0b"),
        Workspace::builder(provider()).max_file_bytes(0),
        Workspace::builder(provider()).default_timeout(Duration::ZERO),
        Workspace::builder(provider())
            .default_timeout(Duration::from_secs(10))
            .max_timeout(Duration::from_secs(5)),
        Workspace::builder(provider()).interpreter(Language::Shell, vec![]),
    ];
    for builder in bad {
        let err = builder.build().unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
}

#[tokio::test]
async fn unknown_tool_arguments_are_invalid_input() {
    let root = TempDir::new();
    let (ws, counters) = workspace(&root);
    let run = RunId::generate();
    let err = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "cobol", "code": "x" }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert_eq!(counters.created(), 0, "invalid input creates no sandbox");
    let tool: Arc<dyn Tool> = ws.tools().remove(0);
    let schema = tool.spec().input_schema.to_string();
    assert!(schema.contains("\"typescript\""), "{schema}");
}
