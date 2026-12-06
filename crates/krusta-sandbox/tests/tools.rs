//! The tools against local processes confined to a temporary workspace root.

// Test helpers outside `#[test]` functions panic on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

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
#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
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
async fn scripts_live_outside_the_root_and_are_removed() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let run = RunId::generate();
    let shell = |code: &str| {
        call(
            &ws,
            &run,
            "execute_code",
            json!({ "language": "shell", "code": code }),
        )
    };
    shell("echo hi").await.unwrap();
    // Only this run's script and output files are in the script directory.
    let out = shell("ls -A \"$(dirname \"$0\")\"").await.unwrap();
    let names: Vec<&str> = out["stdout"].as_str().unwrap().lines().collect();
    assert_eq!(names.len(), 3, "leftover files: {names:?}");
    let left: Vec<_> = std::fs::read_dir(root.path()).unwrap().collect();
    assert!(left.is_empty(), "files in the workspace root: {left:?}");
    // Code that deletes the script directory does not break later runs.
    shell("rm -rf \"$(dirname \"$0\")\"").await.unwrap();
    let out = shell("echo again").await.unwrap();
    assert_eq!(out["stdout"], "again\n", "{out}");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn deleting_the_root_does_not_break_the_tools() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let run = RunId::generate();
    let shell = |code: &str| {
        call(
            &ws,
            &run,
            "execute_code",
            json!({ "language": "shell", "code": code }),
        )
    };
    shell("rm -rf -- \"$PWD\"").await.unwrap();
    assert!(!root.path().exists());
    let out = shell("echo hi > f && cat f && pwd").await.unwrap();
    assert_eq!(out["exit_code"], 0, "{out}");
    assert_eq!(out["stdout"], format!("hi\n{}\n", root.str()), "{out}");
    shell("rm -rf -- \"$PWD\"").await.unwrap();
    let out = call(
        &ws,
        &run,
        "write_file",
        json!({ "path": "a/b.txt", "content": "x" }),
    )
    .await
    .unwrap();
    assert_eq!(out["path"], "a/b.txt");
    let out = call(&ws, &run, "read_file", json!({ "path": "a/b.txt" }))
        .await
        .unwrap();
    assert_eq!(out["content"], "x");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn output_is_capped_inside_the_sandbox() {
    let root = TempDir::new();
    let provider = LocalProvider::default();
    let counters = Arc::clone(&provider.counters);
    let ws = Workspace::builder(Arc::new(provider))
        .root(root.str())
        .max_output_bytes(1000)
        .max_list_entries(3)
        .max_search_matches(2)
        .build()
        .unwrap();
    let run = RunId::generate();
    // 20 MB on each stream.
    let out = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell",
                "code": "head -c 20000000 /dev/zero | tr '\\0' a; \
                         head -c 20000000 /dev/zero | tr '\\0' b >&2; exit 7" }),
    )
    .await
    .unwrap();
    assert_eq!(out["stdout"].as_str().unwrap().len(), 1000);
    assert_eq!(out["stderr"].as_str().unwrap().len(), 1000);
    assert_eq!(
        (out["truncated"].clone(), out["exit_code"].clone()),
        (json!(true), json!(7))
    );
    let largest = counters.take_largest_output();
    assert!(largest <= 2002, "the provider read {largest} bytes");

    // list_dir reads a few records, not the whole tree.
    for i in 0..200 {
        std::fs::write(root.path().join(format!("file-{i:03}.txt")), "x").unwrap();
    }
    let out = call(&ws, &run, "list_dir", json!({ "path": "." }))
        .await
        .unwrap();
    assert_eq!(out["entries"].as_array().unwrap().len(), 3);
    assert_eq!(out["truncated"], true);
    let largest = counters.take_largest_output();
    assert!(largest < 200, "the provider read {largest} bytes");

    // search reads a few cut lines, however long the matching lines are.
    std::fs::create_dir(root.path().join("big")).unwrap();
    let line = format!("hit {}\n", "z".repeat(5_000_000));
    std::fs::write(root.path().join("big/long.txt"), line.repeat(3)).unwrap();
    let out = call(
        &ws,
        &run,
        "search",
        json!({ "pattern": "hit", "path": "big" }),
    )
    .await
    .unwrap();
    let matches = out["matches"].as_array().unwrap();
    assert_eq!(matches.len(), 2, "{out:.200}");
    assert_eq!(matches[0]["text"].as_str().unwrap().len(), 500);
    assert_eq!(out["truncated"], true);
    let largest = counters.take_largest_output();
    assert!(largest < 20_000, "the provider read {largest} bytes");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn timed_out_code_keeps_its_partial_output() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let run = RunId::generate();
    let started = Instant::now();
    let out = call(
        &ws,
        &run,
        "execute_code",
        json!({ "language": "shell", "code": "echo started; sleep 30", "timeout_secs": 1 }),
    )
    .await
    .unwrap();
    assert_eq!(out["timed_out"], true, "{out}");
    assert_eq!(out["exit_code"], Value::Null);
    assert_eq!(out["stdout"], "started\n");
    assert!(started.elapsed() < Duration::from_secs(10));
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_paths_do_not_depend_on_the_stderr_language() {
    let root = TempDir::new();
    let provider = LocalProvider {
        localized_stderr: true,
        ..LocalProvider::default()
    };
    let ws = Workspace::builder(Arc::new(provider))
        .root(root.str())
        .build()
        .unwrap();
    let run = RunId::generate();
    let cases = [
        ("read_file", json!({ "path": "missing.txt" })),
        ("list_dir", json!({ "path": "missing" })),
        ("search", json!({ "pattern": "x", "path": "missing" })),
    ];
    for (name, input) in cases {
        let err = call(&ws, &run, name, input.clone()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::NotFound, "`{name}` {input}: {err}");
    }
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn search_skips_fifos_and_rejects_bad_patterns() {
    let root = TempDir::new();
    let (ws, _) = workspace(&root);
    let run = RunId::generate();
    std::fs::write(root.path().join("a.txt"), "needle\n").unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(root.path().join("pipe"))
        .status()
        .unwrap();
    assert!(made.success());
    let search = call(&ws, &run, "search", json!({ "pattern": "needle" }));
    let out = tokio::time::timeout(Duration::from_secs(20), search)
        .await
        .expect("search hung on a FIFO")
        .unwrap();
    assert_eq!(
        out["matches"],
        json!([{ "path": "a.txt", "line": 1, "text": "needle" }])
    );
    let err = call(&ws, &run, "search", json!({ "pattern": "(" }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
    ws.shutdown().await.unwrap();
}

#[tokio::test]
async fn interpreter_can_be_replaced() {
    let root = TempDir::new();
    let ws = Workspace::builder(Arc::new(LocalProvider::default()))
        .root(root.str())
        .interpreter(Language::Python, ["sh"])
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
        Workspace::builder(provider()).interpreter(Language::Shell, Vec::<String>::new()),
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
