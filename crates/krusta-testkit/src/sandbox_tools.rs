//! Conformance suite for the workspace tools of `krusta-sandbox` (`execute_code`,
//! `read_file`, `write_file`, `list_dir`, `search`), driven through their JSON interface.
//!
//! The suite takes the tools as `&[Arc<dyn Tool>]` rather than a `krusta_sandbox`
//! workspace, so this crate needs no dependency on `krusta-sandbox` (which uses this crate
//! in its tests). Every check runs in the sandbox of one run id; checks use their own
//! subdirectories, so they can share it. The caller destroys the sandbox afterwards.
//!
//! Assumes a workspace root other than `/`, a POSIX `sh` with `ln`, `sleep` and `printf`,
//! and the tools' default limits or larger (files of a few bytes, 5 entries, 5 matches).

use std::sync::Arc;

use krusta_core::ErrorCode;
use krusta_core::id::{RunId, ToolCallId};
use krusta_core::tool::{Tool, ToolContext};
use serde_json::{Value, json};

/// Runs every check (shell only) in the sandbox of `run`.
pub async fn run_all(tools: &[Arc<dyn Tool>], run: &RunId) {
    tools_are_complete(tools);
    write_then_read_round_trips(tools, run).await;
    write_over_directory_is_invalid(tools, run).await;
    read_missing_is_not_found(tools, run).await;
    execute_shell_reports_output_and_exit_code(tools, run).await;
    execute_code_times_out(tools, run).await;
    escapes_are_invalid_input(tools, run).await;
    symlink_escapes_are_invalid_input(tools, run).await;
    list_dir_lists_entries(tools, run).await;
    search_finds_lines(tools, run).await;
    search_pattern_is_not_an_option(tools, run).await;
}

fn tool<'a>(tools: &'a [Arc<dyn Tool>], name: &str) -> &'a dyn Tool {
    tools
        .iter()
        .find(|t| t.spec().name.as_str() == name)
        .unwrap_or_else(|| panic!("tool `{name}` missing"))
        .as_ref()
}

fn ctx(run: &RunId) -> ToolContext {
    ToolContext::new(run.clone(), ToolCallId::generate())
}

async fn call(tools: &[Arc<dyn Tool>], run: &RunId, name: &str, input: Value) -> Value {
    tool(tools, name)
        .call(&ctx(run), input.clone())
        .await
        .unwrap_or_else(|e| panic!("`{name}` {input} failed: {e}"))
}

async fn call_err(tools: &[Arc<dyn Tool>], run: &RunId, name: &str, input: Value) -> ErrorCode {
    match tool(tools, name).call(&ctx(run), input.clone()).await {
        Ok(out) => panic!("`{name}` {input} should fail, returned {out}"),
        Err(e) => e.code(),
    }
}

async fn shell(tools: &[Arc<dyn Tool>], run: &RunId, code: &str) -> Value {
    let out = call(
        tools,
        run,
        "execute_code",
        json!({ "language": "shell", "code": code }),
    )
    .await;
    assert_eq!(out["exit_code"], 0, "shell `{code}` failed: {out}");
    out
}

/// Every tool exists with an object input schema.
pub fn tools_are_complete(tools: &[Arc<dyn Tool>]) {
    for name in [
        "execute_code",
        "read_file",
        "write_file",
        "list_dir",
        "search",
    ] {
        let spec = tool(tools, name).spec();
        assert!(!spec.description.is_empty(), "`{name}` has no description");
        assert_eq!(spec.input_schema["type"], "object", "`{name}` input schema");
    }
}

/// A file written (with new parents) reads back; paths come back relative to the root.
/// Reading a directory is `invalid_input`.
pub async fn write_then_read_round_trips(tools: &[Arc<dyn Tool>], run: &RunId) {
    let content = "olá\nmundo\n";
    let out = call(
        tools,
        run,
        "write_file",
        json!({ "path": "rt/new/dir/a.txt", "content": content }),
    )
    .await;
    assert_eq!(out["path"], "rt/new/dir/a.txt");
    assert_eq!(out["bytes_written"], content.len());
    let out = call(
        tools,
        run,
        "read_file",
        json!({ "path": "./rt/new/dir/a.txt" }),
    )
    .await;
    assert_eq!(out["path"], "rt/new/dir/a.txt");
    assert_eq!(out["content"], content);
    // Overwrite replaces the whole content.
    call(
        tools,
        run,
        "write_file",
        json!({ "path": "rt/new/dir/a.txt", "content": "x" }),
    )
    .await;
    let out = call(
        tools,
        run,
        "read_file",
        json!({ "path": "rt/new/dir/a.txt" }),
    )
    .await;
    assert_eq!(out["content"], "x");
    // Reading a directory is invalid.
    let code = call_err(tools, run, "read_file", json!({ "path": "rt/new" })).await;
    assert_eq!(code, ErrorCode::InvalidInput);
}

/// Writing over a directory is `invalid_input` and leaves it alone.
pub async fn write_over_directory_is_invalid(tools: &[Arc<dyn Tool>], run: &RunId) {
    call(
        tools,
        run,
        "write_file",
        json!({ "path": "wd/dir/a.txt", "content": "x" }),
    )
    .await;
    let code = call_err(
        tools,
        run,
        "write_file",
        json!({ "path": "wd/dir", "content": "x" }),
    )
    .await;
    assert_eq!(code, ErrorCode::InvalidInput, "writing over a directory");
    let out = call(tools, run, "list_dir", json!({ "path": "wd" })).await;
    assert_eq!(
        out["entries"],
        json!([{ "path": "wd/dir", "kind": "dir" }]),
        "the directory survives"
    );
}

/// Reading a missing file is `not_found`.
pub async fn read_missing_is_not_found(tools: &[Arc<dyn Tool>], run: &RunId) {
    let code = call_err(
        tools,
        run,
        "read_file",
        json!({ "path": "nope/missing.txt" }),
    )
    .await;
    assert_eq!(code, ErrorCode::NotFound);
}

/// Shell code runs in the workspace root; stdout, stderr and a non-zero exit come back.
pub async fn execute_shell_reports_output_and_exit_code(tools: &[Arc<dyn Tool>], run: &RunId) {
    let out = call(
        tools,
        run,
        "execute_code",
        json!({ "language": "shell", "code": "echo out; echo err >&2; exit 3" }),
    )
    .await;
    assert_eq!(out["exit_code"], 3);
    assert_eq!(out["stdout"].as_str().unwrap().trim_end(), "out");
    assert_eq!(out["stderr"].as_str().unwrap().trim_end(), "err");
    assert_eq!(out["timed_out"], false);
    assert_eq!(out["truncated"], false);
    call(
        tools,
        run,
        "write_file",
        json!({ "path": "cwd/marker.txt", "content": "here" }),
    )
    .await;
    let out = shell(tools, run, "cat cwd/marker.txt").await;
    assert_eq!(out["stdout"], "here", "code must run in the workspace root");
}

/// Code past its `timeout_secs` is killed and reported as `timed_out`.
pub async fn execute_code_times_out(tools: &[Arc<dyn Tool>], run: &RunId) {
    let started = std::time::Instant::now();
    let out = call(
        tools,
        run,
        "execute_code",
        json!({ "language": "shell", "code": "sleep 30", "timeout_secs": 2 }),
    )
    .await;
    assert_eq!(out["timed_out"], true, "{out}");
    assert_eq!(out["exit_code"], Value::Null);
    assert!(started.elapsed().as_secs() < 25, "timeout not enforced");
}

/// Paths outside the root, empty paths and NUL bytes are `invalid_input` for every tool.
pub async fn escapes_are_invalid_input(tools: &[Arc<dyn Tool>], run: &RunId) {
    for path in [
        "../etc/passwd",
        "/etc/passwd",
        "a/../../x",
        "..",
        "",
        "a\0b",
    ] {
        let cases = [
            ("read_file", json!({ "path": path })),
            ("write_file", json!({ "path": path, "content": "x" })),
            ("list_dir", json!({ "path": path })),
            ("search", json!({ "pattern": "root", "path": path })),
        ];
        for (name, input) in cases {
            let code = call_err(tools, run, name, input).await;
            assert_eq!(code, ErrorCode::InvalidInput, "`{name}` with path {path:?}");
        }
    }
    let code = call_err(tools, run, "list_dir", json!({ "path": "/etc" })).await;
    assert_eq!(code, ErrorCode::InvalidInput);
}

/// Symlinks inside the root that point outside it cannot be followed by the file tools.
pub async fn symlink_escapes_are_invalid_input(tools: &[Arc<dyn Tool>], run: &RunId) {
    shell(
        tools,
        run,
        "mkdir -p ln && ln -sfn /etc ln/etc-dir && ln -sfn /etc/passwd ln/passwd \
         && ln -sfn .. ln/up",
    )
    .await;
    let cases = [
        ("read_file", json!({ "path": "ln/passwd" })),
        ("read_file", json!({ "path": "ln/etc-dir/passwd" })),
        (
            "write_file",
            json!({ "path": "ln/etc-dir/krusta-escape", "content": "x" }),
        ),
        ("write_file", json!({ "path": "ln/passwd", "content": "x" })),
        ("list_dir", json!({ "path": "ln/etc-dir" })),
        ("search", json!({ "pattern": "root", "path": "ln/etc-dir" })),
        ("search", json!({ "pattern": "root", "path": "ln/passwd" })),
    ];
    for (name, input) in cases {
        let code = call_err(tools, run, name, input.clone()).await;
        assert_eq!(code, ErrorCode::InvalidInput, "`{name}` {input}");
    }
    // A link that stays inside the root is fine.
    call(
        tools,
        run,
        "write_file",
        json!({ "path": "ln/target.txt", "content": "in" }),
    )
    .await;
    shell(tools, run, "ln -sfn target.txt ln/inside").await;
    let out = call(tools, run, "read_file", json!({ "path": "ln/inside" })).await;
    assert_eq!(out["content"], "in");
    assert_eq!(out["path"], "ln/target.txt");
    // Listing shows links as `other` without following them.
    let out = call(
        tools,
        run,
        "list_dir",
        json!({ "path": "ln", "recursive": true }),
    )
    .await;
    let entries = out["entries"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .any(|e| e["path"] == "ln/etc-dir" && e["kind"] == "other"),
        "{out}"
    );
    assert!(
        !entries.iter().any(|e| e["path"] == "ln/etc-dir/passwd"),
        "list_dir followed a symlink: {out}"
    );
}

/// `list_dir` lists one level or the whole tree, sorted, relative to the root.
pub async fn list_dir_lists_entries(tools: &[Arc<dyn Tool>], run: &RunId) {
    for path in ["ls/a.txt", "ls/sub/b.txt"] {
        call(
            tools,
            run,
            "write_file",
            json!({ "path": path, "content": "x" }),
        )
        .await;
    }
    let out = call(tools, run, "list_dir", json!({ "path": "ls" })).await;
    assert_eq!(
        out,
        json!({ "entries": [
            { "path": "ls/a.txt", "kind": "file" },
            { "path": "ls/sub", "kind": "dir" },
        ], "truncated": false })
    );
    let out = call(
        tools,
        run,
        "list_dir",
        json!({ "path": "ls", "recursive": true }),
    )
    .await;
    let paths: Vec<&str> = out["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, ["ls/a.txt", "ls/sub", "ls/sub/b.txt"]);
    let out = call(tools, run, "list_dir", json!({ "path": "." })).await;
    assert!(
        out["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["path"] == "ls" && e["kind"] == "dir"),
        "{out}"
    );
    let code = call_err(tools, run, "list_dir", json!({ "path": "ls/a.txt" })).await;
    assert_eq!(code, ErrorCode::InvalidInput, "listing a file");
    let code = call_err(tools, run, "list_dir", json!({ "path": "ls/missing" })).await;
    assert_eq!(code, ErrorCode::NotFound);
}

/// `search` finds lines and filters by glob.
pub async fn search_finds_lines(tools: &[Arc<dyn Tool>], run: &RunId) {
    let files = [
        ("sr/one.txt", "hello\n-v flag\n"),
        ("sr/two.md", "say hello\n"),
    ];
    for (path, content) in files {
        call(
            tools,
            run,
            "write_file",
            json!({ "path": path, "content": content }),
        )
        .await;
    }
    let out = call(
        tools,
        run,
        "search",
        json!({ "pattern": "hello", "path": "sr" }),
    )
    .await;
    let mut found: Vec<(String, u64)> = out["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["path"].as_str().unwrap().to_owned(),
                m["line"].as_u64().unwrap(),
            )
        })
        .collect();
    found.sort();
    assert_eq!(
        found,
        [("sr/one.txt".to_owned(), 1), ("sr/two.md".to_owned(), 1)]
    );
    let out = call(
        tools,
        run,
        "search",
        json!({ "pattern": "hello", "path": "sr", "glob": "*.md" }),
    )
    .await;
    assert_eq!(
        out,
        json!({ "matches": [{ "path": "sr/two.md", "line": 1, "text": "say hello" }],
                "truncated": false })
    );
}

/// A pattern starting with `-` is a pattern, not a `grep` option.
pub async fn search_pattern_is_not_an_option(tools: &[Arc<dyn Tool>], run: &RunId) {
    call(
        tools,
        run,
        "write_file",
        json!({ "path": "sr/one.txt", "content": "hello\n-v flag\n" }),
    )
    .await;
    let out = call(
        tools,
        run,
        "search",
        json!({ "pattern": "-v", "path": "sr" }),
    )
    .await;
    assert_eq!(
        out["matches"],
        json!([{ "path": "sr/one.txt", "line": 2, "text": "-v flag" }])
    );
    let out = call(
        tools,
        run,
        "search",
        json!({ "pattern": "--help", "path": "sr" }),
    )
    .await;
    assert_eq!(out["matches"], json!([]));
    let out = call(
        tools,
        run,
        "search",
        json!({ "pattern": "flag", "path": "sr/one.txt" }),
    )
    .await;
    assert_eq!(out["matches"][0]["path"], "sr/one.txt");
    let code = call_err(
        tools,
        run,
        "search",
        json!({ "pattern": "x", "path": "sr/none" }),
    )
    .await;
    assert_eq!(code, ErrorCode::NotFound);
}

/// Python code runs (needs `python3` in the sandbox; not part of [`run_all`]).
pub async fn execute_python(tools: &[Arc<dyn Tool>], run: &RunId) {
    execute_prints(
        tools,
        run,
        "python",
        "import sys\nprint(6 * 7)\nsys.exit(0)\n",
    )
    .await;
}

/// JavaScript code runs (needs `node`; not part of [`run_all`]).
pub async fn execute_javascript(tools: &[Arc<dyn Tool>], run: &RunId) {
    execute_prints(tools, run, "javascript", "console.log(6 * 7);\n").await;
}

/// TypeScript code runs (needs the configured TypeScript runner; not part of [`run_all`]).
pub async fn execute_typescript(tools: &[Arc<dyn Tool>], run: &RunId) {
    execute_prints(
        tools,
        run,
        "typescript",
        "const n: number = 6 * 7;\nconsole.log(n);\n",
    )
    .await;
}

async fn execute_prints(tools: &[Arc<dyn Tool>], run: &RunId, language: &str, code: &str) {
    let out = call(
        tools,
        run,
        "execute_code",
        json!({ "language": language, "code": code }),
    )
    .await;
    assert_eq!(out["exit_code"], 0, "{language}: {out}");
    assert_eq!(
        out["stdout"].as_str().unwrap().trim_end(),
        "42",
        "{language}: {out}"
    );
}
