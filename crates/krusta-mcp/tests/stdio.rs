//! Stdio transport against a real child process.
//!
//! This test binary is its own MCP server: started with `KRUSTA_MCP_TEST_SERVER=1` it
//! serves [`common::TestServer`] on stdin/stdout. It has no libtest harness (libtest would
//! write to stdout), so `main` runs the checks one after the other.

#![expect(
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::panic,
    reason = "tests fail loudly on errors; prints libtest-style result lines"
)]

mod common;

use std::future::Future;
use std::time::Duration;

use common::{CANCEL_FILE_ENV, TestServer, ctx, eventually};
use krusta_core::ErrorCode;
use krusta_mcp::{McpClient, McpClientBuilder, SkipReason};
use rmcp::ServiceExt;
use serde_json::json;

const SERVER_ENV: &str = "KRUSTA_MCP_TEST_SERVER";
/// When set, the server child writes its process id to this file before serving.
const PID_FILE_ENV: &str = "KRUSTA_MCP_TEST_PID_FILE";
/// When set, the server child never answers: it reads nothing and waits to be killed.
const SILENT_ENV: &str = "KRUSTA_MCP_TEST_SILENT";

fn server(name: &str) -> McpClientBuilder {
    let exe = std::env::current_exe().unwrap();
    McpClient::builder(name)
        .stdio(exe, Vec::<String>::new())
        .env(SERVER_ENV, "1")
        // Under `cargo llvm-cov`, the server child writes its coverage profile where the
        // test does, instead of `default_*.profraw` in the crate directory.
        .env_from_parent("LLVM_PROFILE_FILE")
}

async fn call(
    client: &McpClient,
    name: &str,
    input: serde_json::Value,
) -> krusta_core::Result<serde_json::Value> {
    let tool = client
        .tools()
        .into_iter()
        .find(|tool| tool.spec().name.as_str() == name)
        .unwrap_or_else(|| panic!("no tool {name}"));
    tool.call(&ctx(), input).await
}

async fn lists_tools_with_prefix_and_schemas() {
    let client = server("calc").connect().await.unwrap();
    let mut names: Vec<_> = client
        .tools()
        .iter()
        .map(|tool| tool.spec().name.as_str().to_owned())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "calc_add",
            "calc_echo",
            "calc_env",
            "calc_fail",
            "calc_slow"
        ]
    );

    let add = client
        .tools()
        .into_iter()
        .find(|tool| tool.spec().name.as_str() == "calc_add")
        .unwrap()
        .spec();
    assert_eq!(add.description, "Adds two integers.");
    assert_eq!(add.input_schema, common::add_input_schema());
    assert_eq!(
        add.output_schema.unwrap()["properties"]["sum"]["type"],
        "integer"
    );

    // `bad.name` is not a valid ToolName: skipped, not fatal.
    let skipped = client.skipped_tools();
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].name, "bad.name");
    let SkipReason::InvalidName(err) = &skipped[0].reason else {
        panic!("expected an invalid name, got {:?}", skipped[0].reason);
    };
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    client.close().await.unwrap();
}

async fn no_prefix_keeps_server_names() {
    let client = server("calc").no_prefix().connect().await.unwrap();
    assert!(
        client
            .tools()
            .iter()
            .any(|tool| tool.spec().name.as_str() == "add")
    );
    client.close().await.unwrap();
}

async fn calls_succeed() {
    let client = server("calc").connect().await.unwrap();
    assert_eq!(
        call(&client, "calc_add", json!({"a": 2, "b": 3}))
            .await
            .unwrap(),
        json!({"sum": 5})
    );
    assert_eq!(
        call(&client, "calc_echo", json!({"text": "olá"}))
            .await
            .unwrap(),
        json!("olá")
    );
    client.close().await.unwrap();
}

async fn tool_errors_and_bad_arguments() {
    let client = server("calc").connect().await.unwrap();
    let err = call(&client, "calc_fail", json!({})).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool);
    assert!(err.message().contains("boom: disk is full"), "{err}");

    let err = call(&client, "calc_add", json!({"a": "x", "b": 1}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");

    let err = call(&client, "calc_add", json!([1, 2])).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
    client.close().await.unwrap();
}

/// A fresh path in the temporary directory, starting with `prefix`.
fn temp_file(prefix: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "krusta-mcp-{prefix}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

/// The process id a server child wrote to `pid_file`, once it is there.
#[cfg(target_os = "linux")]
async fn child_pid(pid_file: &std::path::Path) -> u32 {
    assert!(
        eventually(|| std::fs::read_to_string(pid_file).is_ok_and(|s| s.ends_with('\n'))).await,
        "the server child never wrote its pid"
    );
    let pid = std::fs::read_to_string(pid_file).unwrap();
    std::fs::remove_file(pid_file).unwrap();
    pid.trim().parse().unwrap()
}

/// Whether process `pid` still runs: it exists and is not a zombie waiting to be reaped.
/// Reads `/proc`, so the checks that use it run on Linux only.
#[cfg(target_os = "linux")]
fn running(pid: u32) -> bool {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    // `pid (comm) state ...`; `comm` may hold spaces and parentheses.
    let state = stat
        .rsplit_once(')')
        .and_then(|(_, rest)| rest.trim_start().chars().next());
    !matches!(state, Some('Z' | 'X') | None)
}

#[cfg(target_os = "linux")]
async fn connect_timeout_stops_the_child() {
    let pid_file = temp_file("pid");
    let err = server("silent")
        .env(SILENT_ENV, "1")
        .env(PID_FILE_ENV, &pid_file)
        .connect_timeout(Duration::from_millis(500))
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
    let pid = child_pid(&pid_file).await;
    assert!(
        eventually(|| !running(pid)).await,
        "the silent child {pid} still runs after the connect timed out"
    );
}

#[cfg(target_os = "linux")]
async fn dropping_the_client_stops_the_child() {
    let pid_file = temp_file("pid");
    let client = server("calc")
        .env(PID_FILE_ENV, &pid_file)
        .connect()
        .await
        .unwrap();
    let pid = child_pid(&pid_file).await;
    assert!(
        running(pid),
        "the child {pid} is not running while connected"
    );
    drop(client);
    assert!(
        eventually(|| !running(pid)).await,
        "the child {pid} still runs after the client was dropped"
    );
}

async fn call_timeout_is_timeout() {
    let cancel_file = temp_file("cancel");
    let client = server("calc")
        .env(CANCEL_FILE_ENV, &cancel_file)
        .call_timeout(Duration::from_millis(300))
        .connect()
        .await
        .unwrap();
    let err = call(&client, "calc_slow", json!({})).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
    // The server saw the request cancelled.
    assert!(
        eventually(|| std::fs::read_to_string(&cancel_file).is_ok_and(|s| s == "cancelled\n"))
            .await,
        "the server never saw the cancellation"
    );
    std::fs::remove_file(&cancel_file).unwrap();
    // The session survives a timed-out call.
    assert_eq!(
        call(&client, "calc_add", json!({"a": 1, "b": 1}))
            .await
            .unwrap(),
        json!({"sum": 2})
    );
    client.close().await.unwrap();
}

async fn child_gets_only_explicit_environment() {
    assert!(std::env::var_os("PATH").is_some());
    let client = server("calc")
        .env("GREETING", "hi")
        .connect()
        .await
        .unwrap();
    assert_eq!(
        call(&client, "calc_env", json!({"key": "GREETING"}))
            .await
            .unwrap(),
        json!("hi")
    );
    assert_eq!(
        call(&client, "calc_env", json!({"key": "PATH"}))
            .await
            .unwrap(),
        json!("<unset>")
    );
    client.close().await.unwrap();

    let client = server("calc")
        .env_from_parent("PATH")
        .connect()
        .await
        .unwrap();
    let path = std::env::var("PATH").unwrap();
    assert_eq!(
        call(&client, "calc_env", json!({"key": "PATH"}))
            .await
            .unwrap(),
        json!(path)
    );
    client.close().await.unwrap();
}

async fn refresh_and_close() {
    let client = server("calc").connect().await.unwrap();
    client.refresh().await.unwrap();
    assert_eq!(client.tools().len(), 5);
    let add = client.tools().into_iter().next().unwrap();
    client.close().await.unwrap();
    client.close().await.unwrap(); // idempotent
    let err = add.call(&ctx(), json!({"a": 1, "b": 1})).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
}

async fn missing_program_is_backend() {
    let err = McpClient::builder("nope")
        .stdio("/definitely/not/a/program", ["x"])
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
}

async fn invalid_prefix_is_invalid_input() {
    let err = server("calc")
        .prefix("my.prefix")
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    // Prefix + name longer than 64 characters: those tools are skipped.
    let client = server("calc")
        .prefix("p".repeat(60))
        .connect()
        .await
        .unwrap();
    let names: Vec<_> = client
        .tools()
        .iter()
        .map(|t| t.spec().name.as_str().to_owned())
        .collect();
    let p = "p".repeat(60);
    assert_eq!(names, [format!("{p}_add"), format!("{p}_env")]);
    let skipped = client.skipped_tools();
    assert_eq!(skipped.len(), 4);
    assert!(
        skipped
            .iter()
            .all(|tool| matches!(tool.reason, SkipReason::InvalidName(_))),
        "{skipped:?}"
    );
    client.close().await.unwrap();
}

/// Runs one check. The check is boxed: the MCP client's futures sit near clippy's
/// `large_futures` limit (16 KiB) and cross it when other crates in the build turn on more
/// features of shared dependencies.
fn run<'a>(
    name: &'a str,
    check: impl Future<Output = ()> + 'a,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + 'a>> {
    Box::pin(async move {
        print!("test {name} ... ");
        check.await;
        println!("ok");
    })
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    if std::env::var_os(SERVER_ENV).is_some() {
        if let Some(pid_file) = std::env::var_os(PID_FILE_ENV) {
            std::fs::write(pid_file, format!("{}\n", std::process::id())).unwrap();
        }
        if std::env::var_os(SILENT_ENV).is_some() {
            // Never answers `initialize`; ends only when killed.
            loop {
                std::thread::park();
            }
        }
        runtime.block_on(async {
            let server = TestServer {
                cancel_file: std::env::var_os(CANCEL_FILE_ENV).map(Into::into),
                ..TestServer::default()
            };
            let service = server.serve(rmcp::transport::stdio()).await.unwrap();
            service.waiting().await.unwrap();
        });
        return;
    }
    runtime.block_on(async {
        run(
            "lists_tools_with_prefix_and_schemas",
            lists_tools_with_prefix_and_schemas(),
        )
        .await;
        run(
            "no_prefix_keeps_server_names",
            no_prefix_keeps_server_names(),
        )
        .await;
        run("calls_succeed", calls_succeed()).await;
        run(
            "tool_errors_and_bad_arguments",
            tool_errors_and_bad_arguments(),
        )
        .await;
        run("call_timeout_is_timeout", call_timeout_is_timeout()).await;
        run(
            "child_gets_only_explicit_environment",
            child_gets_only_explicit_environment(),
        )
        .await;
        run("refresh_and_close", refresh_and_close()).await;
        run("missing_program_is_backend", missing_program_is_backend()).await;
        #[cfg(target_os = "linux")]
        {
            run(
                "connect_timeout_stops_the_child",
                connect_timeout_stops_the_child(),
            )
            .await;
            run(
                "dropping_the_client_stops_the_child",
                dropping_the_client_stops_the_child(),
            )
            .await;
        }
        #[cfg(not(target_os = "linux"))]
        for name in [
            "connect_timeout_stops_the_child",
            "dropping_the_client_stops_the_child",
        ] {
            // They read `/proc` to see whether the child still runs.
            println!("test {name} ... ignored (Linux only)");
        }
        run(
            "invalid_prefix_is_invalid_input",
            invalid_prefix_is_invalid_input(),
        )
        .await;
    });
}
