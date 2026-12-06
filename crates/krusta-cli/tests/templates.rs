//! The `krusta new` templates against this checkout: each one compiles without warnings, and
//! the basic one serves an agent and Studio under `krusta dev`, where a chat run shows up
//! in the trace list Studio reads.
//!
//! Ignored by default because the first run compiles the whole server and model stack
//! (about a minute). CI runs them in the `templates` job:
//! `cargo test -p krusta-cli --test templates -- --ignored`.

// Test code: helpers outside `#[test]` functions may panic, and the timings are printed
// so the dev-loop budget is visible in CI logs.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "tests fail loudly on errors; prints timings and `krusta dev` output"
)]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const KRUSTA: &str = env!("CARGO_BIN_EXE_krusta");

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

/// Shared by every template so dependencies compile once.
fn target_dir() -> PathBuf {
    repo_root().join("target").join("krusta-templates")
}

/// A fresh directory with a project made by `krusta new`.
fn new_project(template: &str) -> PathBuf {
    let parent = std::env::temp_dir().join(format!(
        "krusta-templates-{template}-{}",
        krusta_core::id::RunId::generate()
    ));
    fs::create_dir_all(&parent).unwrap();
    let output = Command::new(KRUSTA)
        .args(["new", "app", "--template", template, "--krusta-path"])
        .arg(repo_root())
        .current_dir(&parent)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    parent.join("app")
}

#[test]
#[ignore = "compiles the full server stack; run with --ignored (CI: templates job)"]
fn every_template_compiles_without_warnings() {
    for template in ["basic", "mcp", "daytona"] {
        let project = new_project(template);
        let output = Command::new(env!("CARGO"))
            .args(["check", "--quiet", "--message-format=short"])
            .current_dir(&project)
            .env("CARGO_TARGET_DIR", target_dir())
            .env("RUSTFLAGS", "-D warnings")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "template {template} does not compile:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        fs::remove_dir_all(project.parent().unwrap()).unwrap();
    }
}

fn get(addr: SocketAddr, path: &str) -> Option<(u16, String)> {
    get_with(addr, path, "")
}

/// `GET path` with extra header lines (each ending in `\r\n`).
fn get_with(addr: SocketAddr, path: &str, headers: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(200)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n{headers}Connection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.get(9..12)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_owned();
    Some((status, body))
}

/// `POST path` with a JSON body; the answer's status and body.
fn post_json(addr: SocketAddr, path: &str, body: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(200)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .ok()?;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
         Accept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.get(9..12)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_owned();
    Some((status, body))
}

/// A stand-in for Anthropic's Messages API on a free port: every request gets the
/// answer "Hello.", as one JSON message or, when the request asks to stream, as SSE.
fn fake_anthropic() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || answer_like_anthropic(stream));
        }
    });
    addr
}

fn answer_like_anthropic(mut stream: TcpStream) {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut request = Vec::new();
    let mut buf = [0; 4096];
    // The headers, then as many body bytes as `content-length` says.
    let body = loop {
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0, "connection closed before the request ended");
        request.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&request).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|l| {
                    let (name, value) = l.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            if body.len() >= length {
                break body.to_owned();
            }
        }
    };
    let request: serde_json::Value = serde_json::from_str(&body).unwrap();
    let message = serde_json::json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-sonnet-5-5",
        "content": [], "stop_reason": null, "stop_sequence": null,
        "usage": {"input_tokens": 5, "output_tokens": 0}
    });
    let (content_type, body) = if request["stream"] == true {
        let events = [
            serde_json::json!({"type": "message_start", "message": message}),
            serde_json::json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
            serde_json::json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hello."}}),
            serde_json::json!({"type": "content_block_stop", "index": 0}),
            serde_json::json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 2}}),
            serde_json::json!({"type": "message_stop"}),
        ];
        let mut sse = String::new();
        for event in &events {
            let name = event["type"].as_str().unwrap();
            for part in ["event: ", name, "\ndata: ", &event.to_string(), "\n\n"] {
                sse.push_str(part);
            }
        }
        ("text/event-stream", sse)
    } else {
        let mut message = message;
        message["content"] = serde_json::json!([{"type": "text", "text": "Hello."}]);
        message["stop_reason"] = "end_turn".into();
        message["usage"]["output_tokens"] = 2.into();
        ("application/json", message.to_string())
    };
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).unwrap();
}

/// A chat run through the API is traced, and its trace is in `GET /v1/traces`, the list
/// Studio shows, with the run's id.
fn check_chat_run_is_traced(addr: SocketAddr) {
    let input = r#"{"messages":[{"role":"user","content":[{"type":"text","text":"Hi"}]}]}"#;
    let (status, body) = post_json(addr, "/v1/agents/assistant/runs", input).unwrap();
    assert_eq!(status, 200, "{body}");
    let result: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(result["run"]["status"], "completed", "{body}");
    let run_id = result["run"]["id"].as_str().unwrap();

    // The exporter may record the trace just after the run answers.
    let started = Instant::now();
    loop {
        let (status, body) = get(addr, "/v1/traces?agent_id=assistant").unwrap();
        assert_eq!(status, 200, "{body}");
        let traces: serde_json::Value = serde_json::from_str(&body).unwrap();
        let items = traces["items"].as_array().unwrap();
        if items.iter().any(|t| t["run_id"] == run_id) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "no trace for run {run_id}: {body}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// The generated app outside `krusta dev`: refuses to start without `KRUSTA_API_KEY`, and
/// with one requires it on the API and serves no Studio.
fn check_production_defaults(project: &Path) {
    let app = target_dir().join("debug").join("app");
    let production = |command: &mut Command| {
        command
            .env_remove("KRUSTA_MODE")
            .env_remove("KRUSTA_API_KEY")
            .env("KRUSTA_PROJECT_DIR", project)
            .env("ANTHROPIC_API_KEY", "test-key-not-used");
    };

    let mut refused = Command::new(&app);
    production(&mut refused);
    let mut child = refused
        .env("KRUSTA_ADDR", free_addr().to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // An app that wrongly starts would serve forever: give it a deadline.
    let started = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > Duration::from_secs(30) {
            let _ = child.kill();
            panic!("the app started in production without KRUSTA_API_KEY");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("KRUSTA_API_KEY"),
        "{output:?}"
    );

    let addr = free_addr();
    let mut served = Command::new(&app);
    production(&mut served);
    let mut child = served
        .env("KRUSTA_API_KEY", "prod-key")
        .env("KRUSTA_ADDR", addr.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while get(addr, "/v1/health").is_none() && started.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(50));
    }
    let checks = std::panic::catch_unwind(|| {
        assert_eq!(get(addr, "/v1/health").unwrap().0, 200);
        assert_eq!(get(addr, "/studio/").unwrap().0, 404);
        assert_eq!(get(addr, "/v1/agents").unwrap().0, 401);
        let bearer = "Authorization: Bearer prod-key\r\n";
        assert_eq!(get_with(addr, "/v1/agents", bearer).unwrap().0, 200);
    });
    let _ = child.kill();
    let _ = child.wait();
    if let Err(panic) = checks {
        std::panic::resume_unwind(panic);
    }
}

fn wait_for_log(log: &Path, line: &str, count: usize, timeout: Duration) -> Duration {
    let started = Instant::now();
    while started.elapsed() < timeout {
        let text = fs::read_to_string(log).unwrap_or_default();
        if text.matches(line).count() >= count {
            return started.elapsed();
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!(
        "{line:?} x{count} not in the log:\n{}",
        fs::read_to_string(log).unwrap_or_default()
    );
}

#[test]
#[ignore = "compiles the full server stack; run with --ignored (CI: templates job)"]
fn basic_template_serves_an_agent_and_studio_under_krusta_dev() {
    let project = new_project("basic");
    let addr = free_addr();
    let anthropic = fake_anthropic();
    let log = project.join("dev.log");
    let mut dev = Command::new(KRUSTA)
        .args(["dev", "--addr", &addr.to_string()])
        .current_dir(&project)
        .env("CARGO_TARGET_DIR", target_dir())
        // The model calls go to a local stand-in, so the test needs no real key.
        .env("ANTHROPIC_API_KEY", "test-key-not-used")
        .env("ANTHROPIC_BASE_URL", format!("http://{anthropic}"))
        .env_remove("KRUSTA_API_KEY")
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();

    let result = std::panic::catch_unwind(|| {
        let cold = wait_for_log(&log, "started; ready", 1, Duration::from_secs(900));
        assert_eq!(get(addr, "/v1/health").unwrap().0, 200);
        // Studio is mounted in dev: 200 with the UI built, 503 ("not built") without it,
        // as in CI jobs that skip the Node build. Never 404 (not mounted).
        let studio = get(addr, "/studio/").unwrap().0;
        assert!(matches!(studio, 200 | 503), "/studio/ answered {studio}");
        let (status, agents) = get(addr, "/v1/agents").unwrap();
        assert_eq!(status, 200);
        assert!(agents.contains("\"assistant\""), "{agents}");
        assert!(agents.contains("A helpful assistant."), "{agents}");
        check_chat_run_is_traced(addr);

        let instructions = project.join("agents/assistant.md");
        let mut text = fs::read_to_string(&instructions).unwrap();
        text.push_str("\nAnswer in Portuguese.\n");
        fs::write(&instructions, text).unwrap();
        let restart = wait_for_log(&log, "restarted; ready", 1, Duration::from_secs(30));
        assert_eq!(get(addr, "/v1/health").unwrap().0, 200);

        let main_rs = project.join("src/main.rs");
        let code = fs::read_to_string(&main_rs).unwrap();
        fs::write(
            &main_rs,
            code.replace("Add tools here", "Add your tools here"),
        )
        .unwrap();
        let rebuild = wait_for_log(&log, "restarted; ready", 2, Duration::from_secs(300));
        eprintln!(
            "basic template: cold build and start {cold:?}, instructions restart {restart:?}, \
             Rust rebuild and restart {rebuild:?}"
        );

        check_production_defaults(&project);
    });
    let _ = dev.kill();
    let _ = dev.wait();
    // `krusta dev` was killed, so it could not stop the app: find it by its binary and
    // stop it, so no process keeps the port.
    let _ = Command::new("pkill")
        .args([
            "-f",
            &target_dir().join("debug").join("app").to_string_lossy(),
        ])
        .status();
    let output = fs::read_to_string(&log).unwrap_or_default();
    fs::remove_dir_all(project.parent().unwrap()).unwrap();
    if let Err(panic) = result {
        eprintln!("krusta dev output:\n{output}");
        std::panic::resume_unwind(panic);
    }
    assert!(output.contains("restarting without rebuilding"), "{output}");
}
