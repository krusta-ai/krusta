//! The `krusta new` templates against this checkout: each one compiles without warnings, and
//! the basic one serves an agent and Studio under `krusta dev`.
//!
//! Ignored by default because the first run compiles the whole server and model stack
//! (about a minute). CI runs them in the `templates` job:
//! `cargo test -p krusta-cli --test templates -- --ignored`.

// Test code: helpers outside `#[test]` functions may panic, and the timings are printed
// so the dev-loop budget is visible in CI logs.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr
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
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(200)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.get(9..12)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_owned();
    Some((status, body))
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
    let addr: SocketAddr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let log = project.join("dev.log");
    let mut dev = Command::new(KRUSTA)
        .args(["dev", "--addr", &addr.to_string()])
        .current_dir(&project)
        .env("CARGO_TARGET_DIR", target_dir())
        // Building the provider only reads the key; no model call is made.
        .env("ANTHROPIC_API_KEY", "test-key-not-used")
        .env_remove("KRUSTA_API_KEY")
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();

    let result = std::panic::catch_unwind(|| {
        let cold = wait_for_log(&log, "started; ready", 1, Duration::from_secs(900));
        assert_eq!(get(addr, "/v1/health").unwrap().0, 200);
        assert_eq!(get(addr, "/studio/").unwrap().0, 200);
        let (status, agents) = get(addr, "/v1/agents").unwrap();
        assert_eq!(status, 200);
        assert!(agents.contains("\"assistant\""), "{agents}");
        assert!(agents.contains("A helpful assistant."), "{agents}");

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
