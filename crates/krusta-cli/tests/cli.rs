//! End-to-end tests: the real `krusta` binary on a small project.
//!
//! The project is a std-only Rust binary that follows the RFC 0005 contract (reads
//! `KRUSTA_ADDR`, `KRUSTA_MODE`, `KRUSTA_PROJECT_DIR`, serves `GET /v1/health`), so these
//! tests do not depend on the Krusta server.

// Test code: helpers outside `#[test]` functions may panic, and the timings are printed
// so the dev-loop budget is visible in CI logs.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "tests fail loudly on errors; prints timings and `krusta dev` output"
)]

use std::fs;
use std::io::{BufRead, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use krusta_core::app::{AppManifest, MANIFEST_FILE};
use sha2::{Digest, Sha256};

const KRUSTA: &str = env!("CARGO_BIN_EXE_krusta");

const MAIN_RS: &str = r#"
use std::io::{Read, Write};

const VERSION: &str = "one";

fn main() {
    let addr = std::env::var("KRUSTA_ADDR").unwrap_or_else(|_| "127.0.0.1:4111".into());
    let dir = std::env::var("KRUSTA_PROJECT_DIR").unwrap_or_else(|_| ".".into());
    let mode = std::env::var("KRUSTA_MODE").unwrap_or_default();
    let instructions = std::fs::read_to_string(format!("{dir}/agents/a.md")).unwrap_or_default();
    let body = format!("{VERSION}|{mode}|{}", instructions.trim());
    std::fs::write(format!("{dir}/app.pid"), std::process::id().to_string()).unwrap();
    let listener = std::net::TcpListener::bind(&addr).unwrap();
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        let mut request = Vec::new();
        let mut byte = [0u8; 1];
        while !request.ends_with(b"\r\n\r\n") && stream.read(&mut byte).unwrap_or(0) == 1 {
            request.push(byte[0]);
        }
        let quit = request.starts_with(b"GET /quit ");
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        if quit {
            return;
        }
    }
}
"#;

const KRUSTA_JSON: &str = r#"{"name":"demo","agents":[{"id":"a","instructions":"agents/a.md"}]}"#;

/// A throwaway project with its own target directory.
struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "krusta-cli-e2e-{name}-{}",
            krusta_core::id::RunId::generate()
        ));
        fs::create_dir_all(dir.join("src")).unwrap();
        fs::create_dir_all(dir.join("agents")).unwrap();
        fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[workspace]\n",
        )
        .unwrap();
        fs::write(dir.join("src/main.rs"), MAIN_RS).unwrap();
        fs::write(dir.join("krusta.json"), KRUSTA_JSON).unwrap();
        fs::write(dir.join("agents/a.md"), "Be brief.\n").unwrap();
        Self {
            dir: dir.canonicalize().unwrap(),
        }
    }

    fn krusta(&self, args: &[&str]) -> Command {
        let mut command = Command::new(KRUSTA);
        command
            .args(args)
            .current_dir(&self.dir)
            .env("CARGO_TARGET_DIR", self.dir.join("target"));
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.krusta(args).output().unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn sha256_hex(path: &Path) -> String {
    use std::fmt::Write;
    Sha256::digest(fs::read(path).unwrap())
        .iter()
        .fold(String::new(), |mut hex, byte| {
            write!(hex, "{byte:02x}").unwrap();
            hex
        })
}

#[test]
fn build_writes_a_valid_bundle() {
    let project = Fixture::new("build");
    let out = project.dir.join("dist");
    let output = project.run(&["build", "--out", out.to_str().unwrap()]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        out.display().to_string()
    );

    let manifest: AppManifest =
        serde_json::from_str(&fs::read_to_string(out.join(MANIFEST_FILE)).unwrap()).unwrap();
    manifest.validate().unwrap();
    assert_eq!(manifest.name.as_str(), "demo");
    assert_eq!(manifest.version, "0.1.0");
    let paths: Vec<_> = manifest.files.iter().map(|f| f.path.as_str()).collect();
    let exe = manifest.entrypoint.as_str();
    assert!(paths.contains(&exe) && paths.contains(&"krusta.json"));
    assert!(paths.contains(&"agents/a.md"));
    for file in &manifest.files {
        let on_disk = file.path.resolve(&out);
        assert_eq!(file.sha256.as_str(), sha256_hex(&on_disk), "{}", file.path);
        assert_eq!(file.size_bytes, fs::metadata(&on_disk).unwrap().len());
    }

    // A second build replaces the previous bundle.
    fs::write(project.dir.join("agents/a.md"), "Be kind.\n").unwrap();
    let again = project.run(&["build", "--out", out.to_str().unwrap()]);
    assert!(again.status.success(), "{again:?}");
    assert_eq!(
        fs::read_to_string(out.join("agents/a.md")).unwrap(),
        "Be kind.\n"
    );

    // But never a directory that is not a bundle.
    let foreign = project.dir.join("foreign");
    fs::create_dir_all(&foreign).unwrap();
    fs::write(foreign.join("keep.txt"), "mine").unwrap();
    let refused = project.run(&["build", "--out", foreign.to_str().unwrap()]);
    assert!(!refused.status.success());
    assert_eq!(
        fs::read_to_string(foreign.join("keep.txt")).unwrap(),
        "mine"
    );
}

#[test]
fn build_fails_on_a_missing_instructions_file() {
    let project = Fixture::new("missing");
    fs::remove_file(project.dir.join("agents/a.md")).unwrap();
    let output = project.run(&["build", "--out", "dist"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("agents/a.md"));
    assert!(!project.dir.join("dist").exists());
}

#[test]
fn outside_a_project_is_an_input_error() {
    let dir = std::env::temp_dir();
    let output = Command::new(KRUSTA)
        .arg("build")
        .current_dir(&dir)
        .output()
        .unwrap();
    // The temp dir could hold a stray krusta.json from someone else; only check the code
    // when it does not.
    if !dir.join("krusta.json").exists() {
        assert_eq!(output.status.code(), Some(2), "{output:?}");
    }
    let unknown = Command::new(KRUSTA).arg("nope").output().unwrap();
    assert_eq!(unknown.status.code(), Some(2));
}

#[test]
fn help_works_on_every_command_and_no_command_is_a_usage_error() {
    let dir = std::env::temp_dir();
    for args in [
        &["help"][..],
        &["-h"],
        &["--help"],
        &["dev", "--help"],
        &["build", "--help"],
        &["build", "-h"],
        &["new", "--help"],
    ] {
        let output = Command::new(KRUSTA)
            .args(args)
            .current_dir(&dir)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("Usage:"),
            "{args:?}: {output:?}"
        );
    }

    let bare = Command::new(KRUSTA).current_dir(&dir).output().unwrap();
    assert_eq!(bare.status.code(), Some(2), "{bare:?}");
    assert!(bare.stdout.is_empty(), "{bare:?}");
    assert!(String::from_utf8_lossy(&bare.stderr).contains("Usage:"));
}

/// Writes an executable shell script.
#[cfg(unix)]
fn script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// A toolchain that misbehaves is not the user's mistake: exit 1, not the usage code 2.
#[cfg(unix)]
#[test]
fn tool_failures_are_not_usage_errors() {
    let project = Fixture::new("tools");
    // `cargo metadata` is real; `cargo build` succeeds without building anything and
    // reports `$FAKE_EXE` as the binary when it is set.
    let cargo = project.dir.join("fake-cargo");
    script(
        &cargo,
        r#"if [ "$1" = build ]; then
  if [ -n "$FAKE_EXE" ]; then
    printf '{"reason":"compiler-artifact","target":{"name":"demo","kind":["bin"]},"executable":"%s"}\n' "$FAKE_EXE"
  fi
  exit 0
fi
unset RUSTC
exec "$REAL_CARGO" "$@""#,
    );
    let real_cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());

    let no_binary = project
        .krusta(&["build", "--out", "dist"])
        .env("CARGO", &cargo)
        .env("REAL_CARGO", &real_cargo)
        .output()
        .unwrap();
    assert_eq!(no_binary.status.code(), Some(1), "{no_binary:?}");
    assert!(String::from_utf8_lossy(&no_binary.stderr).contains("did not report a binary"));

    // A binary is reported, but `rustc -vV` prints no host triple.
    let exe = project.dir.join("demo-bin");
    fs::write(&exe, "").unwrap();
    let rustc = project.dir.join("fake-rustc");
    script(&rustc, "exit 0");
    let no_host = project
        .krusta(&["build", "--out", "dist"])
        .env("CARGO", &cargo)
        .env("REAL_CARGO", &real_cargo)
        .env("FAKE_EXE", &exe)
        .env("RUSTC", &rustc)
        .output()
        .unwrap();
    assert_eq!(no_host.status.code(), Some(1), "{no_host:?}");
    assert!(String::from_utf8_lossy(&no_host.stderr).contains("host triple"));
    assert!(!project.dir.join("dist").exists());
}

/// Body of `GET <path>`, if the server answers.
fn get(addr: SocketAddr, path: &str) -> Option<String> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(200)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
}

fn wait_for_body(addr: SocketAddr, expected: &str, timeout: Duration) -> Duration {
    let started = Instant::now();
    let mut last = None;
    while started.elapsed() < timeout {
        last = get(addr, "/v1/health");
        if last.as_deref() == Some(expected) {
            return started.elapsed();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("expected {expected:?} within {timeout:?}, last answer {last:?}");
}

/// Waits until the `krusta dev` log contains `line`.
fn wait_for_log(log: &Path, line: &str) {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(180) {
        if fs::read_to_string(log).unwrap_or_default().contains(line) {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("{line:?} not in the log");
}

/// Stops `krusta dev` and the app it runs, and returns what the CLI printed.
fn stop(mut dev: Child, addr: SocketAddr, log: &Path) -> String {
    let _ = dev.kill();
    let _ = dev.wait();
    // `krusta dev` was killed, so it could not stop the app: ask it to quit, and on Unix
    // also kill it by PID, so a failed run never leaves a process holding the port.
    let _ = get(addr, "/quit");
    #[cfg(unix)]
    if let Ok(pid) = fs::read_to_string(log.with_file_name("app.pid")) {
        let _ = Command::new("kill").args(["-9", pid.trim()]).status();
    }
    fs::read_to_string(log).unwrap_or_default()
}

#[test]
fn dev_restarts_without_rebuilding_on_instructions_and_rebuilds_on_rust() {
    let project = Fixture::new("dev");
    let addr: SocketAddr = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let log = project.dir.join("dev.log");
    let dev = project
        .krusta(&["dev", "--addr", &addr.to_string()])
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();

    let result = std::panic::catch_unwind(|| {
        let cold = wait_for_body(addr, "one|dev|Be brief.", Duration::from_secs(180));

        fs::write(project.dir.join("agents/a.md"), "Be kind.\n").unwrap();
        let restart = wait_for_body(addr, "one|dev|Be kind.", Duration::from_secs(10));

        let main_rs = MAIN_RS.replace("\"one\"", "\"two\"");
        fs::write(project.dir.join("src/main.rs"), main_rs).unwrap();
        let rebuild = wait_for_body(addr, "two|dev|Be kind.", Duration::from_secs(180));
        eprintln!("cold start {cold:?}, instructions restart {restart:?}, rebuild {rebuild:?}");

        // A failed build keeps the running app.
        fs::write(
            project.dir.join("src/main.rs"),
            "fn main() { syntax error }",
        )
        .unwrap();
        wait_for_log(&log, "build failed, keeping the running app");
        assert_eq!(get(addr, "/v1/health").as_deref(), Some("two|dev|Be kind."));

        // A Rust change made together with an invalid krusta.json is not lost: it is
        // rebuilt once krusta.json is fixed, even though that last change is config only.
        fs::write(project.dir.join("krusta.json"), "{ not json").unwrap();
        fs::write(
            project.dir.join("src/main.rs"),
            MAIN_RS.replace("\"one\"", "\"three\""),
        )
        .unwrap();
        wait_for_log(&log, "krusta.json is invalid, keeping the running app");
        assert_eq!(get(addr, "/v1/health").as_deref(), Some("two|dev|Be kind."));
        std::thread::sleep(Duration::from_millis(500));
        fs::write(project.dir.join("krusta.json"), KRUSTA_JSON).unwrap();
        wait_for_body(addr, "three|dev|Be kind.", Duration::from_secs(180));
    });
    let output = stop(dev, addr, &log);
    if let Err(panic) = result {
        eprintln!("krusta dev output:\n{output}");
        std::panic::resume_unwind(panic);
    }
    assert!(output.contains("restarting without rebuilding"), "{output}");
    assert!(
        output.contains("Rust sources changed: rebuilding"),
        "{output}"
    );
}

/// Code added to `MAIN_RS` so the app appends `term` to `term.log` when it gets SIGTERM.
/// std-only: the handler only calls `write` and `_exit`, which are async-signal-safe.
#[cfg(unix)]
const TRAP_SIGTERM_RS: &str = r#"
static TERM_FD: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);

extern "C" {
    fn signal(signum: i32, handler: extern "C" fn(i32)) -> usize;
    fn write(fd: i32, buf: *const std::ffi::c_void, count: usize) -> isize;
    fn _exit(status: i32) -> !;
}

extern "C" fn on_sigterm(_: i32) {
    let fd = TERM_FD.load(std::sync::atomic::Ordering::SeqCst);
    unsafe {
        write(fd, b"term\n".as_ptr().cast(), 5);
        _exit(0);
    }
}

fn trap_sigterm(dir: &str) {
    use std::os::fd::IntoRawFd;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(format!("{dir}/term.log"))
        .unwrap();
    TERM_FD.store(file.into_raw_fd(), std::sync::atomic::Ordering::SeqCst);
    unsafe {
        signal(15, on_sigterm);
    }
}
"#;

#[cfg(unix)]
#[test]
fn dev_stops_the_app_with_sigterm_before_restarting_it() {
    let project = Fixture::new("dev-sigterm");
    let pid_line =
        r#"std::fs::write(format!("{dir}/app.pid"), std::process::id().to_string()).unwrap();"#;
    assert!(MAIN_RS.contains(pid_line));
    let main_rs = MAIN_RS.replace(pid_line, &format!("{pid_line}\n    trap_sigterm(&dir);"))
        + TRAP_SIGTERM_RS;
    fs::write(project.dir.join("src/main.rs"), main_rs).unwrap();
    let addr: SocketAddr = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let log = project.dir.join("dev.log");
    let dev = project
        .krusta(&["dev", "--addr", &addr.to_string()])
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();

    let result = std::panic::catch_unwind(|| {
        wait_for_body(addr, "one|dev|Be brief.", Duration::from_secs(180));
        fs::write(project.dir.join("agents/a.md"), "Be kind.\n").unwrap();
        wait_for_body(addr, "one|dev|Be kind.", Duration::from_secs(20));
        let term = fs::read_to_string(project.dir.join("term.log")).unwrap_or_default();
        assert_eq!(term, "term\n", "the old app did not get SIGTERM");
    });
    let output = stop(dev, addr, &log);
    if let Err(panic) = result {
        eprintln!("krusta dev output:\n{output}");
        std::panic::resume_unwind(panic);
    }
}

/// A `krusta studio` process, killed when dropped so a failing test leaves nothing running.
struct Studio(Child);

impl Drop for Studio {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts `krusta studio` on a free port with `args` and returns it with the address it
/// prints, waiting at most 30 s for that line.
fn start_studio(args: &[&str]) -> (Studio, SocketAddr) {
    let (studio, addr, _) = start_studio_with_lines(args);
    (studio, addr)
}

/// [`start_studio`], also returning the stderr lines printed after the URL line.
fn start_studio_with_lines(
    args: &[&str],
) -> (Studio, SocketAddr, std::sync::mpsc::Receiver<String>) {
    let mut child = Command::new(KRUSTA)
        .args(["studio", "--addr", "127.0.0.1:0"])
        .args(args)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let studio = Studio(child);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        // Reads every line (decoded lossily), so later lines never block the process on a
        // full pipe.
        let mut stderr = std::io::BufReader::new(stderr);
        let mut line = Vec::new();
        while stderr.read_until(b'\n', &mut line).unwrap_or(0) > 0 {
            let text = String::from_utf8_lossy(&line).trim_end().to_owned();
            let _ = tx.send(text);
            line.clear();
        }
    });
    let line = rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let url = line
        .split_whitespace()
        .find(|word| word.starts_with("http://"))
        .unwrap_or_else(|| panic!("no URL in {line:?}"));
    let addr = url
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    (studio, addr, rx)
}

/// The whole response (status line, headers and body) to `GET path`.
fn get_raw(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn studio_serves_the_ui_for_remote_servers() {
    let (_studio, addr) = start_studio(&["--server", "https://agents.example.com"]);
    let index = get_raw(addr, "/traces/abc");
    let lower = index.to_ascii_lowercase();
    // 200 with the built UI, 503 with the "not built" page; both carry the policy.
    assert!(
        index.starts_with("HTTP/1.1 200") || index.starts_with("HTTP/1.1 503"),
        "{index}"
    );
    assert!(
        lower.contains("connect-src 'self' https://agents.example.com;"),
        "{index}"
    );
    if index.starts_with("HTTP/1.1 200") {
        assert!(
            index.contains(r#"content="https://agents.example.com/v1""#),
            "{index}"
        );
    }
    let missing = get_raw(addr, "/v1/agents");
    assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
}

#[test]
fn studio_warns_in_the_terminal_when_the_ui_is_not_built() {
    let (_studio, addr, lines) = start_studio_with_lines(&[]);
    let index = get_raw(addr, "/");
    // The lines printed at startup. `krusta studio` prints them all synchronously as it
    // starts listening, so one second of silence means it has printed everything.
    let mut printed = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let Ok(line) = lines.recv_timeout(Duration::from_secs(1)) else {
            break;
        };
        printed.push(line);
    }
    let warning = printed.iter().find(|line| line.contains("not built"));
    if index.starts_with("HTTP/1.1 503") {
        let warning = warning.unwrap_or_else(|| panic!("no warning in {printed:?}"));
        assert!(warning.contains("cargo xtask studio"), "{warning}");
    } else {
        assert!(index.starts_with("HTTP/1.1 200"), "{index}");
        assert_eq!(warning, None, "a warning although the UI is built");
    }
}

#[test]
fn studio_serves_under_a_base_path() {
    let (_studio, addr) = start_studio(&["--base-path", "/tools/studio"]);
    let index = get_raw(addr, "/tools/studio/traces");
    assert!(
        index.starts_with("HTTP/1.1 200") || index.starts_with("HTTP/1.1 503"),
        "{index}"
    );
    let outside = get_raw(addr, "/traces");
    assert!(outside.starts_with("HTTP/1.1 404"), "{outside}");
}

#[test]
fn studio_rejects_a_bad_server_url_as_usage_error() {
    let output = Command::new(KRUSTA)
        .args(["studio", "--server", "ftp://agents.example.com"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("server URL"), "{stderr}");
}

/// Waits up to `limit` for the process to exit and returns its status.
fn wait_exit(studio: &mut Studio, limit: Duration) -> std::process::ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = studio.0.try_wait().unwrap() {
            return status;
        }
        assert!(
            started.elapsed() < limit,
            "krusta studio still runs after {limit:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(unix)]
fn sigterm(studio: &Studio) {
    let status = Command::new("kill")
        .args(["-TERM", &studio.0.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

/// Without a handler `SIGTERM` kills the process by signal, which is not a success.
#[cfg(unix)]
#[test]
fn studio_stops_on_sigterm() {
    let (mut studio, _) = start_studio(&[]);
    sigterm(&studio);
    let status = wait_exit(&mut studio, Duration::from_secs(5));
    assert!(status.success(), "{status:?}");
}

/// A client that never finishes its request cannot keep Studio from stopping.
#[cfg(unix)]
#[test]
fn studio_stops_despite_a_stuck_connection() {
    let (mut studio, addr) = start_studio(&[]);
    let mut stuck = TcpStream::connect(addr).unwrap();
    stuck.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n").unwrap();
    std::thread::sleep(Duration::from_millis(100));
    // A request that reaches the server proves it accepted the stuck connection's peer.
    assert!(get_raw(addr, "/").starts_with("HTTP/1.1"));
    let started = Instant::now();
    sigterm(&studio);
    // The grace period is 5 s: the stuck connection holds the server that long, no longer.
    let status = wait_exit(&mut studio, Duration::from_secs(9));
    assert!(status.success(), "{status:?}");
    assert!(
        started.elapsed() >= Duration::from_secs(4),
        "stopped after {:?}: the stuck connection was not open",
        started.elapsed()
    );
    drop(stuck);
}
