//! `krusta dev`: build, run, watch, restart.

use std::convert::Infallible;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use krusta_core::Result;
use krusta_core::app::{ENV_ADDR, ENV_MODE, ENV_PROJECT_DIR, RunMode};

use crate::args::{DevArgs, Open};
use crate::cargo;
use crate::project::Project;
use crate::watch::{Change, Snapshot};

/// How often files are checked.
const POLL: Duration = Duration::from_millis(300);
/// Wait after a change so that an editor's burst of writes becomes one restart.
const DEBOUNCE: Duration = Duration::from_millis(100);
/// How long to wait for `/v1/health` after a start.
const READY_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the app gets to shut down after SIGTERM before it is killed.
const STOP_GRACE: Duration = Duration::from_secs(5);

/// Work that changes have asked for and that has not been done yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Pending {
    /// The running app is up to date.
    Nothing,
    /// Restart the binary already built.
    Restart,
    /// Rebuild, then restart. Cleared only by a successful build.
    Rebuild,
}

impl Pending {
    /// Adds a change: the larger need wins.
    fn with(self, change: Change) -> Self {
        let need = match change {
            Change::Config => Self::Restart,
            Change::Rust => Self::Rebuild,
        };
        self.max(need)
    }
}

/// Runs the dev loop until the process is interrupted. It never returns `Ok`: the
/// `Infallible` success type says so in the signature.
pub(crate) fn run(mut project: Project, args: &DevArgs) -> Result<Infallible> {
    let target = connect_addr(args.addr);
    let studio = format!("http://{target}/studio");
    let mut snapshot = Snapshot::take(&project);
    let mut executable = build(&project, args);
    let mut pending = if executable.is_some() {
        Pending::Nothing
    } else {
        Pending::Rebuild
    };
    let mut app = None;
    if let Some(exe) = &executable {
        app = start(&project, exe, args, target, "started");
    }
    let mut opened = false;
    if app.is_some() && args.open == Open::Browser {
        open_browser(&studio);
        opened = true;
    }
    crate::say(&format!(
        "Studio: {studio}  (watching for changes, Ctrl-C to stop)"
    ));
    // Checked once, after the first start that answers, right below the Studio URL.
    let mut ui_checked = app.is_some() && report_studio_ui(target);

    loop {
        sleep(POLL);
        if let Some(status) = app.as_mut().and_then(App::exited) {
            crate::say(&format!("app exited ({status}); waiting for a change"));
            app = None;
        }
        // An app slower than the start timeout is checked once it answers.
        if app.is_some() && !ui_checked {
            ui_checked = report_studio_ui(target);
        }
        if snapshot.change_to(&Snapshot::take(&project)).is_none() {
            continue;
        }
        sleep(DEBOUNCE);
        // Compare with the state after the debounce, so edits made during it count. The
        // snapshot is taken before reading krusta.json: a write in between is then seen as
        // one more change on the next poll instead of being missed.
        let current = Snapshot::take(&project);
        let config_result = project.reload_config();
        let Some(change) = snapshot.change_to(&current) else {
            continue;
        };
        snapshot = current;
        // Accumulate: an invalid krusta.json or a failed build leaves the work pending, so a
        // Rust change is still rebuilt after a later change that only touches config.
        pending = pending.with(change);
        if let Err(err) = config_result {
            crate::say(&format!(
                "krusta.json is invalid, keeping the running app: {err}"
            ));
            continue;
        }
        match pending {
            Pending::Nothing => continue,
            Pending::Rebuild => {
                crate::say("Rust sources changed: rebuilding");
                let Some(exe) = build(&project, args) else {
                    crate::say("build failed, keeping the running app");
                    continue;
                };
                executable = Some(exe);
            }
            Pending::Restart => {
                crate::say("krusta.json or instructions changed: restarting without rebuilding");
            }
        }
        pending = Pending::Nothing;
        if let Some(exe) = &executable {
            // Stop first: the new process needs the port.
            drop(app.take());
            app = start(&project, exe, args, target, "restarted");
            if app.is_some() && args.open == Open::Browser && !opened {
                open_browser(&studio);
                opened = true;
            }
        }
    }
}

fn build(project: &Project, args: &DevArgs) -> Option<PathBuf> {
    let started = Instant::now();
    match cargo::build(project, args.profile, None) {
        Ok(exe) => {
            crate::say(&format!("built in {:.1}s", started.elapsed().as_secs_f64()));
            Some(exe)
        }
        Err(err) => {
            crate::say(&err.to_string());
            None
        }
    }
}

fn start(
    project: &Project,
    exe: &Path,
    args: &DevArgs,
    target: SocketAddr,
    verb: &str,
) -> Option<App> {
    if health_ok(target) {
        crate::say(&format!(
            "something already answers at http://{target}/v1/health (an old app?); stop it or pass --addr"
        ));
        return None;
    }
    let started = Instant::now();
    let mut app = match App::spawn(project, exe, args.addr) {
        Ok(app) => app,
        Err(err) => {
            crate::say(&format!("cannot start {}: {err}", exe.display()));
            return None;
        }
    };
    match wait_ready(target, &mut app) {
        Ready::Yes => crate::say(&format!(
            "{verb}; ready in {} ms",
            started.elapsed().as_millis()
        )),
        Ready::Exited(status) => {
            crate::say(&format!("app exited during startup ({status})"));
            return None;
        }
        Ready::TimedOut => crate::say(&format!(
            "{verb}, but GET /v1/health did not answer within {}s; is the app serving on {ENV_ADDR}?",
            READY_TIMEOUT.as_secs()
        )),
    }
    Some(app)
}

/// The running app. Dropping it stops the process: on Unix it first gets SIGTERM and
/// [`STOP_GRACE`] to shut down (so the app can delete remote sandboxes or close files, as
/// `Server::serve_from_env` returns on SIGTERM), then `Child::kill` (SIGKILL); on other
/// platforms `Child::kill` right away. If `krusta dev` itself is killed (not interrupted
/// with Ctrl-C, which reaches both), the app keeps running; the next start detects it
/// because `/v1/health` already answers.
struct App {
    child: Child,
}

impl App {
    fn spawn(project: &Project, exe: &Path, addr: SocketAddr) -> std::io::Result<Self> {
        let child = Command::new(exe)
            .current_dir(&project.root)
            .env(ENV_MODE, RunMode::Dev.as_str())
            .env(ENV_ADDR, addr.to_string())
            .env(ENV_PROJECT_DIR, &project.root)
            .stdin(Stdio::null())
            .spawn()?;
        Ok(Self { child })
    }

    /// The exit status, if the process has ended.
    fn exited(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().ok().flatten()
    }

    /// On Unix, sends SIGTERM and waits up to [`STOP_GRACE`] for the process to end.
    /// Returns whether it ended. The PID cannot have been reused: the child is not reaped
    /// before `wait`.
    fn terminate(&mut self) -> bool {
        if !cfg!(unix) {
            return false;
        }
        // `kill` from the system, so no dependency is needed for one signal.
        let sent = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        if !sent {
            return false;
        }
        let deadline = Instant::now() + STOP_GRACE;
        loop {
            if self.exited().is_some() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(25));
        }
    }
}

impl Drop for App {
    fn drop(&mut self) {
        if self.exited().is_none() && !self.terminate() {
            // `kill` fails only if the process already ended, which is the goal anyway.
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

enum Ready {
    Yes,
    Exited(ExitStatus),
    TimedOut,
}

fn wait_ready(target: SocketAddr, app: &mut App) -> Ready {
    let deadline = Instant::now() + READY_TIMEOUT;
    while Instant::now() < deadline {
        if let Some(status) = app.exited() {
            return Ready::Exited(status);
        }
        if health_ok(target) {
            return Ready::Yes;
        }
        sleep(Duration::from_millis(25));
    }
    Ready::TimedOut
}

/// What `krusta dev` says when the app's Studio has no UI. Unlike `krusta studio`, the
/// cause is the app's krusta dependency, not the `krusta` binary.
const APP_STUDIO_NOT_BUILT: &str = "the app's Studio answers 503: its krusta dependency \
was built without the Studio UI (Git dependencies cannot build it). Run `cargo xtask studio` \
in a checkout of the krusta repository and depend on that checkout with a `path` dependency \
(`krusta new --krusta-path <checkout>` writes one).";

/// Whether the app's Studio has its UI, as far as `krusta dev` can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StudioUi {
    /// The app does not answer `/v1/health`: nothing to tell yet.
    Unknown,
    /// `GET /studio/` answers anything but `503` (an app without Studio answers `404`), or
    /// does not answer.
    Built,
    /// `GET /studio/` answers `503`: the app was built without the UI (a Git dependency
    /// on krusta).
    Missing,
}

fn studio_ui(target: SocketAddr) -> StudioUi {
    if !health_ok(target) {
        StudioUi::Unknown
    } else if answers(target, "/studio/", 503) {
        StudioUi::Missing
    } else {
        StudioUi::Built
    }
}

/// Prints the hint when the app's Studio has no UI, instead of leaving the user to find
/// the "not built" page in the browser. Returns whether the check is done.
fn report_studio_ui(target: SocketAddr) -> bool {
    match studio_ui(target) {
        StudioUi::Unknown => false,
        StudioUi::Built => true,
        StudioUi::Missing => {
            crate::say(APP_STUDIO_NOT_BUILT);
            true
        }
    }
}

/// `GET /v1/health` answers `200`.
fn health_ok(target: SocketAddr) -> bool {
    answers(target, "/v1/health", 200)
}

/// `GET path` answers with `status`.
fn answers(target: SocketAddr, path: &str, status: u16) -> bool {
    let attempt = || -> std::io::Result<bool> {
        let timeout = Duration::from_millis(500);
        let mut stream = TcpStream::connect_timeout(&target, timeout)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let request = format!("GET {path} HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes())?;
        // `HTTP/1.1 200` is 12 bytes; a read may return fewer, so read until we have them.
        let mut head = Vec::with_capacity(16);
        stream.take(12).read_to_end(&mut head)?;
        let status_line = String::from_utf8_lossy(&head);
        // `HTTP/1.x NNN`: the status code is bytes 9 to 12.
        Ok(status_line.starts_with("HTTP/1.")
            && status_line.get(9..12) == Some(status.to_string().as_str()))
    };
    attempt().unwrap_or(false)
}

/// Where to connect to reach an app listening on `addr`: a wildcard address becomes
/// loopback.
pub(crate) fn connect_addr(addr: SocketAddr) -> SocketAddr {
    let ip = match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(ip, addr.port())
}

pub(crate) fn open_browser(url: &str) {
    let mut command = if cfg!(target_os = "macos") {
        Command::new("open")
    } else if cfg!(windows) {
        let mut command = Command::new("cmd");
        command.args(["/C", "start", ""]);
        command
    } else {
        Command::new("xdg-open")
    };
    let opened = command
        .arg(url)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    if opened.is_err() {
        crate::say(&format!("could not open a browser; visit {url}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_work_accumulates() {
        use Change::{Config, Rust};
        assert_eq!(Pending::Nothing.with(Config), Pending::Restart);
        assert_eq!(Pending::Nothing.with(Rust), Pending::Rebuild);
        // A Rust change stays pending through later config-only changes.
        assert_eq!(Pending::Rebuild.with(Config), Pending::Rebuild);
        assert_eq!(Pending::Restart.with(Rust), Pending::Rebuild);
    }

    #[test]
    fn wildcard_addresses_become_loopback() {
        let cases = [
            ("0.0.0.0:4111", "127.0.0.1:4111"),
            ("[::]:80", "[::1]:80"),
            ("10.0.0.2:1", "10.0.0.2:1"),
        ];
        for (addr, expected) in cases {
            assert_eq!(
                connect_addr(addr.parse().unwrap()),
                expected.parse::<SocketAddr>().unwrap()
            );
        }
    }

    #[test]
    fn health_check_reads_the_status_line() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for status in ["200 OK", "503 Service Unavailable"] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                while !request.ends_with(b"\r\n\r\n") {
                    stream.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                // One write, errors ignored: the client closes after the status line.
                let response = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
                let _ = stream.write_all(response.as_bytes());
            }
        });
        assert!(health_ok(addr));
        assert!(!health_ok(addr));
        server.join().unwrap();
        assert!(!health_ok(addr), "nothing listens any more");
    }

    /// Serves `connections` requests, each answered with the status `route` gives for its
    /// path.
    fn fake_app(
        connections: usize,
        route: fn(&str) -> &'static str,
    ) -> (SocketAddr, std::thread::JoinHandle<()>) {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for _ in 0..connections {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                while !request.ends_with(b"\r\n\r\n") {
                    stream.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                let request = String::from_utf8_lossy(&request);
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                let response = format!("HTTP/1.1 {}\r\nContent-Length: 0\r\n\r\n", route(path));
                let _ = stream.write_all(response.as_bytes());
            }
        });
        (addr, server)
    }

    #[test]
    fn studio_ui_is_missing_when_studio_answers_503() {
        let (addr, server) = fake_app(2, |path| match path {
            "/v1/health" => "200 OK",
            _ => "503 Service Unavailable",
        });
        assert_eq!(studio_ui(addr), StudioUi::Missing);
        server.join().unwrap();
    }

    #[test]
    fn studio_ui_is_built_when_studio_answers_200() {
        let (addr, server) = fake_app(2, |_| "200 OK");
        assert_eq!(studio_ui(addr), StudioUi::Built);
        server.join().unwrap();
    }

    #[test]
    fn studio_ui_is_unknown_while_the_app_is_not_healthy() {
        let (addr, server) = fake_app(1, |_| "503 Service Unavailable");
        assert_eq!(studio_ui(addr), StudioUi::Unknown);
        server.join().unwrap();
        // Nothing listens any more: still unknown, so `krusta dev` checks again later.
        assert!(!report_studio_ui(addr));
    }
}
