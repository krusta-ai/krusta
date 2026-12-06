//! `krusta dev`: build, run, watch, restart.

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

/// Runs the dev loop until the process is interrupted.
pub(crate) fn run(mut project: Project, args: &DevArgs) -> Result<()> {
    let target = connect_addr(args.addr);
    let studio = format!("http://{target}/studio");
    let mut snapshot = Snapshot::take(&project);
    let mut executable = build(&project, args);
    let mut app = None;
    let mut opened = false;
    if let Some(exe) = &executable {
        app = start(&project, exe, args, target, "started");
    }
    if app.is_some() && args.open == Open::Browser {
        open_browser(&studio);
        opened = true;
    }
    crate::say(&format!(
        "Studio: {studio}  (watching for changes, Ctrl-C to stop)"
    ));

    loop {
        sleep(POLL);
        if let Some(status) = app.as_mut().and_then(App::exited) {
            crate::say(&format!("app exited ({status}); waiting for a change"));
            app = None;
        }
        let Some(change) = snapshot.change_to(&Snapshot::take(&project)) else {
            continue;
        };
        sleep(DEBOUNCE);
        if let Err(err) = project.reload_config() {
            crate::say(&format!(
                "krusta.json is invalid, keeping the running app: {err}"
            ));
            snapshot = Snapshot::take(&project);
            continue;
        }
        snapshot = Snapshot::take(&project);
        match change {
            Change::Rust => {
                crate::say("Rust sources changed: rebuilding");
                let Some(exe) = build(&project, args) else {
                    crate::say("build failed, keeping the running app");
                    continue;
                };
                executable = Some(exe);
            }
            Change::Config => {
                crate::say("krusta.json or instructions changed: restarting without rebuilding");
            }
        }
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

/// The running app. Dropping it stops the process.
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
}

impl Drop for App {
    fn drop(&mut self) {
        if self.exited().is_none() {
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

/// `GET /v1/health` answers `200`.
pub(crate) fn health_ok(target: SocketAddr) -> bool {
    let attempt = || -> std::io::Result<bool> {
        let timeout = Duration::from_millis(500);
        let mut stream = TcpStream::connect_timeout(&target, timeout)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        write!(
            stream,
            "GET /v1/health HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n"
        )?;
        // `HTTP/1.1 200` is 12 bytes; a read may return fewer, so read until we have them.
        let mut head = Vec::with_capacity(16);
        stream.take(12).read_to_end(&mut head)?;
        let status_line = String::from_utf8_lossy(&head);
        Ok(status_line.starts_with("HTTP/1.1 200") || status_line.starts_with("HTTP/1.0 200"))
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

fn open_browser(url: &str) {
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
                let mut request = [0u8; 256];
                let _ = stream.read(&mut request).unwrap();
                write!(stream, "HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n").unwrap();
            }
        });
        assert!(health_ok(addr));
        assert!(!health_ok(addr));
        server.join().unwrap();
        assert!(!health_ok(addr), "nothing listens any more");
    }
}
