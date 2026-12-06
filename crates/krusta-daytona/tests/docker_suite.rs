//! Validates `krusta_testkit::sandbox` itself against a minimal local provider that runs
//! each sandbox as a throwaway Docker container (`docker run` / `docker exec`).
//!
//! Gated on `KRUSTA_TEST_DOCKER=1` so CI without Docker passes. Not a Daytona test: it
//! checks that the conformance suite accepts a straightforward correct implementation.

use std::process::Stdio;
use std::time::Duration;

use krusta_core::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta_core::id::SandboxId;
use krusta_core::{Error, ErrorCode, Result, async_trait};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

const DEFAULT_IMAGE: &str = "alpine:3";

struct DockerProvider;

struct DockerSandbox {
    id: SandboxId,
    container: String,
}

async fn docker(args: &[&str], stdin: Option<&[u8]>) -> Result<std::process::Output> {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(Error::backend)?;
    if let (Some(bytes), Some(mut pipe)) = (stdin, child.stdin.take()) {
        pipe.write_all(bytes).await.map_err(Error::backend)?;
    }
    child.wait_with_output().await.map_err(Error::backend)
}

fn stderr_of(out: &std::process::Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[async_trait]
impl SandboxProvider for DockerProvider {
    async fn create(&self, spec: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
        let env: Vec<String> = spec.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let mut args = vec!["run", "-d", "--rm", "--label", "krusta-test=true"];
        for pair in &env {
            args.extend(["-e", pair.as_str()]);
        }
        args.extend([
            spec.image.as_deref().unwrap_or(DEFAULT_IMAGE),
            "sleep",
            "3600",
        ]);
        let out = docker(&args, None).await?;
        if !out.status.success() {
            return Err(Error::new(ErrorCode::Backend, stderr_of(&out)));
        }
        let container = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        Ok(Box::new(DockerSandbox {
            id: SandboxId::try_from(&container[..12])?,
            container,
        }))
    }
}

#[async_trait]
impl Sandbox for DockerSandbox {
    fn id(&self) -> &SandboxId {
        &self.id
    }

    async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput> {
        let mut args = vec!["exec"];
        if let Some(cwd) = &request.cwd {
            args.extend(["-w", cwd.as_str()]);
        }
        args.push(&self.container);
        args.extend(request.command.iter().map(String::as_str));
        let run = docker(&args, None);
        let out = match request.timeout {
            Some(limit) => match tokio::time::timeout(limit, run).await {
                Ok(out) => out?,
                // Dropping the future kills the `docker exec` client; the container (and
                // whatever is left in it) dies on `destroy`.
                Err(_) => {
                    return Ok(ExecOutput {
                        exit_code: None,
                        stdout: String::new(),
                        stderr: String::new(),
                    });
                }
            },
            None => run.await?,
        };
        Ok(ExecOutput {
            exit_code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: stderr_of(&out),
        })
    }

    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
        let script = r#"mkdir -p "$(dirname "$1")" && cat > "$1""#;
        let args = [
            "exec",
            "-i",
            &self.container,
            "sh",
            "-c",
            script,
            "sh",
            path,
        ];
        let out = docker(&args, Some(bytes)).await?;
        if out.status.success() {
            Ok(())
        } else {
            Err(Error::new(ErrorCode::Backend, stderr_of(&out)))
        }
    }

    async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let script = r#"test -f "$1" || exit 44; cat "$1""#;
        let args = ["exec", &self.container, "sh", "-c", script, "sh", path];
        let out = docker(&args, None).await?;
        match out.status.code() {
            Some(0) => Ok(out.stdout),
            Some(44) => Err(Error::not_found("file", path)),
            _ => Err(Error::new(ErrorCode::Backend, stderr_of(&out))),
        }
    }

    async fn destroy(&self) -> Result<()> {
        let out = docker(&["rm", "-f", &self.container], None).await?;
        if out.status.success() || stderr_of(&out).contains("No such container") {
            Ok(())
        } else {
            Err(Error::new(ErrorCode::Backend, stderr_of(&out)))
        }
    }
}

#[tokio::test]
#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
async fn conformance_suite_accepts_a_docker_sandbox() {
    if std::env::var("KRUSTA_TEST_DOCKER").as_deref() != Ok("1") {
        eprintln!("skipping Docker suite validation: set KRUSTA_TEST_DOCKER=1 to run it");
        return;
    }
    tokio::time::timeout(
        Duration::from_secs(300),
        krusta_testkit::sandbox::run_all(&DockerProvider),
    )
    .await
    .expect("suite finished in time");
}
