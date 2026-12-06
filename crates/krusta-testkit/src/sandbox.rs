//! Conformance suite for [`SandboxProvider`] and [`Sandbox`].
//!
//! Assumes a Linux image with `sh`, `echo`, `cat`, `pwd`, `printenv`, `mkdir` and `sleep`,
//! which every provider's default image has. One sandbox is created per check and always
//! destroyed, even when the check fails, so a run does not leak paid resources.

use std::collections::BTreeMap;
use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::connector::{ExecRequest, Sandbox, SandboxProvider, SandboxSpec};

/// Runs every check with sandboxes from `provider`.
pub async fn run_all(provider: &dyn SandboxProvider) {
    exec_returns_output_and_exit_code(provider).await;
    exec_is_argv_not_shell(provider).await;
    env_and_cwd_apply(provider).await;
    files_round_trip(provider).await;
    missing_file_is_not_found(provider).await;
    timeout_kills_the_command(provider).await;
    destroy_is_idempotent(provider).await;
}

fn exec(command: &[&str]) -> ExecRequest {
    ExecRequest {
        command: command.iter().map(|s| (*s).to_owned()).collect(),
        cwd: None,
        timeout: Some(Duration::from_secs(60)),
    }
}

/// Creates a sandbox, runs `check`, then destroys it whatever happened.
async fn with_sandbox<F>(provider: &dyn SandboxProvider, spec: SandboxSpec, check: F)
where
    F: for<'a> FnOnce(
        &'a dyn Sandbox,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>,
{
    use futures_util::FutureExt;
    let sandbox = provider.create(&spec).await.unwrap();
    let outcome = std::panic::AssertUnwindSafe(check(sandbox.as_ref()))
        .catch_unwind()
        .await;
    sandbox.destroy().await.unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// stdout, stderr and the exit code come back, the output byte for byte; non-zero is not
/// an error.
pub async fn exec_returns_output_and_exit_code(provider: &dyn SandboxProvider) {
    with_sandbox(provider, SandboxSpec::default(), |sb| {
        Box::pin(async move {
            let out = sb.exec(&exec(&["echo", "olá"])).await.unwrap();
            assert_eq!(out.exit_code, Some(0));
            assert_eq!(out.stdout.trim_end(), "olá");
            let out = sb
                .exec(&exec(&["sh", "-c", "echo oops >&2; exit 3"]))
                .await
                .unwrap();
            assert_eq!(out.exit_code, Some(3));
            assert_eq!(out.stderr.trim_end(), "oops");
            // Byte for byte: no newline added to output that does not end with one.
            let out = sb
                .exec(&exec(&["sh", "-c", "printf out; printf err >&2"]))
                .await
                .unwrap();
            assert_eq!(out.exit_code, Some(0));
            assert_eq!(out.stdout, "out");
            assert_eq!(out.stderr, "err");
        })
    })
    .await;
}

/// Arguments reach the program unchanged: no shell expansion.
pub async fn exec_is_argv_not_shell(provider: &dyn SandboxProvider) {
    with_sandbox(provider, SandboxSpec::default(), |sb| {
        Box::pin(async move {
            let out = sb
                .exec(&exec(&["echo", "$HOME", "a  b", "it's"]))
                .await
                .unwrap();
            assert_eq!(out.stdout.trim_end(), "$HOME a  b it's");
        })
    })
    .await;
}

/// The spec's `env` and the request's `cwd` apply.
pub async fn env_and_cwd_apply(provider: &dyn SandboxProvider) {
    let spec = SandboxSpec {
        image: None,
        env: BTreeMap::from([("KRUSTA_TEST".to_owned(), "sim".to_owned())]),
    };
    with_sandbox(provider, spec, |sb| {
        Box::pin(async move {
            let out = sb.exec(&exec(&["printenv", "KRUSTA_TEST"])).await.unwrap();
            assert_eq!(out.stdout.trim_end(), "sim");
            sb.exec(&exec(&["mkdir", "-p", "/tmp/krusta-cwd"]))
                .await
                .unwrap();
            let mut request = exec(&["pwd"]);
            request.cwd = Some("/tmp/krusta-cwd".to_owned());
            let out = sb.exec(&request).await.unwrap();
            assert_eq!(out.stdout.trim_end(), "/tmp/krusta-cwd");
        })
    })
    .await;
}

/// Files written (with new parent folders) read back byte for byte.
pub async fn files_round_trip(provider: &dyn SandboxProvider) {
    with_sandbox(provider, SandboxSpec::default(), |sb| {
        Box::pin(async move {
            let bytes = [0_u8, 1, 2, 255, b'\n'];
            sb.write_file("/tmp/krusta/new/dir/data.bin", &bytes)
                .await
                .unwrap();
            assert_eq!(
                sb.read_file("/tmp/krusta/new/dir/data.bin").await.unwrap(),
                bytes
            );
            let out = sb
                .exec(&exec(&["cat", "/tmp/krusta/new/dir/data.bin"]))
                .await
                .unwrap();
            assert_eq!(out.exit_code, Some(0), "file not visible to commands");
        })
    })
    .await;
}

/// Reading a missing file is `not_found`.
pub async fn missing_file_is_not_found(provider: &dyn SandboxProvider) {
    with_sandbox(provider, SandboxSpec::default(), |sb| {
        Box::pin(async move {
            let err = sb.read_file("/tmp/does/not/exist").await.unwrap_err();
            assert_eq!(err.code(), ErrorCode::NotFound);
        })
    })
    .await;
}

/// A command past its timeout is killed: `exit_code` is `None`.
pub async fn timeout_kills_the_command(provider: &dyn SandboxProvider) {
    with_sandbox(provider, SandboxSpec::default(), |sb| {
        Box::pin(async move {
            let request = ExecRequest {
                command: vec!["sleep".into(), "30".into()],
                cwd: None,
                timeout: Some(Duration::from_secs(2)),
            };
            let started = std::time::Instant::now();
            let out = sb.exec(&request).await.unwrap();
            assert_eq!(out.exit_code, None, "timed out command has no exit code");
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "timeout not enforced"
            );
        })
    })
    .await;
}

/// `destroy` twice succeeds.
pub async fn destroy_is_idempotent(provider: &dyn SandboxProvider) {
    let sandbox = provider.create(&SandboxSpec::default()).await.unwrap();
    sandbox.destroy().await.unwrap();
    sandbox.destroy().await.unwrap();
}
