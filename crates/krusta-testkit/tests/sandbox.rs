//! `krusta_testkit::sandbox` reports a failed `destroy` without hiding a check's own panic.

#![expect(clippy::expect_used, reason = "tests fail loudly on errors")]

use std::future::Future;
use std::pin::Pin;

use krusta_core::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta_core::id::SandboxId;
use krusta_core::{Error, Result};

type Fut<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// A sandbox whose commands all exit with 1, whose files are all missing and whose
/// `destroy` always fails.
struct Broken(SandboxId);

impl Sandbox for Broken {
    fn id(&self) -> &SandboxId {
        &self.0
    }
    fn exec<'a, 'b, 'c>(&'a self, _: &'b ExecRequest) -> Fut<'c, ExecOutput>
    where
        'a: 'c,
        'b: 'c,
    {
        Box::pin(async {
            Ok(ExecOutput {
                exit_code: Some(1),
                stdout: String::new(),
                stderr: String::new(),
            })
        })
    }
    fn write_file<'a, 'b, 'c, 'd>(&'a self, _: &'b str, _: &'c [u8]) -> Fut<'d, ()>
    where
        'a: 'd,
        'b: 'd,
        'c: 'd,
    {
        Box::pin(async { Ok(()) })
    }
    fn read_file<'a, 'b, 'c>(&'a self, path: &'b str) -> Fut<'c, Vec<u8>>
    where
        'a: 'c,
        'b: 'c,
    {
        Box::pin(async move { Err(Error::not_found("file", path)) })
    }
    fn destroy<'a, 'b>(&'a self) -> Fut<'b, ()>
    where
        'a: 'b,
    {
        Box::pin(async { Err(Error::backend("destroy is broken")) })
    }
}

struct Provider;

impl SandboxProvider for Provider {
    fn create<'a, 'b, 'c>(&'a self, _: &'b SandboxSpec) -> Fut<'c, Box<dyn Sandbox>>
    where
        'a: 'c,
        'b: 'c,
    {
        Box::pin(async {
            let id = SandboxId::try_from("broken").expect("SandboxId::try_from");
            Ok(Box::new(Broken(id)) as Box<dyn Sandbox>)
        })
    }
}

/// The panic message of `check` run on its own task.
async fn panic_message<F>(check: F) -> String
where
    F: Future<Output = ()> + Send + 'static,
{
    let panic = tokio::spawn(check)
        .await
        .expect_err("check passed")
        .into_panic();
    match panic.downcast::<String>() {
        Ok(message) => *message,
        Err(panic) => (*panic.downcast::<&str>().expect("string panic")).to_owned(),
    }
}

#[tokio::test]
async fn destroy_error_does_not_hide_the_check_panic() {
    let message = panic_message(async {
        krusta_testkit::sandbox::exec_returns_output_and_exit_code(&Provider).await;
    })
    .await;
    assert!(
        !message.contains("destroy"),
        "the destroy error hid the check's panic: {message}"
    );
}

#[tokio::test]
async fn destroy_error_fails_a_passing_check() {
    let message = panic_message(async {
        krusta_testkit::sandbox::missing_file_is_not_found(&Provider).await;
    })
    .await;
    assert!(message.contains("destroy is broken"), "{message}");
}
