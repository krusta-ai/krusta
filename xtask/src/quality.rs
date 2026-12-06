//! `cargo xtask quality`: every quality gate in one command, with machine-readable output.
//!
//! Blocking checks fail the command (and CI). Tools that are not installed are reported as
//! `skipped`, or as failures with `--strict` (used in CI).

use std::process::{Command, ExitCode};
use std::time::Instant;

use serde::Serialize;

/// Version of the JSON report format. Bump on breaking changes.
const REPORT_VERSION: u32 = 1;
/// Lines of output kept for a failed check.
const OUTPUT_TAIL_LINES: usize = 60;

#[derive(Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Status {
    Pass,
    Fail,
    Skipped,
}

#[derive(Serialize)]
struct CheckResult {
    name: &'static str,
    status: Status,
    /// Whether a failure fails the run. Every check blocks today; the field stays because
    /// version 1 of the report has it.
    blocking: bool,
    command: String,
    duration_ms: u128,
    /// Last lines of output, only for failed or skipped checks.
    #[serde(skip_serializing_if = "String::is_empty")]
    output: String,
}

#[derive(Serialize)]
struct Report {
    version: u32,
    ok: bool,
    checks: Vec<CheckResult>,
}

struct Check {
    name: &'static str,
    program: &'static str,
    args: &'static [&'static str],
    env: &'static [(&'static str, &'static str)],
    /// External tool that must be installed (for example `cargo-deny` or `pnpm`).
    requires: Option<&'static str>,
}

/// The checks, in order. The pnpm checks come first: `vite build` writes
/// `crates/krusta-studio/assets/`, which clippy, test and doc then embed.
const CHECKS: &[Check] = &[
    Check {
        name: "studio-deps",
        program: "pnpm",
        args: &["install", "--frozen-lockfile"],
        env: &[],
        requires: Some("pnpm"),
    },
    Check {
        name: "studio",
        program: "pnpm",
        args: &["--dir", "ui", "run", "check"],
        env: &[],
        requires: Some("pnpm"),
    },
    // Lints spec/openapi/v1.yaml with Redocly (rules in redocly.yaml). Installed by
    // `studio-deps` (root package.json).
    Check {
        name: "openapi",
        program: "pnpm",
        args: &["run", "lint:openapi"],
        env: &[
            ("REDOCLY_TELEMETRY", "off"),
            ("REDOCLY_SUPPRESS_UPDATE_NOTICE", "true"),
        ],
        requires: Some("pnpm"),
    },
    Check {
        name: "fmt",
        program: "cargo",
        args: &["fmt", "--all", "--check"],
        env: &[],
        requires: None,
    },
    Check {
        name: "clippy",
        program: "cargo",
        args: &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--",
            "-D",
            "warnings",
        ],
        env: &[],
        requires: None,
    },
    Check {
        name: "test",
        program: "cargo",
        args: &["test", "--workspace", "--all-features"],
        env: &[],
        requires: None,
    },
    Check {
        name: "doc",
        program: "cargo",
        args: &["doc", "--workspace", "--no-deps", "--all-features"],
        env: &[("RUSTDOCFLAGS", "-D warnings")],
        requires: None,
    },
    Check {
        name: "schema",
        program: "cargo",
        args: &["xtask", "schema", "--check"],
        env: &[],
        requires: None,
    },
    Check {
        name: "deny",
        program: "cargo",
        args: &["deny", "--all-features", "check"],
        env: &[],
        requires: Some("cargo-deny"),
    },
    Check {
        name: "machete",
        program: "cargo-machete",
        args: &[],
        env: &[],
        requires: Some("cargo-machete"),
    },
];

pub(crate) fn run(json: bool, strict: bool) -> ExitCode {
    let root = crate::workspace_root();
    let checks: Vec<CheckResult> = CHECKS
        .iter()
        .map(|check| {
            if !json {
                eprintln!("==> {}", check.name);
            }
            run_check(check, &root, strict)
        })
        .collect();
    let ok = !checks
        .iter()
        .any(|c| c.blocking && c.status == Status::Fail);
    let report = Report {
        version: REPORT_VERSION,
        ok,
        checks,
    };

    if json {
        match serde_json::to_string_pretty(&report) {
            Ok(text) => println!("{text}"),
            Err(err) => {
                eprintln!("cannot serialize the quality report: {err}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        print_human(&report);
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn run_check(check: &Check, root: &std::path::Path, strict: bool) -> CheckResult {
    let command = format!("{} {}", check.program, check.args.join(" "));
    let started = Instant::now();
    let result = |status, output: String| CheckResult {
        name: check.name,
        status,
        blocking: true,
        command: command.clone(),
        duration_ms: started.elapsed().as_millis(),
        output,
    };

    if let Some(tool) = check.requires.filter(|tool| !is_installed(tool)) {
        let message = format!("{tool} is not installed: {}", install_hint(tool));
        return result(
            if strict {
                Status::Fail
            } else {
                Status::Skipped
            },
            message,
        );
    }

    let output = Command::new(check.program)
        .args(check.args)
        .envs(check.env.iter().copied())
        .current_dir(root)
        .output();
    match output {
        Ok(out) if out.status.success() => result(Status::Pass, String::new()),
        Ok(out) => {
            let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
            result(Status::Fail, tail(&text, OUTPUT_TAIL_LINES))
        }
        Err(err) => result(Status::Fail, format!("could not start `{command}`: {err}")),
    }
}

/// How to install a required tool.
fn install_hint(tool: &str) -> String {
    match tool {
        "pnpm" => "install Node.js 22.12+ and run `corepack enable`".to_owned(),
        _ => format!("cargo install {tool} --locked"),
    }
}

fn is_installed(tool: &str) -> bool {
    Command::new(tool)
        .arg("--version")
        .output()
        .is_ok_and(|out| out.status.success())
}

fn tail(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

fn print_human(report: &Report) {
    println!();
    for check in &report.checks {
        let status = match check.status {
            Status::Pass => "pass",
            Status::Fail => "FAIL",
            Status::Skipped => "skip",
        };
        println!(
            "{status:>4}  {:<11} {:>7} ms  {}",
            check.name, check.duration_ms, check.command
        );
        if check.status != Status::Pass && !check.output.is_empty() {
            for line in check.output.lines() {
                println!("        {line}");
            }
        }
    }
    println!(
        "\n{}",
        if report.ok {
            "quality: ok"
        } else {
            "quality: FAILED"
        }
    );
}
