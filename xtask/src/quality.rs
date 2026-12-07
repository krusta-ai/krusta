//! `cargo xtask quality`: every quality gate in one command, with machine-readable output.
//!
//! Blocking checks fail the command (and CI). Tools that are not installed are reported as
//! `skipped`, or as failures with `--strict` (used in CI). A check that does not apply yet
//! (`semver` before the first release) is `skipped` with the reason, even with `--strict`.

use std::path::Path;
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
    args: Args,
    env: &'static [(&'static str, &'static str)],
    /// External tool that must be installed (for example `cargo-deny` or `pnpm`).
    requires: Option<&'static str>,
}

/// The arguments of a check.
enum Args {
    /// Always the same arguments.
    Fixed(&'static [&'static str]),
    /// Arguments that depend on the repository. An error (such as `git` failing) fails the
    /// check.
    Computed {
        /// The command as the report shows it when the check does not run, for example
        /// `cargo semver-checks`.
        label: &'static str,
        plan: fn(&Path) -> Result<Plan, String>,
    },
}

/// What a check with computed arguments does.
enum Plan {
    /// Run with these arguments.
    Run(Vec<String>),
    /// Skip, even with `--strict`: the check does not apply yet, for this reason.
    NotYet(String),
}

/// The checks, in order. The pnpm checks come first: `vite build` writes
/// `crates/krusta-studio/assets/`, which clippy, test and doc then embed.
const CHECKS: &[Check] = &[
    Check {
        name: "studio-deps",
        program: "pnpm",
        args: Args::Fixed(&["install", "--frozen-lockfile"]),
        env: &[],
        requires: Some("pnpm"),
    },
    Check {
        name: "studio",
        program: "pnpm",
        args: Args::Fixed(&["--dir", "ui", "run", "check"]),
        env: &[],
        requires: Some("pnpm"),
    },
    // Lints spec/openapi/v1.yaml with Redocly (rules in redocly.yaml). Installed by
    // `studio-deps` (root package.json).
    Check {
        name: "openapi",
        program: "pnpm",
        args: Args::Fixed(&["run", "lint:openapi"]),
        env: &[
            ("REDOCLY_TELEMETRY", "off"),
            ("REDOCLY_SUPPRESS_UPDATE_NOTICE", "true"),
        ],
        requires: Some("pnpm"),
    },
    Check {
        name: "fmt",
        program: "cargo",
        args: Args::Fixed(&["fmt", "--all", "--check"]),
        env: &[],
        requires: None,
    },
    Check {
        name: "clippy",
        program: "cargo",
        args: Args::Fixed(&[
            "clippy",
            "--workspace",
            "--all-targets",
            "--all-features",
            "--",
            "-D",
            "warnings",
        ]),
        env: &[],
        requires: None,
    },
    // Krusta's own lints (`lints/`, AGENTS.md rules 12 and 13) on library and binary code;
    // tests may block in their setup. cargo-dylint builds them with their pinned nightly
    // (rustup installs it on first use).
    Check {
        name: "lints",
        program: "cargo",
        args: Args::Fixed(&["dylint", "--all", "--", "--workspace", "--all-features"]),
        env: &[(
            "DYLINT_RUSTFLAGS",
            "-D blocking_io_in_async -D public_type_not_send_sync",
        )],
        requires: Some("cargo-dylint"),
    },
    Check {
        name: "test",
        program: "cargo",
        args: Args::Fixed(&["test", "--workspace", "--all-features"]),
        env: &[],
        requires: None,
    },
    Check {
        name: "doc",
        program: "cargo",
        args: Args::Fixed(&["doc", "--workspace", "--no-deps", "--all-features"]),
        env: &[("RUSTDOCFLAGS", "-D warnings")],
        requires: None,
    },
    Check {
        name: "schema",
        program: "cargo",
        args: Args::Fixed(&["xtask", "schema", "--check"]),
        env: &[],
        requires: None,
    },
    // No error source is a formatted string (AGENTS.md rule 31).
    Check {
        name: "error-sources",
        program: "cargo",
        args: Args::Fixed(&["xtask", "error-sources", "--check"]),
        env: &[],
        requires: None,
    },
    Check {
        name: "deny",
        program: "cargo",
        args: Args::Fixed(&["deny", "--all-features", "check"]),
        env: &[],
        requires: Some("cargo-deny"),
    },
    Check {
        name: "machete",
        program: "cargo-machete",
        args: Args::Fixed(&[]),
        env: &[],
        requires: Some("cargo-machete"),
    },
    // Every feature of every crate compiles on its own (plus no features and all features).
    // `--no-dev-deps` keeps dev-dependencies from enabling features the crate forgot to
    // declare (cargo-hack removes them from the manifests while it runs and restores them).
    // A full `--feature-powerset` is not cheap: `krusta` has 15 features (120 pairs at
    // depth 2), and `krusta-core`'s two features give nothing beyond each feature alone and
    // `--all-features`.
    Check {
        name: "features",
        program: "cargo",
        args: Args::Fixed(&[
            "hack",
            "check",
            "--workspace",
            "--exclude",
            "xtask",
            "--each-feature",
            "--no-dev-deps",
        ]),
        env: &[],
        requires: Some("cargo-hack"),
    },
    // Public API changes against the last release tag. Skipped until the first release.
    Check {
        name: "semver",
        program: "cargo",
        args: Args::Computed {
            label: "cargo semver-checks",
            plan: semver_args,
        },
        env: &[],
        requires: Some("cargo-semver-checks"),
    },
];

/// `cargo semver-checks` against the latest `vX.Y.Z` tag, the last published version (see
/// "Releases" in `docs/contributing/library-policy.md`), or [`Plan::NotYet`] when there is no
/// such tag yet. CI checks out the full history so the tags are there.
fn semver_args(root: &Path) -> Result<Plan, String> {
    // `--merged HEAD`: only releases this tree descends from, so a branch cut before the
    // newest release is not compared with items it never had.
    let tags = git(
        root,
        &[
            "tag",
            "--list",
            "v[0-9]*",
            "--merged",
            "HEAD",
            "--sort=-v:refname",
        ],
    )?;
    let Some(tag) = latest_release_tag(&tags) else {
        return Ok(Plan::NotYet(
            "no vX.Y.Z tag reachable from HEAD (none released yet, or a shallow checkout): \
             semver checks start with the first release"
                .to_owned(),
        ));
    };
    let mut args: Vec<String> = ["semver-checks", "--workspace", "--baseline-rev", tag]
        .map(str::to_owned)
        .to_vec();
    // A crate added after the release has no baseline, and cargo-semver-checks stops the
    // whole run on it: leave it out until it has been released.
    for (name, manifest) in workspace_manifests(root)? {
        if !git_has_file(root, tag, &manifest) {
            args.extend(["--exclude".to_owned(), name]);
        }
    }
    Ok(Plan::Run(args))
}

/// Runs `git` in `root` and returns its standard output.
fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(root)
        .output()
        .map_err(|err| format!("could not run `git {}`: {err}", args.join(" ")))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(format!(
            "`git {}` failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

/// Whether `path` (relative to the repository root) exists at `rev`; `false` on any git
/// error. A crate moved to another path since the release counts as new (open question).
fn git_has_file(root: &Path, rev: &str, path: &str) -> bool {
    git(root, &["cat-file", "-e", &format!("{rev}:{path}")]).is_ok()
}

/// The workspace packages, as (name, manifest path relative to `root` with `/` separators).
fn workspace_manifests(root: &Path) -> Result<Vec<(String, String)>, String> {
    let output = Command::new("cargo")
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .current_dir(root)
        .output()
        .map_err(|err| format!("could not run `cargo metadata`: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "`cargo metadata` failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout)
        .map_err(|err| format!("cannot parse `cargo metadata`: {err}"))?;
    let packages = metadata["packages"]
        .as_array()
        .ok_or("`cargo metadata` has no `packages` array")?;
    packages
        .iter()
        .map(|package| {
            let name = package["name"].as_str();
            let manifest = package["manifest_path"]
                .as_str()
                .and_then(|path| Path::new(path).strip_prefix(root).ok());
            match (name, manifest) {
                (Some(name), Some(manifest)) => Ok((
                    name.to_owned(),
                    manifest.to_string_lossy().replace('\\', "/"),
                )),
                _ => Err(format!("unexpected package in `cargo metadata`: {package}")),
            }
        })
        .collect()
}

/// The first `vX.Y.Z` tag in `git tag --sort=-v:refname` output (newest first).
fn latest_release_tag(tags: &str) -> Option<&str> {
    tags.lines().map(str::trim).find(|tag| {
        tag.strip_prefix('v').is_some_and(|version| {
            let parts: Vec<&str> = version.split('.').collect();
            parts.len() == 3
                && parts
                    .iter()
                    .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        })
    })
}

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

fn run_check(check: &Check, root: &Path, strict: bool) -> CheckResult {
    let started = Instant::now();
    let plan = match &check.args {
        Args::Fixed(args) => Ok(Plan::Run(
            args.iter().map(|arg| (*arg).to_owned()).collect(),
        )),
        Args::Computed { plan, .. } => plan(root),
    };
    let command = match (&plan, &check.args) {
        (Ok(Plan::Run(args)), _) => format!("{} {}", check.program, args.join(" ")),
        (_, Args::Computed { label, .. }) => (*label).to_owned(),
        (_, Args::Fixed(_)) => check.program.to_owned(),
    };
    let result = |status, output: String| CheckResult {
        name: check.name,
        status,
        blocking: true,
        command: command.clone(),
        duration_ms: started.elapsed().as_millis(),
        output,
    };

    // A check that does not apply yet is skipped before its tool is looked for, so that
    // `--strict` does not fail on a tool nothing would run. A planning error (git failing)
    // is reported even when the tool is missing.
    let args = match plan {
        Ok(Plan::Run(args)) => args,
        Ok(Plan::NotYet(reason)) => return result(Status::Skipped, reason),
        Err(message) => return result(Status::Fail, message),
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
        .args(&args)
        .envs(check.env.iter().copied())
        .current_dir(root)
        .output();
    match output {
        Ok(out) if out.status.success() => result(Status::Pass, String::new()),
        Ok(out) => result(
            Status::Fail,
            failure_output(&out.stdout, &out.stderr, OUTPUT_TAIL_LINES),
        ),
        Err(err) => result(Status::Fail, format!("could not start `{command}`: {err}")),
    }
}

/// How to install a required tool.
fn install_hint(tool: &str) -> String {
    match tool {
        "pnpm" => "install Node.js 22.12+ and run `corepack enable`".to_owned(),
        "cargo-dylint" => "cargo install cargo-dylint dylint-link --locked".to_owned(),
        _ => format!("cargo install {tool} --locked"),
    }
}

/// Whether the tool answers `--version`, called directly or, for a Cargo subcommand, through
/// cargo (`cargo hack --version`). Tools differ: `cargo-hack` rejects a direct
/// `cargo-hack --version`, and `cargo-machete` misreads `cargo machete --version` when run
/// under `cargo run`.
pub(crate) fn is_installed(tool: &str) -> bool {
    let answers = |command: &mut Command| {
        command
            .arg("--version")
            .output()
            .is_ok_and(|out| out.status.success())
    };
    answers(&mut Command::new(tool))
        || tool
            .strip_prefix("cargo-")
            .is_some_and(|subcommand| answers(Command::new("cargo").arg(subcommand)))
}

/// At most `lines` lines of a failed tool's output: the last lines of stderr, then the last
/// lines of stdout.
///
/// The streams are cut apart, not after concatenating them, so that one cannot push the
/// other out: cargo writes its progress (`Compiling`, `Running`) to stderr, and libtest
/// writes the failing test, its panic message and the `failures:` summary to stdout. Each
/// stream gets half of `lines`, and a stream that needs less leaves the rest to the other.
/// Stdout comes last because the test summary is what a reader needs first.
pub(crate) fn failure_output(stdout: &[u8], stderr: &[u8], lines: usize) -> String {
    let stdout = String::from_utf8_lossy(stdout);
    let stderr = String::from_utf8_lossy(stderr);
    let stdout: Vec<&str> = stdout.lines().collect();
    let stderr: Vec<&str> = stderr.lines().collect();
    let stdout_budget = lines - stderr.len().min(lines / 2);
    let stdout_kept = stdout.len().min(stdout_budget);
    let stderr_kept = stderr.len().min(lines - stdout_kept);
    stderr[stderr.len() - stderr_kept..]
        .iter()
        .chain(&stdout[stdout.len() - stdout_kept..])
        .copied()
        .collect::<Vec<_>>()
        .join("\n")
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_hint_for_cargo_dylint_names_dylint_link() {
        assert_eq!(
            install_hint("cargo-dylint"),
            "cargo install cargo-dylint dylint-link --locked"
        );
        assert_eq!(
            install_hint("cargo-deny"),
            "cargo install cargo-deny --locked"
        );
    }

    #[test]
    fn detects_installed_tools_and_cargo_subcommands() {
        assert!(is_installed("cargo"));
        // Ships with the toolchain, as `cargo-fmt` and as `cargo fmt`.
        assert!(is_installed("cargo-fmt"));
        assert!(!is_installed("cargo-krusta-does-not-exist"));
    }

    fn computed(plan: fn(&Path) -> Result<Plan, String>) -> Check {
        Check {
            name: "computed",
            program: "cargo",
            args: Args::Computed {
                label: "cargo computed",
                plan,
            },
            env: &[],
            requires: Some("cargo-krusta-does-not-exist"),
        }
    }

    #[test]
    fn not_yet_skips_with_its_reason_even_strict_and_without_the_tool() {
        let check = computed(|_| Ok(Plan::NotYet("no release yet".to_owned())));
        let result = run_check(&check, Path::new("."), true);
        assert!(result.status == Status::Skipped);
        assert_eq!(result.output, "no release yet");
        assert_eq!(result.command, "cargo computed");
    }

    #[test]
    fn a_plan_error_fails_the_check() {
        let check = Check {
            requires: None,
            ..computed(|_| Err("git failed".to_owned()))
        };
        let result = run_check(&check, Path::new("."), false);
        assert!(result.status == Status::Fail);
        assert_eq!(result.output, "git failed");
    }

    #[test]
    fn a_missing_tool_fails_a_runnable_check_only_when_strict() {
        let check = computed(|_| Ok(Plan::Run(vec!["computed".to_owned()])));
        assert!(run_check(&check, Path::new("."), true).status == Status::Fail);
        assert!(run_check(&check, Path::new("."), false).status == Status::Skipped);
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_check_keeps_stdout_when_stderr_is_long() {
        let check = Check {
            name: "noisy",
            program: "sh",
            args: Args::Fixed(&[
                "-c",
                "echo test-failure-marker; i=0; while [ $i -lt 200 ]; do echo progress >&2; i=$((i+1)); done; exit 1",
            ]),
            env: &[],
            requires: None,
        };
        let result = run_check(&check, Path::new("."), false);
        assert!(result.status == Status::Fail);
        assert!(
            result.output.contains("test-failure-marker"),
            "{}",
            result.output
        );
        assert!(result.output.lines().count() <= OUTPUT_TAIL_LINES);
    }

    #[test]
    fn failure_output_splits_the_budget_and_puts_stdout_last() {
        let numbered = |prefix: &str, count: usize| {
            (0..count)
                .map(|i| format!("{prefix}{i}"))
                .collect::<Vec<_>>()
                .join("\n")
                .into_bytes()
        };
        // Both long: half each, stderr first.
        let both = failure_output(&numbered("out", 100), &numbered("err", 100), 10);
        assert_eq!(
            both.lines().collect::<Vec<_>>(),
            [
                "err95", "err96", "err97", "err98", "err99", "out95", "out96", "out97", "out98",
                "out99"
            ]
        );
        // A short stream leaves its share to the other.
        let short_err = failure_output(&numbered("out", 100), &numbered("err", 2), 10);
        assert_eq!(short_err.lines().count(), 10);
        assert!(short_err.starts_with("err0\nerr1\nout92"));
        let short_out = failure_output(&numbered("out", 1), &numbered("err", 100), 10);
        assert_eq!(short_out.lines().count(), 10);
        assert!(short_out.starts_with("err91"));
        assert!(short_out.ends_with("err99\nout0"));
        assert_eq!(failure_output(b"", b"", 10), "");
    }

    #[test]
    fn lists_workspace_manifests_relative_to_the_root() {
        let root = crate::workspace_root();
        let manifests = workspace_manifests(&root).unwrap();
        assert!(manifests.contains(&(
            "krusta-core".to_owned(),
            "crates/krusta-core/Cargo.toml".to_owned()
        )));
        assert!(git_has_file(&root, "HEAD", "crates/krusta-core/Cargo.toml"));
        assert!(!git_has_file(
            &root,
            "HEAD",
            "crates/krusta-does-not-exist/Cargo.toml"
        ));
    }

    #[test]
    fn latest_release_tag_takes_the_first_version_tag() {
        assert_eq!(
            latest_release_tag("v0.2.0\nv0.1.1\nv0.1.0\n"),
            Some("v0.2.0")
        );
        assert_eq!(latest_release_tag("v1-rc\nvnext\nv0.1.0"), Some("v0.1.0"));
    }

    #[test]
    fn latest_release_tag_ignores_non_release_tags() {
        assert_eq!(latest_release_tag(""), None);
        assert_eq!(
            latest_release_tag("v0.1\nv0.1.0-rc.1\nrelease-1\nv.1.0"),
            None
        );
    }
}
