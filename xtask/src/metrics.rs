//! `cargo xtask metrics`: guidance metrics that never fail the build (AGENTS.md rules 24
//! and 25).
//!
//! - **coverage**: line, function and region coverage of the workspace tests, with
//!   `cargo llvm-cov`. Writes `target/metrics/lcov.info` for editors and coverage services;
//!   the raw profiles stay under `target/llvm-cov-target/`.
//! - **complexity**: the most complex functions (cognitive and cyclomatic complexity) of the
//!   `.rs` files, test code included, with `rust-code-analysis-cli`.
//! - **hotspots**: the files that are both complex and often changed: the file's cognitive
//!   complexity times the number of commits that touched it (`git log`). Start a refactor
//!   with these (rule 25).
//!
//! A section whose tool is missing or fails is reported as `skipped` or `fail` with the
//! reason; the command still exits with success.
//!
//! `--json` report (version 1): `{"version":1,"coverage":{"status","output"?,"totals"?:
//! {"lines","functions","regions"},"lcov"?},"complexity":{"status","output"?,"functions":
//! [{"file","name","line","cognitive","cyclomatic"}]},"hotspots":{"status","output"?,
//! "files":[{"file","changes","cognitive","score"}]}}`. Percentages go from 0 to 100; a
//! function's complexity leaves out the functions, closures, impls and traits nested in it.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use serde::Serialize;
use serde_json::Value;

use crate::quality::{is_installed, tail};

/// Version of the JSON report format. Bump on breaking changes.
const REPORT_VERSION: u32 = 1;
/// How many functions and files each list keeps.
const TOP: usize = 20;
/// Lines of tool output kept when a section fails.
const OUTPUT_TAIL_LINES: usize = 40;
/// Where the reports are written, relative to the workspace root.
const OUT_DIR: &str = "target/metrics";
/// The source trees measured for complexity and hotspots.
const SOURCE_DIRS: &[&str] = &["crates", "xtask"];

#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
enum Status {
    Pass,
    Fail,
    Skipped,
}

/// The outcome of one section, with the reason when it did not pass.
#[derive(Serialize, Debug)]
struct Outcome {
    status: Status,
    #[serde(skip_serializing_if = "String::is_empty")]
    output: String,
}

impl Outcome {
    fn pass() -> Self {
        Self {
            status: Status::Pass,
            output: String::new(),
        }
    }

    fn new(status: Status, output: String) -> Self {
        Self { status, output }
    }
}

#[derive(Serialize, Debug)]
struct Report {
    version: u32,
    coverage: Coverage,
    complexity: Complexity,
    hotspots: Hotspots,
}

#[derive(Serialize, Debug)]
struct Coverage {
    #[serde(flatten)]
    outcome: Outcome,
    /// Percentages of lines, functions and regions covered by the tests.
    #[serde(skip_serializing_if = "Option::is_none")]
    totals: Option<CoverageTotals>,
    /// Path of the lcov report, relative to the workspace root.
    #[serde(skip_serializing_if = "Option::is_none")]
    lcov: Option<String>,
}

/// Percentages (0 to 100) covered by the tests.
#[derive(Serialize, Debug, PartialEq)]
struct CoverageTotals {
    lines: f64,
    functions: f64,
    regions: f64,
}

#[derive(Serialize, Debug)]
struct Complexity {
    #[serde(flatten)]
    outcome: Outcome,
    /// The most complex functions, by cognitive then cyclomatic complexity.
    functions: Vec<FunctionComplexity>,
}

#[derive(Serialize, Debug, Clone, PartialEq)]
struct FunctionComplexity {
    file: String,
    name: String,
    line: u64,
    cognitive: f64,
    cyclomatic: f64,
}

#[derive(Serialize, Debug)]
struct Hotspots {
    #[serde(flatten)]
    outcome: Outcome,
    /// The files with the highest `cognitive * changes`.
    files: Vec<Hotspot>,
}

#[derive(Serialize, Debug, Clone, PartialEq)]
struct Hotspot {
    file: String,
    /// Commits that touched the file.
    changes: u64,
    /// Cognitive complexity of the whole file.
    cognitive: f64,
    score: f64,
}

/// Per-file results of `rust-code-analysis-cli`.
#[derive(Debug, Default)]
struct Analysis {
    functions: Vec<FunctionComplexity>,
    /// Cognitive complexity per file.
    files: HashMap<String, f64>,
}

/// Runs every section and prints the report (JSON with `json`). Exits with failure only when
/// `target/metrics` cannot be created or the report cannot be serialized.
pub(crate) fn run(json: bool) -> ExitCode {
    let root = crate::workspace_root();
    let out_dir = root.join(OUT_DIR);
    if let Err(err) = fs::create_dir_all(&out_dir) {
        eprintln!("cannot create {}: {err}", out_dir.display());
        return ExitCode::FAILURE;
    }

    // Progress goes to stderr, so stdout holds only the report.
    let step = |name: &str| eprintln!("==> {name}");
    step("coverage");
    let coverage = coverage(&root, &out_dir);
    step("complexity");
    let analysis = analyse(&root, &out_dir);
    step("hotspots");
    let changes = change_counts(&root);

    let (complexity, hotspots) = match analysis {
        Ok(analysis) => {
            let hotspots = match changes {
                Ok(changes) => Hotspots {
                    outcome: Outcome::pass(),
                    files: hotspots(&analysis.files, &changes),
                },
                Err(outcome) => Hotspots {
                    outcome,
                    files: Vec::new(),
                },
            };
            let complexity = Complexity {
                outcome: Outcome::pass(),
                functions: most_complex(analysis.functions),
            };
            (complexity, hotspots)
        }
        Err(outcome) => {
            let reason = format!("needs the complexity section: {}", outcome.output);
            (
                Complexity {
                    outcome,
                    functions: Vec::new(),
                },
                Hotspots {
                    outcome: Outcome::new(Status::Skipped, reason),
                    files: Vec::new(),
                },
            )
        }
    };

    let report = Report {
        version: REPORT_VERSION,
        coverage,
        complexity,
        hotspots,
    };
    if json {
        match serde_json::to_string_pretty(&report) {
            Ok(text) => println!("{text}"),
            Err(err) => {
                eprintln!("cannot serialize the metrics report: {err}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        print_human(&report);
    }
    // Guidance only: a failed section never fails the command.
    ExitCode::SUCCESS
}

/// Runs a command in `root`. A tool that is not installed is `Skipped`; one that cannot
/// start for another reason, or fails, is `Fail`.
fn run_tool(root: &Path, program: &str, args: &[&str]) -> Result<Vec<u8>, Outcome> {
    let command = format!("{program} {}", args.join(" "));
    match Command::new(program).args(args).current_dir(root).output() {
        Ok(out) if out.status.success() => Ok(out.stdout),
        Ok(out) => {
            let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
            Err(Outcome::new(
                Status::Fail,
                format!("`{command}` failed:\n{}", tail(&text, OUTPUT_TAIL_LINES)),
            ))
        }
        Err(err) => Err(Outcome::new(
            if err.kind() == std::io::ErrorKind::NotFound {
                Status::Skipped
            } else {
                Status::Fail
            },
            format!("could not start `{command}`: {err}"),
        )),
    }
}

fn coverage(root: &Path, out_dir: &Path) -> Coverage {
    let skipped = |output: String| Coverage {
        outcome: Outcome::new(Status::Skipped, output),
        totals: None,
        lcov: None,
    };
    if !is_installed("cargo-llvm-cov") {
        return skipped(
            "cargo-llvm-cov is not installed: cargo install cargo-llvm-cov --locked \
             && rustup component add llvm-tools-preview"
                .to_owned(),
        );
    }
    let lcov = out_dir.join("lcov.info");
    let summary = out_dir.join("coverage.json");
    let (Some(lcov_arg), Some(summary_arg)) = (lcov.to_str(), summary.to_str()) else {
        return Coverage {
            outcome: Outcome::new(
                Status::Fail,
                format!("{} is not valid UTF-8", out_dir.display()),
            ),
            totals: None,
            lcov: None,
        };
    };
    let steps: [&[&str]; 2] = [
        &[
            "llvm-cov",
            "--workspace",
            "--all-features",
            // A failing test still leaves coverage to report; the quality gate catches it.
            "--ignore-run-fail",
            "--lcov",
            "--output-path",
            lcov_arg,
        ],
        // Reuses the profile data of the run above.
        &[
            "llvm-cov",
            "report",
            "--json",
            "--summary-only",
            "--output-path",
            summary_arg,
        ],
    ];
    for args in steps {
        if let Err(outcome) = run_tool(root, "cargo", args) {
            return Coverage {
                outcome,
                totals: None,
                lcov: None,
            };
        }
    }
    let totals = fs::read(&summary)
        .map_err(|err| format!("cannot read {}: {err}", summary.display()))
        .and_then(|bytes| {
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|err| format!("cannot parse {}: {err}", summary.display()))
        })
        .and_then(|value| {
            coverage_totals(&value)
                .ok_or_else(|| format!("{} has no data[0].totals percentages", summary.display()))
        });
    match totals {
        Ok(totals) => Coverage {
            outcome: Outcome::pass(),
            totals: Some(totals),
            lcov: Some(format!("{OUT_DIR}/lcov.info")),
        },
        Err(message) => Coverage {
            outcome: Outcome::new(Status::Fail, message),
            totals: None,
            lcov: None,
        },
    }
}

/// Reads the totals of an llvm-cov JSON export (`data[0].totals.<kind>.percent`).
fn coverage_totals(export: &Value) -> Option<CoverageTotals> {
    let totals = export.get("data")?.get(0)?.get("totals")?;
    let percent = |kind: &str| totals.get(kind)?.get("percent")?.as_f64();
    Some(CoverageTotals {
        lines: percent("lines")?,
        functions: percent("functions")?,
        regions: percent("regions")?,
    })
}

/// Runs `rust-code-analysis-cli` over the source trees and reads its per-file JSON.
fn analyse(root: &Path, out_dir: &Path) -> Result<Analysis, Outcome> {
    let rca_dir = out_dir.join("rust-code-analysis");
    // Old results of deleted files would otherwise stay in the report.
    if rca_dir.exists() {
        fs::remove_dir_all(&rca_dir).map_err(|err| {
            Outcome::new(
                Status::Fail,
                format!("cannot clear {}: {err}", rca_dir.display()),
            )
        })?;
    }
    fs::create_dir_all(&rca_dir).map_err(|err| {
        Outcome::new(
            Status::Fail,
            format!("cannot create {}: {err}", rca_dir.display()),
        )
    })?;
    let Some(rca_arg) = rca_dir.to_str() else {
        return Err(Outcome::new(
            Status::Fail,
            format!("{} is not valid UTF-8", rca_dir.display()),
        ));
    };
    // `--include`: only Rust. The tool also measures JavaScript, such as the Studio bundle
    // that `cargo xtask studio` builds into `crates/krusta-studio/assets/`.
    let mut args = vec![
        "--metrics",
        "--output-format",
        "json",
        "--output",
        rca_arg,
        "--include",
        "*.rs",
    ];
    for dir in SOURCE_DIRS {
        args.extend(["--paths", dir]);
    }
    run_tool(root, "rust-code-analysis-cli", &args).map_err(|outcome| match outcome.status {
        Status::Skipped => Outcome::new(
            Status::Skipped,
            format!(
                "{}\ninstall it with: cargo install rust-code-analysis-cli --locked",
                outcome.output
            ),
        ),
        _ => outcome,
    })?;

    let files = json_files(&rca_dir);
    if files.is_empty() {
        return Err(Outcome::new(
            Status::Fail,
            format!(
                "rust-code-analysis-cli wrote no results to {}",
                rca_dir.display()
            ),
        ));
    }
    let mut analysis = Analysis::default();
    for path in files {
        let value = fs::read(&path)
            .map_err(|err| format!("cannot read {}: {err}", path.display()))
            .and_then(|bytes| {
                serde_json::from_slice::<Value>(&bytes)
                    .map_err(|err| format!("cannot parse {}: {err}", path.display()))
            })
            .map_err(|message| Outcome::new(Status::Fail, message))?;
        add_file(&mut analysis, &value);
    }
    Ok(analysis)
}

/// Every `.json` file under `dir`, recursively. Unreadable directories are left out.
fn json_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for path in entries.filter_map(|entry| entry.ok().map(|entry| entry.path())) {
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "json") {
                files.push(path);
            }
        }
    }
    files
}

/// Adds one file's analysis: the file's total cognitive complexity and each function.
fn add_file(analysis: &mut Analysis, unit: &Value) {
    let Some(file) = unit.get("name").and_then(Value::as_str) else {
        return;
    };
    let file = file.trim_start_matches("./").replace('\\', "/");
    if Path::new(&file).extension().is_none_or(|ext| ext != "rs") {
        return;
    }
    if let Some(cognitive) = metric(unit, "cognitive") {
        analysis.files.insert(file.clone(), cognitive);
    }
    let mut pending = vec![unit];
    while let Some(space) = pending.pop() {
        if space.get("kind").and_then(Value::as_str) == Some("function")
            && let (Some(name), Some(line), Some(cognitive), Some(cyclomatic)) = (
                space.get("name").and_then(Value::as_str),
                space.get("start_line").and_then(Value::as_u64),
                own_metric(space, "cognitive"),
                own_metric(space, "cyclomatic"),
            )
        {
            analysis.functions.push(FunctionComplexity {
                file: file.clone(),
                name: name.to_owned(),
                line,
                cognitive,
                cyclomatic,
            });
        }
        if let Some(children) = space.get("spaces").and_then(Value::as_array) {
            pending.extend(children);
        }
    }
}

/// A function's own `<name>` complexity: rust-code-analysis adds every space nested in it
/// (functions, closures, and the methods of local `impl`s and `trait`s) to its sum, so
/// theirs is taken out, or the list would count them twice.
fn own_metric(function: &Value, name: &str) -> Option<f64> {
    let nested: f64 = function
        .get("spaces")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|child| metric(child, name))
        .sum();
    metric(function, name).map(|sum| sum - nested)
}

/// `metrics.<name>.sum` of a space.
fn metric(space: &Value, name: &str) -> Option<f64> {
    space.get("metrics")?.get(name)?.get("sum")?.as_f64()
}

/// The `TOP` functions with the highest cognitive, then cyclomatic, complexity.
fn most_complex(mut functions: Vec<FunctionComplexity>) -> Vec<FunctionComplexity> {
    functions.sort_by(|a, b| {
        b.cognitive
            .total_cmp(&a.cognitive)
            .then(b.cyclomatic.total_cmp(&a.cyclomatic))
            .then_with(|| a.file.cmp(&b.file))
            .then(a.line.cmp(&b.line))
    });
    functions.truncate(TOP);
    functions
}

/// How many commits touched each `.rs` file under the source trees, from `git log`.
fn change_counts(root: &Path) -> Result<HashMap<String, u64>, Outcome> {
    let mut args = vec!["log", "--format=", "--name-only", "--no-renames", "--"];
    args.extend(SOURCE_DIRS);
    let stdout = run_tool(root, "git", &args)?;
    Ok(count_changes(&String::from_utf8_lossy(&stdout)))
}

/// Counts the `.rs` paths in `git log --format= --name-only` output.
fn count_changes(log: &str) -> HashMap<String, u64> {
    let mut counts = HashMap::new();
    for path in log
        .lines()
        .map(str::trim)
        .filter(|line| Path::new(line).extension().is_some_and(|ext| ext == "rs"))
    {
        *counts.entry(path.to_owned()).or_insert(0) += 1;
    }
    counts
}

/// The `TOP` files by `cognitive * changes`. Files that no longer exist have no complexity
/// and drop out; files with no complexity or no changes score zero and are left out.
fn hotspots(complexity: &HashMap<String, f64>, changes: &HashMap<String, u64>) -> Vec<Hotspot> {
    let mut files: Vec<Hotspot> = complexity
        .iter()
        .filter_map(|(file, &cognitive)| {
            let changes = *changes.get(file)?;
            // Commit counts stay far below 2^52, so the conversion is exact.
            #[expect(clippy::cast_precision_loss, reason = "commit counts are small")]
            let score = cognitive * changes as f64;
            (score > 0.0).then(|| Hotspot {
                file: file.clone(),
                changes,
                cognitive,
                score,
            })
        })
        .collect();
    files.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.file.cmp(&b.file))
    });
    files.truncate(TOP);
    files
}

fn print_outcome(section: &str, outcome: &Outcome) {
    let status = match outcome.status {
        Status::Pass => "ok",
        Status::Fail => "FAILED",
        Status::Skipped => "skipped",
    };
    println!("\n{section}: {status}");
    for line in outcome.output.lines() {
        println!("    {line}");
    }
}

fn print_human(report: &Report) {
    print_outcome("coverage", &report.coverage.outcome);
    if let Some(totals) = &report.coverage.totals {
        println!(
            "    lines {:.1}%  functions {:.1}%  regions {:.1}%",
            totals.lines, totals.functions, totals.regions
        );
    }
    print_outcome(
        "complexity (cognitive, cyclomatic)",
        &report.complexity.outcome,
    );
    for f in &report.complexity.functions {
        println!(
            "    {:>4} {:>4}  {}:{} {}",
            f.cognitive, f.cyclomatic, f.file, f.line, f.name
        );
    }
    print_outcome(
        "hotspots (score = cognitive x changes)",
        &report.hotspots.outcome,
    );
    for h in &report.hotspots.files {
        println!(
            "    {:>6} = {:>4} x {:>3}  {}",
            h.score, h.cognitive, h.changes, h.file
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn function(file: &str, line: u64, cognitive: f64, cyclomatic: f64) -> FunctionComplexity {
        FunctionComplexity {
            file: file.to_owned(),
            name: format!("f{line}"),
            line,
            cognitive,
            cyclomatic,
        }
    }

    #[test]
    fn reads_llvm_cov_totals() {
        let export = serde_json::json!({
            "data": [{"totals": {
                "lines": {"count": 10, "covered": 8, "percent": 80.0},
                "functions": {"count": 4, "covered": 3, "percent": 75.0},
                "regions": {"count": 20, "covered": 10, "percent": 50.0}
            }}]
        });
        assert_eq!(
            coverage_totals(&export),
            Some(CoverageTotals {
                lines: 80.0,
                functions: 75.0,
                regions: 50.0
            })
        );
        assert_eq!(coverage_totals(&serde_json::json!({"data": []})), None);
    }

    #[test]
    fn collects_nested_functions_and_file_totals() {
        let unit = serde_json::json!({
            "name": "./crates/a/src/lib.rs",
            "kind": "unit",
            "metrics": {"cognitive": {"sum": 7.0}, "cyclomatic": {"sum": 9.0}},
            "spaces": [{
                "name": "Thing", "kind": "impl", "start_line": 3,
                "metrics": {"cognitive": {"sum": 7.0}, "cyclomatic": {"sum": 8.0}},
                "spaces": [{
                    "name": "run", "kind": "function", "start_line": 5,
                    "metrics": {"cognitive": {"sum": 7.0}, "cyclomatic": {"sum": 4.0}},
                    "spaces": []
                }]
            }]
        });
        let mut analysis = Analysis::default();
        add_file(&mut analysis, &unit);
        assert_eq!(analysis.files.get("crates/a/src/lib.rs"), Some(&7.0));
        assert_eq!(
            analysis.functions,
            vec![FunctionComplexity {
                file: "crates/a/src/lib.rs".to_owned(),
                name: "run".to_owned(),
                line: 5,
                cognitive: 7.0,
                cyclomatic: 4.0,
            }]
        );
    }

    #[test]
    fn nested_functions_count_once() {
        let unit = serde_json::json!({
            "name": "a.rs",
            "kind": "unit",
            "metrics": {"cognitive": {"sum": 12.0}, "cyclomatic": {"sum": 6.0}},
            "spaces": [{
                "name": "outer", "kind": "function", "start_line": 1,
                "metrics": {"cognitive": {"sum": 12.0}, "cyclomatic": {"sum": 6.0}},
                "spaces": [{
                    "name": "inner", "kind": "function", "start_line": 2,
                    "metrics": {"cognitive": {"sum": 10.0}, "cyclomatic": {"sum": 5.0}},
                    "spaces": []
                }]
            }]
        });
        let mut analysis = Analysis::default();
        add_file(&mut analysis, &unit);
        let own: Vec<(&str, f64, f64)> = analysis
            .functions
            .iter()
            .map(|f| (f.name.as_str(), f.cognitive, f.cyclomatic))
            .collect();
        assert_eq!(own, vec![("outer", 2.0, 1.0), ("inner", 10.0, 5.0)]);
    }

    #[test]
    fn methods_of_a_local_impl_count_once() {
        let unit = serde_json::json!({
            "name": "a.rs",
            "kind": "unit",
            "metrics": {"cognitive": {"sum": 8.0}, "cyclomatic": {"sum": 6.0}},
            "spaces": [{
                "name": "outer", "kind": "function", "start_line": 1,
                "metrics": {"cognitive": {"sum": 8.0}, "cyclomatic": {"sum": 6.0}},
                "spaces": [{
                    "name": "Local", "kind": "impl", "start_line": 2,
                    "metrics": {"cognitive": {"sum": 7.0}, "cyclomatic": {"sum": 5.0}},
                    "spaces": [{
                        "name": "method", "kind": "function", "start_line": 3,
                        "metrics": {"cognitive": {"sum": 7.0}, "cyclomatic": {"sum": 4.0}},
                        "spaces": []
                    }]
                }]
            }]
        });
        let mut analysis = Analysis::default();
        add_file(&mut analysis, &unit);
        let outer = analysis
            .functions
            .iter()
            .find(|f| f.name == "outer")
            .unwrap();
        assert_eq!((outer.cognitive, outer.cyclomatic), (1.0, 1.0));
    }

    #[test]
    fn ignores_files_that_are_not_rust() {
        let unit = serde_json::json!({
            "name": "crates/krusta-studio/assets/index.js",
            "kind": "unit",
            "metrics": {"cognitive": {"sum": 6000.0}, "cyclomatic": {"sum": 900.0}},
            "spaces": [{
                "name": "f", "kind": "function", "start_line": 1,
                "metrics": {"cognitive": {"sum": 6000.0}, "cyclomatic": {"sum": 900.0}},
                "spaces": []
            }]
        });
        let mut analysis = Analysis::default();
        add_file(&mut analysis, &unit);
        assert_eq!(analysis.files, HashMap::new());
        assert_eq!(analysis.functions, Vec::new());
    }

    #[test]
    fn ranks_functions_by_cognitive_then_cyclomatic() {
        let mut functions: Vec<_> = (0..30)
            .map(|line| function("a.rs", line, 1.0, 1.0))
            .collect();
        functions.push(function("b.rs", 1, 5.0, 1.0));
        functions.push(function("c.rs", 1, 5.0, 9.0));
        let top = most_complex(functions);
        assert_eq!(top.len(), TOP);
        assert_eq!(top[0].file, "c.rs");
        assert_eq!(top[1].file, "b.rs");
    }

    #[test]
    fn counts_rust_file_changes() {
        let log =
            "crates/a/src/lib.rs\ncrates/a/Cargo.toml\n\ncrates/a/src/lib.rs\nxtask/src/main.rs\n";
        let counts = count_changes(log);
        assert_eq!(counts.get("crates/a/src/lib.rs"), Some(&2));
        assert_eq!(counts.get("xtask/src/main.rs"), Some(&1));
        assert_eq!(counts.get("crates/a/Cargo.toml"), None);
    }

    #[test]
    fn hotspots_multiply_complexity_by_changes() {
        let complexity = HashMap::from([
            ("hot.rs".to_owned(), 10.0),
            ("cold.rs".to_owned(), 50.0),
            ("simple.rs".to_owned(), 0.0),
            ("new.rs".to_owned(), 3.0),
        ]);
        let changes = HashMap::from([
            ("hot.rs".to_owned(), 8),
            ("cold.rs".to_owned(), 1),
            ("simple.rs".to_owned(), 40),
            ("deleted.rs".to_owned(), 99),
        ]);
        let files = hotspots(&complexity, &changes);
        let ranked: Vec<(&str, f64)> = files.iter().map(|h| (h.file.as_str(), h.score)).collect();
        assert_eq!(ranked, vec![("hot.rs", 80.0), ("cold.rs", 50.0)]);
    }
}
