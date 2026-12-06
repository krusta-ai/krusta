//! `cargo xtask error-sources --check`: no error is turned into a formatted string where
//! the error itself belongs (AGENTS.md rule 31).
//!
//! Flags `backend(format!(..))` and `with_source(format!(..))` in library code under
//! `crates/*/src`. Both store a `String` as the error's source, which loses the original
//! error type and its own source chain. Pass the error instead: `Error::backend(err)`, or
//! `Error::new(code, format!(..)).with_source(err)` to add context to the message.
//!
//! `--check` only silences the success line (the exit code is the same), for use inside
//! `cargo xtask quality`. Known limits: only `format!` is caught, not `err.to_string()`
//! or `String::from(..)`; `/* */` comments and string literals are not stripped, so a
//! match inside one is reported (a false alarm, never a missed finding).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// Calls whose argument must be an error, not a formatted string.
const CALLS: &[&str] = &["backend", "with_source"];

/// One offending call.
#[derive(Debug, PartialEq, Eq)]
struct Finding {
    path: PathBuf,
    line: usize,
    call: &'static str,
}

pub(crate) fn run(check: bool) -> ExitCode {
    let root = crate::workspace_root();
    let findings = match scan(&root) {
        Ok(findings) => findings,
        Err(message) => {
            eprintln!("error-sources: {message}");
            return ExitCode::FAILURE;
        }
    };
    if findings.is_empty() {
        if !check {
            println!("error-sources: no formatted error sources");
        }
        return ExitCode::SUCCESS;
    }
    for finding in &findings {
        let path = finding.path.strip_prefix(&root).unwrap_or(&finding.path);
        eprintln!(
            "{}:{}: `{}(format!(..))` stores a string as the error source; pass the error \
             (`Error::backend(err)`, or `Error::new(code, format!(..)).with_source(err)`)",
            path.display(),
            finding.line,
            finding.call,
        );
    }
    ExitCode::FAILURE
}

/// Every offending call in `crates/*/src/**/*.rs`, sorted by path and line.
fn scan(root: &Path) -> Result<Vec<Finding>, String> {
    let mut files = Vec::new();
    let crates = root.join("crates");
    for entry in read_dir(&crates)? {
        let src = entry.join("src");
        if src.is_dir() {
            collect_rust_files(&src, &mut files)?;
        }
    }
    files.sort();
    let mut findings = Vec::new();
    for path in files {
        let text = fs::read_to_string(&path)
            .map_err(|err| format!("cannot read {}: {err}", path.display()))?;
        findings.extend(find_calls(&text).into_iter().map(|(line, call)| Finding {
            path: path.clone(),
            line,
            call,
        }));
    }
    Ok(findings)
}

fn read_dir(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let entries =
        fs::read_dir(dir).map_err(|err| format!("cannot list {}: {err}", dir.display()))?;
    entries
        .map(|entry| entry.map(|e| e.path()).map_err(|err| err.to_string()))
        .collect()
}

fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    for path in read_dir(dir)? {
        if path.is_dir() {
            collect_rust_files(&path, out)?;
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
    Ok(())
}

/// Line numbers (1-based) and names of `backend(format!` / `with_source(format!` calls,
/// with any whitespace between the tokens. Lines that are comments are ignored.
fn find_calls(text: &str) -> Vec<(usize, &'static str)> {
    let code = strip_line_comments(text);
    let mut found = Vec::new();
    for &call in CALLS {
        let mut from = 0;
        while let Some(offset) = code[from..].find(call) {
            let start = from + offset;
            from = start + call.len();
            let before = code[..start].chars().next_back();
            if before.is_some_and(|c| c.is_alphanumeric() || c == '_') {
                continue; // part of a longer name, such as `my_backend`
            }
            let rest = code[from..].trim_start();
            let Some(rest) = rest.strip_prefix('(') else {
                continue;
            };
            if rest.trim_start().starts_with("format!") {
                let line = code[..start].matches('\n').count() + 1;
                found.push((line, call));
            }
        }
    }
    found.sort_unstable();
    found
}

/// The text with every `//` comment cut, so line numbers stay the same. A string literal
/// that contains `//` would hide a finding later on its line; such literals are rare here.
fn strip_line_comments(text: &str) -> String {
    text.lines()
        .map(|line| match line.find("//") {
            Some(index) => &line[..index],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_formatted_sources_across_lines() {
        let text = "\
let a = Error::backend(format!(\"x: {err}\"));
let b = Error::new(ErrorCode::Backend, \"x\")
    .with_source(
        format!(\"y\"),
    );
";
        assert_eq!(find_calls(text), vec![(1, "backend"), (3, "with_source")]);
    }

    #[test]
    fn accepts_errors_and_formatted_messages() {
        let text = "\
let a = Error::backend(err);
let b = Error::new(ErrorCode::Backend, format!(\"x: {err}\")).with_source(err);
let c = my_backend(format!(\"not ours\"));
// Error::backend(format!(\"in a comment\"))
/// Error::backend(format!(\"in a doc comment\"))
";
        assert_eq!(find_calls(text), Vec::new());
    }

    #[test]
    fn the_workspace_has_no_formatted_sources() {
        let root = crate::workspace_root();
        assert_eq!(scan(&root), Ok(Vec::new()));
    }
}
