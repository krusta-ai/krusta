//! File watching by polling modification times.
//!
//! A Krusta project has a few dozen files, so reading their metadata a few times per second
//! costs nothing and needs no platform-specific dependency (RFC 0005).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::project::Project;

/// Directories never watched: build output, VCS data, JavaScript dependencies.
const IGNORED_DIRS: [&str; 3] = ["target", "node_modules", ".git"];

/// What a change needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Change {
    /// Rust sources or Cargo files changed: rebuild, then restart.
    Rust,
    /// Only `krusta.json` or instructions changed: restart the binary already built.
    Config,
}

/// Size and modification time of every watched file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Snapshot {
    rust: BTreeMap<PathBuf, Stamp>,
    config: BTreeMap<PathBuf, Stamp>,
}

/// What we compare: a file whose length or modification time changed was edited. A missing
/// file is `None`, so deleting one is a change too.
type Stamp = Option<(SystemTime, u64)>;

impl Snapshot {
    /// Reads the current state of the project's files.
    pub(crate) fn take(project: &Project) -> Self {
        let mut rust = BTreeMap::new();
        collect_rust_files(&project.root, &mut rust);
        // `target_dir` may be outside the root (CARGO_TARGET_DIR); inside it is skipped by
        // name above, and a custom location inside the root is skipped here.
        rust.retain(|path, _| !path.starts_with(&project.target_dir));
        let config = project
            .config_files()
            .into_iter()
            .map(|path| {
                let stamp = stamp(&path);
                (path, stamp)
            })
            .collect();
        Self { rust, config }
    }

    /// What changed from `self` to `newer`, if anything. Rust wins over config, since a
    /// rebuild also picks up the config.
    pub(crate) fn change_to(&self, newer: &Self) -> Option<Change> {
        if self.rust != newer.rust {
            Some(Change::Rust)
        } else if self.config != newer.config {
            Some(Change::Config)
        } else {
            None
        }
    }
}

fn stamp(path: &Path) -> Stamp {
    let metadata = fs::metadata(path).ok()?;
    Some((metadata.modified().ok()?, metadata.len()))
}

/// `Cargo.lock` is left out on purpose: Cargo writes it during the first build, which
/// would look like an edit. It only changes for real together with a `Cargo.toml`.
fn is_rust_input(name: &str) -> bool {
    Path::new(name).extension().is_some_and(|ext| ext == "rs") || name == "Cargo.toml"
}

/// Walks `dir` without following symbolic links.
fn collect_rust_files(dir: &Path, out: &mut BTreeMap<PathBuf, Stamp>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let path = entry.path();
        if file_type.is_dir() {
            if !IGNORED_DIRS.contains(&name.as_ref()) {
                collect_rust_files(&path, out);
            }
        } else if file_type.is_file() && is_rust_input(&name) {
            let stamp = stamp(&path);
            out.insert(path, stamp);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(rust: &[(&str, u64)], config: &[(&str, u64)]) -> Snapshot {
        let map = |files: &[(&str, u64)]| {
            files
                .iter()
                .map(|(path, len)| (PathBuf::from(path), Some((SystemTime::UNIX_EPOCH, *len))))
                .collect()
        };
        Snapshot {
            rust: map(rust),
            config: map(config),
        }
    }

    #[test]
    fn classifies_changes() {
        let base = snapshot(&[("src/main.rs", 1)], &[("krusta.json", 1), ("a.md", 1)]);
        assert_eq!(base.change_to(&base.clone()), None);
        let edited_md = snapshot(&[("src/main.rs", 1)], &[("krusta.json", 1), ("a.md", 2)]);
        assert_eq!(base.change_to(&edited_md), Some(Change::Config));
        let edited_rs = snapshot(&[("src/main.rs", 2)], &[("krusta.json", 1), ("a.md", 2)]);
        assert_eq!(base.change_to(&edited_rs), Some(Change::Rust));
        let new_rs = snapshot(
            &[("src/main.rs", 1), ("src/lib.rs", 1)],
            &[("krusta.json", 1), ("a.md", 1)],
        );
        assert_eq!(base.change_to(&new_rs), Some(Change::Rust));
    }

    #[test]
    fn rust_inputs() {
        for yes in ["main.rs", "build.rs", "Cargo.toml"] {
            assert!(is_rust_input(yes), "{yes}");
        }
        for no in [
            "krusta.json",
            "README.md",
            "rs",
            "main.rs.bak",
            "Cargo.lock",
        ] {
            assert!(!is_rust_input(no), "{no}");
        }
    }
}
