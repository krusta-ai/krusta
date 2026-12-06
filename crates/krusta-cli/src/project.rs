//! The project the CLI works on: `krusta.json` plus what Cargo knows about the package.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use krusta_core::app::{AppConfig, CONFIG_FILE};
use krusta_core::{Error, ErrorCode, Result};
use serde::Deserialize;

/// A Krusta project on disk.
#[derive(Debug, Clone)]
pub(crate) struct Project {
    /// Directory holding `krusta.json` and `Cargo.toml`, canonicalized.
    pub(crate) root: PathBuf,
    /// Contents of `krusta.json`.
    pub(crate) config: AppConfig,
    /// Version of the Cargo package.
    pub(crate) version: String,
    /// Cargo's target directory.
    pub(crate) target_dir: PathBuf,
}

impl Project {
    /// Finds the project that contains `start`: the nearest directory, going up, with a
    /// `krusta.json`. Reads it and asks Cargo about the package.
    pub(crate) fn discover(start: &Path) -> Result<Self> {
        let root = start
            .ancestors()
            .find(|dir| dir.join(CONFIG_FILE).is_file())
            .ok_or_else(|| {
                Error::invalid_input(format!(
                    "no {CONFIG_FILE} in {} or any parent directory; run this inside a Krusta project",
                    start.display()
                ))
            })?;
        let root = root
            .canonicalize()
            .map_err(crate::io_error("cannot resolve the project directory"))?;
        let config = AppConfig::load(&root)?;
        let metadata = cargo_metadata(&root)?;
        let name = config.name.as_str();
        let package = metadata
            .packages
            .iter()
            .find(|package| package.name == name)
            .ok_or_else(|| {
                Error::invalid_input(format!(
                    "{CONFIG_FILE} names the app {name:?} but Cargo.toml has no package with that name"
                ))
            })?;
        if !package.targets.iter().any(|target| target.is_bin(name)) {
            return Err(Error::invalid_input(format!(
                "package {name:?} has no binary named {name:?}"
            )));
        }
        Ok(Self {
            version: package.version.clone(),
            target_dir: metadata.target_directory,
            config,
            root,
        })
    }

    /// Reads `krusta.json` again. On error the previous configuration is kept.
    pub(crate) fn reload_config(&mut self) -> Result<()> {
        let config = AppConfig::load(&self.root)?;
        if config.name != self.config.name {
            return Err(Error::invalid_input(
                "the app name in krusta.json changed; restart `krusta dev`",
            ));
        }
        self.config = config;
        Ok(())
    }

    /// The binary's name, which is the app name.
    pub(crate) fn bin_name(&self) -> &str {
        self.config.name.as_str()
    }

    /// Absolute paths of `krusta.json` and every instructions file it lists.
    pub(crate) fn config_files(&self) -> Vec<PathBuf> {
        let instructions = self
            .config
            .agents()
            .iter()
            .filter_map(|agent| agent.instructions.as_ref())
            .map(|path| path.resolve(&self.root));
        std::iter::once(self.root.join(CONFIG_FILE))
            .chain(instructions)
            .collect()
    }
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
    target_directory: PathBuf,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    version: String,
    targets: Vec<Target>,
}

/// A Cargo build target, as `cargo metadata` and `cargo build --message-format=json` report it.
#[derive(Deserialize)]
pub(crate) struct Target {
    name: String,
    kind: Vec<String>,
}

impl Target {
    /// Whether this is the binary called `name`.
    pub(crate) fn is_bin(&self, name: &str) -> bool {
        self.name == name && self.kind.iter().any(|kind| kind == "bin")
    }
}

fn cargo_metadata(root: &Path) -> Result<Metadata> {
    let output = Command::new(cargo())
        .args([
            "metadata",
            "--no-deps",
            "--format-version",
            "1",
            "--manifest-path",
        ])
        .arg(root.join("Cargo.toml"))
        .stderr(Stdio::inherit())
        .output()
        .map_err(crate::io_error("cannot run `cargo metadata`"))?;
    if !output.status.success() {
        return Err(Error::invalid_input(format!(
            "`cargo metadata` failed in {}",
            root.display()
        )));
    }
    serde_json::from_slice(&output.stdout).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("cannot parse the output of `cargo metadata`: {err}"),
        )
        .with_source(err)
    })
}

/// The Cargo program: `$CARGO` when set (as under `cargo run`), else `cargo`.
pub(crate) fn cargo() -> std::ffi::OsString {
    std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into())
}
