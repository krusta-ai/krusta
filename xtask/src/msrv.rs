//! `cargo xtask msrv`: builds every workspace package with the Rust version it declares.
//!
//! Most packages share the workspace `rust-version`, but a crate behind an optional feature
//! may declare a higher one when a dependency needs it (docs/contributing/library-policy.md).
//! This command reads `rust-version` for every package from `cargo metadata` and groups the
//! packages by it, then runs `cargo +<version> check --all-targets` once per version. Each
//! feature is checked with the highest version among its package and the workspace
//! packages it turns on. That way a new crate or feature is covered without a list to keep
//! up to date.
//!
//! The toolchains must be installed: `--install` has `rustup` install the missing ones
//! (minimal profile) first, and `--toolchains` only prints the versions, one per line, for
//! scripts that install them separately.
//!
//! Known limits (none applies today; each makes the check fail, never pass by mistake):
//! default features are not placed by version, `x/feature` does not follow `x`'s own
//! features into further crates, and dev-dependencies on higher-version crates are not
//! considered.

use std::collections::BTreeMap;
use std::process::{Command, ExitCode};

/// A Rust version as declared in `rust-version` (`1.89` or `1.97.1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RustVersion {
    major: u64,
    minor: u64,
    patch: Option<u64>,
}

impl RustVersion {
    fn parse(text: &str) -> Result<Self, String> {
        let number = |part: Option<&str>| {
            part.and_then(|part| part.parse::<u64>().ok())
                .ok_or_else(|| format!("invalid rust-version {text:?}"))
        };
        let mut parts = text.split('.');
        let major = number(parts.next())?;
        let minor = number(parts.next())?;
        let patch = parts.next().map(|part| number(Some(part))).transpose()?;
        if parts.next().is_some() {
            return Err(format!("invalid rust-version {text:?}"));
        }
        Ok(Self {
            major,
            minor,
            patch,
        })
    }

    /// Compares as Cargo does: a missing patch counts as `.0`.
    fn key(self) -> (u64, u64, u64) {
        (self.major, self.minor, self.patch.unwrap_or(0))
    }

    /// The rustup toolchain name, written as declared (`1.89`, `1.97.1`).
    fn toolchain(self) -> String {
        match self.patch {
            Some(patch) => format!("{}.{}.{patch}", self.major, self.minor),
            None => format!("{}.{}", self.major, self.minor),
        }
    }
}

/// What `cargo xtask msrv` needs to know about one workspace package.
#[derive(Debug)]
struct Package {
    name: String,
    rust_version: RustVersion,
    /// Feature name to what it enables (`dep:x`, `x/feature`, `x?/feature`, `other`).
    features: BTreeMap<String, Vec<String>>,
    /// Dependency key (its rename, else its name) to package name, for workspace packages.
    workspace_deps: BTreeMap<String, String>,
}

/// One `cargo +<toolchain> check` run.
#[derive(Debug, PartialEq, Eq)]
struct Group {
    toolchain: String,
    packages: Vec<String>,
    /// `package/feature` pairs.
    features: Vec<String>,
}

impl Group {
    fn args(&self) -> Vec<String> {
        let mut args = vec![format!("+{}", self.toolchain), "check".to_owned()];
        for package in &self.packages {
            args.extend(["-p".to_owned(), package.clone()]);
        }
        args.push("--all-targets".to_owned());
        if !self.features.is_empty() {
            args.extend(["--features".to_owned(), self.features.join(",")]);
        }
        args
    }
}

/// What `cargo xtask msrv` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Check every group with toolchains that are already installed.
    Check,
    /// Install the missing toolchains, then check.
    InstallAndCheck,
    /// Print the toolchains, one per line, and check nothing.
    Toolchains,
}

pub(crate) fn run(mode: Mode) -> ExitCode {
    let root = crate::workspace_root();
    let groups = match workspace_packages(&root).and_then(|packages| plan(&packages)) {
        Ok(groups) => groups,
        Err(message) => {
            eprintln!("msrv: {message}");
            return ExitCode::FAILURE;
        }
    };
    if mode == Mode::Toolchains {
        for group in &groups {
            println!("{}", group.toolchain);
        }
        return ExitCode::SUCCESS;
    }
    let mut failed = Vec::new();
    for group in &groups {
        if mode == Mode::InstallAndCheck && !install_toolchain(&group.toolchain) {
            failed.push(group.toolchain.clone());
            continue;
        }
        let args = group.args();
        println!("msrv: cargo {}", args.join(" "));
        let status = Command::new("cargo")
            .args(&args)
            .current_dir(&root)
            .status();
        match status {
            Ok(status) if status.success() => {}
            Ok(_) => failed.push(group.toolchain.clone()),
            Err(err) => {
                eprintln!("msrv: could not run cargo: {err}");
                failed.push(group.toolchain.clone());
            }
        }
    }
    if failed.is_empty() {
        println!("msrv: every package builds with its rust-version");
        ExitCode::SUCCESS
    } else {
        eprintln!("msrv: failed with Rust {}", failed.join(", "));
        ExitCode::FAILURE
    }
}

/// Runs `rustup toolchain install` (a no-op when the toolchain is already there).
fn install_toolchain(toolchain: &str) -> bool {
    println!("msrv: rustup toolchain install --profile minimal {toolchain}");
    match Command::new("rustup")
        .args(["toolchain", "install", "--profile", "minimal", toolchain])
        .status()
    {
        Ok(status) => status.success(),
        Err(err) => {
            eprintln!("msrv: could not run rustup: {err}");
            false
        }
    }
}

/// Groups packages by `rust-version`, lowest first. A feature goes to the group of the
/// highest version among its package and the workspace packages it turns on, so the
/// `rig` feature of a 1.89 facade is checked with 1.97.1 when `krusta-model-rig` needs it.
fn plan(packages: &[Package]) -> Result<Vec<Group>, String> {
    let versions: BTreeMap<&str, RustVersion> = packages
        .iter()
        .map(|package| (package.name.as_str(), package.rust_version))
        .collect();
    let mut groups: BTreeMap<(u64, u64, u64), Group> = BTreeMap::new();
    for package in packages {
        group(&mut groups, package.rust_version)
            .packages
            .push(package.name.clone());
    }
    for package in packages {
        for feature in package.features.keys().filter(|f| *f != "default") {
            let needed = feature_needs(package, feature, &versions)?;
            let group = group(&mut groups, needed);
            if !group.packages.contains(&package.name) {
                group.packages.push(package.name.clone());
            }
            group.features.push(format!("{}/{feature}", package.name));
        }
    }
    Ok(groups.into_values().collect())
}

/// The group for `version`, created empty on first use.
fn group(groups: &mut BTreeMap<(u64, u64, u64), Group>, version: RustVersion) -> &mut Group {
    groups.entry(version.key()).or_insert_with(|| Group {
        toolchain: version.toolchain(),
        packages: Vec::new(),
        features: Vec::new(),
    })
}

/// The highest `rust-version` among `package` and the workspace packages that `feature`
/// turns on, directly or through other features of the same package.
fn feature_needs(
    package: &Package,
    feature: &str,
    versions: &BTreeMap<&str, RustVersion>,
) -> Result<RustVersion, String> {
    let mut needed = package.rust_version;
    let mut pending = vec![feature];
    let mut seen = Vec::new();
    while let Some(current) = pending.pop() {
        if seen.contains(&current) {
            continue;
        }
        seen.push(current);
        let entries = package
            .features
            .get(current)
            .ok_or_else(|| format!("{}: feature {current:?} is not defined", package.name))?;
        for entry in entries {
            let dep = if let Some(dep) = entry.strip_prefix("dep:") {
                dep
            } else if let Some((dep, _)) = entry.split_once('/') {
                dep.trim_end_matches('?')
            } else {
                pending.push(entry);
                continue;
            };
            let dep_version = package
                .workspace_deps
                .get(dep)
                .and_then(|name| versions.get(name.as_str()));
            if let Some(&dep_version) = dep_version.filter(|v| v.key() > needed.key()) {
                needed = dep_version;
            }
        }
    }
    Ok(needed)
}

/// The workspace packages, from `cargo metadata --no-deps`.
fn workspace_packages(root: &std::path::Path) -> Result<Vec<Package>, String> {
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
    parse_packages(&metadata)
}

fn parse_packages(metadata: &serde_json::Value) -> Result<Vec<Package>, String> {
    let packages = metadata["packages"]
        .as_array()
        .ok_or("`cargo metadata` has no `packages` array")?;
    let names: Vec<&str> = packages
        .iter()
        .filter_map(|package| package["name"].as_str())
        .collect();
    packages
        .iter()
        .map(|package| {
            let name = package["name"]
                .as_str()
                .ok_or_else(|| format!("package without a name: {package}"))?;
            let rust_version = package["rust_version"]
                .as_str()
                .ok_or_else(|| format!("{name} declares no rust-version"))
                .and_then(RustVersion::parse)?;
            let features = package["features"]
                .as_object()
                .map(|features| {
                    features
                        .iter()
                        .map(|(feature, entries)| {
                            let entries = entries
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(|entry| entry.as_str().map(str::to_owned))
                                .collect();
                            (feature.clone(), entries)
                        })
                        .collect()
                })
                .unwrap_or_default();
            let workspace_deps = package["dependencies"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|dep| {
                    let dep_name = dep["name"].as_str()?;
                    names.contains(&dep_name).then(|| {
                        let key = dep["rename"].as_str().unwrap_or(dep_name);
                        (key.to_owned(), dep_name.to_owned())
                    })
                })
                .collect();
            Ok(Package {
                name: name.to_owned(),
                rust_version,
                features,
                workspace_deps,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn metadata() -> serde_json::Value {
        json!({ "packages": [
            {
                "name": "facade",
                "rust_version": "1.89",
                "features": {
                    "default": ["base"],
                    "base": ["dep:core"],
                    "fast": ["dep:fast"],
                    "fast-extra": ["fast", "core/extra"],
                    "renamed": ["slow?/thing"]
                },
                "dependencies": [
                    { "name": "core", "rename": null },
                    { "name": "fast-impl", "rename": "fast" },
                    { "name": "slow", "rename": null },
                    { "name": "serde", "rename": null }
                ]
            },
            { "name": "core", "rust_version": "1.89", "features": { "extra": [] }, "dependencies": [] },
            { "name": "fast-impl", "rust_version": "1.97.1", "features": {}, "dependencies": [] },
            { "name": "slow", "rust_version": "1.99", "features": {}, "dependencies": [] }
        ]})
    }

    #[test]
    fn groups_packages_by_version_with_the_features_they_can_build() {
        let packages = parse_packages(&metadata()).unwrap();
        let groups = plan(&packages).unwrap();
        assert_eq!(
            groups,
            vec![
                Group {
                    toolchain: "1.89".to_owned(),
                    packages: vec!["facade".to_owned(), "core".to_owned()],
                    features: vec!["facade/base".to_owned(), "core/extra".to_owned()],
                },
                Group {
                    toolchain: "1.97.1".to_owned(),
                    packages: vec!["fast-impl".to_owned(), "facade".to_owned()],
                    features: vec!["facade/fast".to_owned(), "facade/fast-extra".to_owned()],
                },
                Group {
                    toolchain: "1.99".to_owned(),
                    packages: vec!["slow".to_owned(), "facade".to_owned()],
                    features: vec!["facade/renamed".to_owned()],
                },
            ]
        );
        assert_eq!(
            groups[0].args().join(" "),
            "+1.89 check -p facade -p core --all-targets --features facade/base,core/extra"
        );
    }

    #[test]
    fn versions_compare_like_cargo() {
        let v = |text| RustVersion::parse(text).unwrap();
        assert!(v("1.89").key() < v("1.97.1").key());
        assert_eq!(v("1.89").key(), v("1.89.0").key());
        assert_eq!(v("1.97.1").toolchain(), "1.97.1");
        assert!(RustVersion::parse("1").is_err());
        assert!(RustVersion::parse("1.x").is_err());
        assert!(RustVersion::parse("1.2.3.4").is_err());
    }

    #[test]
    fn a_package_without_rust_version_is_an_error() {
        let metadata = json!({ "packages": [
            { "name": "loose", "features": {}, "dependencies": [] }
        ]});
        assert!(parse_packages(&metadata).is_err());
    }
}
