//! `krusta build`: a release bundle with its manifest.
//!
//! The bundle is staged in a sibling directory and moved into place at the end, so a
//! failed build never leaves a half-written bundle behind.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Instant;

use krusta_core::app::{
    AppManifest, CONFIG_FILE, MANIFEST_FILE, ManifestFile, ProjectPath, Sha256Hex,
};
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result, WIRE_VERSION};
use sha2::{Digest, Sha256};

use crate::args::{BuildArgs, Profile};
use crate::cargo;
use crate::project::Project;

/// Runs `krusta build` and returns the bundle directory.
pub(crate) fn run(project: &Project, args: &BuildArgs) -> Result<PathBuf> {
    let started = Instant::now();
    let executable = cargo::build(project, Profile::Release, args.target.as_deref())?;
    let target = match &args.target {
        Some(target) => target.clone(),
        None => cargo::host_triple()?,
    };
    let out = args
        .out
        .clone()
        .unwrap_or_else(|| project.target_dir.join("krusta").join("bundle"));
    let staging = staging_dir(&out)?;
    let result = write_bundle(project, &executable, &target, &staging)
        .and_then(|manifest| replace_dir(&staging, &out).map(|()| manifest));
    if result.is_err() {
        // Best effort: the staging directory is ours and holds nothing else.
        let _ = fs::remove_dir_all(&staging);
    }
    let manifest = result?;
    crate::say(&format!(
        "built {} {} for {} in {:.1}s: {} ({} files)",
        manifest.name,
        manifest.version,
        manifest.target,
        started.elapsed().as_secs_f64(),
        out.display(),
        manifest.files.len() + 1,
    ));
    Ok(out)
}

/// A fresh, empty directory next to `out`.
fn staging_dir(out: &Path) -> Result<PathBuf> {
    let name = out
        .file_name()
        .ok_or_else(|| Error::invalid_input(format!("--out {} has no file name", out.display())))?;
    let mut staging_name = name.to_os_string();
    staging_name.push(format!(".tmp-{}", std::process::id()));
    let staging = out.with_file_name(staging_name);
    if staging.exists() {
        fs::remove_dir_all(&staging)
            .map_err(crate::io_error("cannot clean the staging directory"))?;
    }
    fs::create_dir_all(&staging).map_err(crate::io_error("cannot create the bundle directory"))?;
    Ok(staging)
}

fn write_bundle(
    project: &Project,
    executable: &Path,
    target: &str,
    staging: &Path,
) -> Result<AppManifest> {
    let exe_name = executable
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::invalid_input("the binary has no UTF-8 file name"))?;
    let entrypoint = ProjectPath::try_from(exe_name)?;

    // Bundle path -> source file. A BTreeMap keeps the manifest sorted and drops duplicates
    // (two agents sharing one instructions file).
    let mut sources = BTreeMap::new();
    sources.insert(entrypoint.clone(), executable.to_path_buf());
    sources.insert(
        ProjectPath::try_from(CONFIG_FILE)?,
        project.root.join(CONFIG_FILE),
    );
    for path in project
        .config
        .agents
        .iter()
        .filter_map(|agent| agent.instructions.as_ref())
    {
        if *path == entrypoint || path.as_str() == MANIFEST_FILE {
            return Err(Error::invalid_input(format!(
                "instructions file {path} would overwrite the bundle's {path}; rename it"
            )));
        }
        let source = inside_root(&project.root, path)?;
        sources.insert(path.clone(), source);
    }

    let files = sources
        .iter()
        .map(|(path, source)| copy_file(source, &path.resolve(staging), path))
        .collect::<Result<Vec<_>>>()?;

    let manifest = AppManifest {
        wire_version: WIRE_VERSION.to_owned(),
        name: project.config.name.clone(),
        version: project.version.clone(),
        krusta_version: env!("CARGO_PKG_VERSION").to_owned(),
        built_at: Timestamp::now(),
        target: target.to_owned(),
        entrypoint,
        agents: project.config.agents.clone(),
        files,
    };
    manifest.validate()?;
    let json = serde_json::to_string_pretty(&manifest).map_err(Error::backend)? + "\n";
    fs::write(staging.join(MANIFEST_FILE), json)
        .map_err(crate::io_error("cannot write the manifest"))?;
    Ok(manifest)
}

/// Resolves `path` under `root` and checks, after following symbolic links, that it is a
/// regular file still inside `root`. `ProjectPath` is only a lexical guarantee.
fn inside_root(root: &Path, path: &ProjectPath) -> Result<PathBuf> {
    let resolved = path.resolve(root);
    let real = resolved.canonicalize().map_err(|err| {
        Error::invalid_input(format!(
            "instructions file {path} listed in {CONFIG_FILE} cannot be read: {err}"
        ))
    })?;
    if !real.starts_with(root) {
        return Err(Error::invalid_input(format!(
            "instructions file {path} resolves outside the project ({}); refusing to bundle it",
            real.display()
        )));
    }
    if !real.is_file() {
        return Err(Error::invalid_input(format!(
            "instructions file {path} is not a regular file"
        )));
    }
    Ok(real)
}

/// Copies `source` to `dest` and describes the copy for the manifest. The digest is taken
/// from the copy, so the manifest matches what is in the bundle.
fn copy_file(source: &Path, dest: &Path, path: &ProjectPath) -> Result<ManifestFile> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(crate::io_error("cannot create a bundle directory"))?;
    }
    fs::copy(source, dest).map_err(crate::io_error(&format!(
        "cannot copy {} into the bundle",
        source.display()
    )))?;
    let (sha256, size_bytes) = digest(dest)?;
    Ok(ManifestFile {
        path: path.clone(),
        sha256,
        size_bytes,
    })
}

/// SHA-256 and size of a file.
pub(crate) fn digest(path: &Path) -> Result<(Sha256Hex, u64)> {
    let mut file = fs::File::open(path).map_err(crate::io_error("cannot read a bundle file"))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; 64 * 1024];
    let mut size = 0u64;
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(crate::io_error("cannot read a bundle file"))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
    let hex = hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            use std::fmt::Write;
            // Writing to a `String` cannot fail.
            let _ = write!(hex, "{byte:02x}");
            hex
        });
    Ok((Sha256Hex::try_from(hex)?, size))
}

/// Moves `staging` to `out`. An existing `out` is replaced only if it is a previous bundle
/// (it holds a manifest), so a mistyped `--out` never deletes someone's directory.
fn replace_dir(staging: &Path, out: &Path) -> Result<()> {
    if out.exists() {
        let is_bundle = out.join(MANIFEST_FILE).is_file();
        let is_empty = fs::read_dir(out).is_ok_and(|mut entries| entries.next().is_none());
        if !is_bundle && !is_empty {
            return Err(Error::conflict(format!(
                "{} exists and is not a Krusta bundle; choose another --out",
                out.display()
            )));
        }
        fs::remove_dir_all(out).map_err(crate::io_error("cannot remove the previous bundle"))?;
    }
    fs::rename(staging, out).map_err(crate::io_error("cannot move the bundle into place"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "krusta-cli-{name}-{}",
            krusta_core::id::RunId::generate()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir.canonicalize().unwrap()
    }

    #[test]
    fn digest_of_known_content() {
        let dir = temp_dir("digest");
        fs::write(dir.join("abc"), "abc").unwrap();
        let (hex, size) = digest(&dir.join("abc")).unwrap();
        assert_eq!(
            hex.as_str(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(size, 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn replace_dir_refuses_foreign_directories() {
        let dir = temp_dir("replace");
        let out = dir.join("out");
        fs::create_dir_all(&out).unwrap();
        fs::write(out.join("precious.txt"), "keep me").unwrap();
        let staging = dir.join("staging");
        fs::create_dir_all(&staging).unwrap();
        assert!(replace_dir(&staging, &out).is_err());
        assert!(out.join("precious.txt").is_file());

        fs::remove_file(out.join("precious.txt")).unwrap();
        fs::write(out.join(MANIFEST_FILE), "{}").unwrap();
        fs::write(staging.join("new"), "").unwrap();
        replace_dir(&staging, &out).unwrap();
        assert!(out.join("new").is_file());
        assert!(!out.join(MANIFEST_FILE).exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn inside_root_refuses_symlinks_that_escape() {
        let dir = temp_dir("symlink");
        let root = dir.join("project");
        fs::create_dir_all(root.join("agents")).unwrap();
        fs::write(dir.join("secret.txt"), "secret").unwrap();
        std::os::unix::fs::symlink(dir.join("secret.txt"), root.join("agents/a.md")).unwrap();
        fs::write(root.join("agents/b.md"), "ok").unwrap();
        let root = root.canonicalize().unwrap();
        let escaping = ProjectPath::try_from("agents/a.md").unwrap();
        assert!(inside_root(&root, &escaping).is_err());
        let fine = ProjectPath::try_from("agents/b.md").unwrap();
        assert_eq!(inside_root(&root, &fine).unwrap(), root.join("agents/b.md"));
        fs::remove_dir_all(dir).unwrap();
    }
}
