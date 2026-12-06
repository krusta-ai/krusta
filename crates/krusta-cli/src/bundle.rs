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
    AppConfig, AppManifest, CONFIG_FILE, MANIFEST_FILE, ManifestFile, ProjectPath, Sha256Hex,
    read_small_file,
};
use krusta_core::id::RunId;
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result, WIRE_VERSION};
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

/// A sibling of `out` with a fresh, unique name: `<out>.<suffix>-<unique>`. Nothing that
/// exists is ever reused or deleted to make room for it.
fn sibling(out: &Path, suffix: &str) -> Result<PathBuf> {
    let name = out
        .file_name()
        .ok_or_else(|| Error::invalid_input(format!("--out {} has no file name", out.display())))?;
    let mut sibling_name = name.to_os_string();
    sibling_name.push(format!(".{suffix}-{}", RunId::generate()));
    Ok(out.with_file_name(sibling_name))
}

/// A new, empty directory next to `out`. Fails rather than reuse an existing one.
fn staging_dir(out: &Path) -> Result<PathBuf> {
    let staging = sibling(out, "tmp")?;
    if let Some(parent) = staging
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)
            .map_err(crate::io_error("cannot create the output directory"))?;
    }
    fs::create_dir(&staging).map_err(crate::io_error("cannot create the staging directory"))?;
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
        .ok_or_else(|| Error::new(ErrorCode::Backend, "the binary has no UTF-8 file name"))?;
    let entrypoint = ProjectPath::try_from(exe_name)?;

    // Read krusta.json again now that the (possibly long) build is done, and bundle exactly
    // the bytes that were parsed, so the copy, the instructions and the manifest agree.
    let config_path = ProjectPath::try_from(CONFIG_FILE)?;
    let config_text = read_small_file(&inside_root(&project.root, &config_path)?)?;
    let config = AppConfig::from_json(&config_text)?;
    if config.name != project.config.name {
        return Err(Error::invalid_input(
            "the app name in krusta.json changed during the build; run `krusta build` again",
        ));
    }
    fs::write(config_path.resolve(staging), &config_text)
        .map_err(crate::io_error("cannot write krusta.json into the bundle"))?;

    // Bundle path -> source file. A BTreeMap drops duplicates (two agents sharing one
    // instructions file).
    let mut sources = BTreeMap::new();
    for path in config
        .agents()
        .iter()
        .filter_map(|agent| agent.instructions.as_ref())
    {
        if *path == entrypoint || *path == config_path || path.as_str() == MANIFEST_FILE {
            return Err(Error::invalid_input(format!(
                "instructions file {path} would overwrite the bundle's {path}; rename it"
            )));
        }
        let source = inside_root(&project.root, path)?;
        sources.insert(path.clone(), source);
    }

    // Instructions files get the same checks as at runtime (RFC 0005), so a bundle that
    // builds also starts.
    let mut files = sources
        .iter()
        .map(|(path, source)| copy_text_file(source, staging, path))
        .collect::<Result<Vec<_>>>()?;
    files.push(copy_file(
        executable,
        &entrypoint.resolve(staging),
        &entrypoint,
    )?);
    files.push(describe(staging, config_path)?);
    files.sort_by(|a, b| a.path.cmp(&b.path));

    let manifest = AppManifest {
        wire_version: WIRE_VERSION.to_owned(),
        name: project.config.name.clone(),
        version: project.version.clone(),
        krusta_version: env!("CARGO_PKG_VERSION").to_owned(),
        built_at: Timestamp::now(),
        target: target.to_owned(),
        entrypoint,
        agents: config.agents().to_vec(),
        files,
    };
    manifest.validate()?;
    let json = serde_json::to_string_pretty(&manifest).map_err(|err| {
        Error::internal(format!("cannot serialize the manifest: {err}")).with_source(err)
    })? + "\n";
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
            "{path} (listed in {CONFIG_FILE}) cannot be read: {err}"
        ))
        .with_source(err)
    })?;
    if !real.starts_with(root) {
        return Err(Error::invalid_input(format!(
            "{path} resolves outside the project ({}); refusing to bundle it",
            real.display()
        )));
    }
    if !real.is_file() {
        return Err(Error::invalid_input(format!(
            "{path} is not a regular file"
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

/// Reads `source` with the runtime's checks (regular UTF-8 file, at most 1 MiB), writes it
/// to `path` in `staging` and describes the copy for the manifest.
fn copy_text_file(source: &Path, staging: &Path, path: &ProjectPath) -> Result<ManifestFile> {
    let text = read_small_file(source)?;
    let dest = path.resolve(staging);
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(crate::io_error("cannot create a bundle directory"))?;
    }
    fs::write(&dest, text).map_err(crate::io_error(&format!(
        "cannot write {path} into the bundle"
    )))?;
    describe(staging, path.clone())
}

/// The manifest entry of `path`, read from the bundle in `staging`.
fn describe(staging: &Path, path: ProjectPath) -> Result<ManifestFile> {
    let (sha256, size_bytes) = digest(&path.resolve(staging))?;
    Ok(ManifestFile {
        path,
        sha256,
        size_bytes,
    })
}

/// SHA-256 and size of a file.
fn digest(path: &Path) -> Result<(Sha256Hex, u64)> {
    let mut file = fs::File::open(path).map_err(crate::io_error("cannot read a bundle file"))?;
    // `sha2` 0.11 no longer implements `std::io::Write`, so the file is fed in chunks.
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    let mut size = 0_u64;
    loop {
        let read = match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => read,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(crate::io_error("cannot read a bundle file")(err)),
        };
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

/// Moves `staging` to `out`. An existing `out` is replaced only if it is empty or a previous
/// bundle (it holds a manifest that parses), so a mistyped `--out` never deletes someone's
/// directory. The old bundle is moved aside first and put back if the move fails.
fn replace_dir(staging: &Path, out: &Path) -> Result<()> {
    if !out.exists() {
        return fs::rename(staging, out)
            .map_err(crate::io_error("cannot move the bundle into place"));
    }
    let is_bundle = fs::read_to_string(out.join(MANIFEST_FILE))
        .ok()
        .and_then(|json| serde_json::from_str::<AppManifest>(&json).ok())
        .is_some();
    let is_empty = fs::read_dir(out).is_ok_and(|mut entries| entries.next().is_none());
    if !is_bundle && !is_empty {
        return Err(Error::conflict(format!(
            "{} exists and is not a Krusta bundle; choose another --out",
            out.display()
        )));
    }
    let backup = sibling(out, "old")?;
    fs::rename(out, &backup).map_err(crate::io_error("cannot move the previous bundle aside"))?;
    if let Err(err) = fs::rename(staging, out) {
        // Put the previous bundle back; if even that fails, say where it is.
        if fs::rename(&backup, out).is_err() {
            crate::say(&format!("the previous bundle is in {}", backup.display()));
        }
        return Err(crate::io_error("cannot move the bundle into place")(err));
    }
    if let Err(err) = fs::remove_dir_all(&backup) {
        // The new bundle is in place; a leftover backup is not a failed build.
        crate::say(&format!(
            "could not remove the previous bundle in {}: {err}",
            backup.display()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("krusta-cli-{name}-{}", RunId::generate()));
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
    fn digest_of_content_larger_than_one_chunk() {
        // FIPS 180-2 test vector: one million `a`, read in several chunks.
        let dir = temp_dir("digest-large");
        fs::write(dir.join("a"), vec![b'a'; 1_000_000]).unwrap();
        let (hex, size) = digest(&dir.join("a")).unwrap();
        assert_eq!(
            hex.as_str(),
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
        );
        assert_eq!(size, 1_000_000);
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

        // A file named like a manifest is not enough.
        fs::write(out.join(MANIFEST_FILE), "{}").unwrap();
        assert!(replace_dir(&staging, &out).is_err());
        assert!(out.join("precious.txt").is_file());

        fs::remove_file(out.join("precious.txt")).unwrap();
        fs::remove_file(out.join(MANIFEST_FILE)).unwrap();
        fs::write(staging.join("new"), "").unwrap();
        replace_dir(&staging, &out).unwrap();
        assert!(out.join("new").is_file());
        // Only `out` is left: no staging or backup directory behind.
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    /// A project with one agent whose instructions are `instructions`, plus a fake binary.
    fn project_with_instructions(name: &str, instructions: &[u8]) -> (PathBuf, Project) {
        let dir = temp_dir(name);
        let root = dir.join("project");
        fs::create_dir_all(root.join("agents")).unwrap();
        let config_json = r#"{"name":"demo","agents":[{"id":"a","instructions":"agents/a.md"}]}"#;
        fs::write(root.join(CONFIG_FILE), config_json).unwrap();
        fs::write(root.join("agents/a.md"), instructions).unwrap();
        fs::write(dir.join("demo"), "binary").unwrap();
        fs::create_dir_all(dir.join("staging")).unwrap();
        let project = Project {
            root: root.canonicalize().unwrap(),
            config: AppConfig::from_json(config_json).unwrap(),
            version: "0.1.0".to_owned(),
            target_dir: dir.join("target"),
        };
        (dir, project)
    }

    #[test]
    fn write_bundle_copies_instructions() {
        let (dir, project) = project_with_instructions("bundle-ok", b"Be brief.");
        let manifest =
            write_bundle(&project, &dir.join("demo"), "host", &dir.join("staging")).unwrap();
        let paths: Vec<_> = manifest.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["agents/a.md", "demo", CONFIG_FILE]);
        let copied = fs::read_to_string(dir.join("staging/agents/a.md")).unwrap();
        assert_eq!(copied, "Be brief.");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn write_bundle_refuses_instructions_the_runtime_would_refuse() {
        let max = usize::try_from(krusta_core::app::MAX_FILE_LEN).unwrap();
        for (name, instructions) in [
            ("bundle-big", vec![b'a'; max + 1]),
            ("bundle-utf8", vec![0xff, 0xfe]),
        ] {
            let (dir, project) = project_with_instructions(name, &instructions);
            let err = write_bundle(&project, &dir.join("demo"), "host", &dir.join("staging"))
                .unwrap_err();
            assert_eq!(
                err.code(),
                krusta_core::ErrorCode::InvalidInput,
                "{name}: {err}"
            );
            fs::remove_dir_all(dir).unwrap();
        }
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
