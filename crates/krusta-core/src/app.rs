//! The Krusta project file (`krusta.json`) and the build manifest.
//!
//! A Krusta app is a normal Cargo binary plus a small JSON file at the project root,
//! [`krusta.json`](CONFIG_FILE), that lists its agents. What changes often while you
//! iterate (instructions, which model answers) lives in that file and in Markdown files it
//! points to, not in Rust code. `krusta dev` restarts the already compiled binary when
//! only those files change, so you do not wait for the compiler. See RFC 0005.
//!
//! ```
//! use krusta_core::app::AppConfig;
//! use krusta_core::id::AgentId;
//!
//! let config = AppConfig::from_json(r#"{
//!     "name": "demo",
//!     "agents": [{
//!         "id": "support",
//!         "model": { "provider": "anthropic", "model": "claude-sonnet-5-5" },
//!         "instructions": "agents/support.md"
//!     }]
//! }"#)?;
//!
//! let support = AgentId::try_from("support")?;
//! let agent = config.agent(&support).expect("declared above");
//! assert_eq!(agent.instructions.as_ref().map(|p| p.as_str()), Some("agents/support.md"));
//! # Ok::<(), krusta_core::Error>(())
//! ```
//!
//! `krusta build` writes an [`AppManifest`] next to the release binary. It is a wire type:
//! Krusta Cloud reads it to deploy the app, and its JSON Schema is in `spec/schemas/`.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::connector::ModelInfo;
use crate::error::{Error, ErrorCode, Result};
use crate::id::AgentId;
use crate::time::Timestamp;

/// Name of the project file, at the project root.
pub const CONFIG_FILE: &str = "krusta.json";

/// Name of the manifest file that `krusta build` writes into the bundle.
pub const MANIFEST_FILE: &str = "krusta-manifest.json";

/// Environment variable with the run mode: `dev` or `production` (see [`RunMode`]).
pub const ENV_MODE: &str = "KRUSTA_MODE";

/// Environment variable with the address the app serves on, for example `127.0.0.1:4111`.
pub const ENV_ADDR: &str = "KRUSTA_ADDR";

/// Environment variable with the directory that holds [`CONFIG_FILE`].
pub const ENV_PROJECT_DIR: &str = "KRUSTA_PROJECT_DIR";

/// Address used when [`ENV_ADDR`] is not set.
pub const DEFAULT_ADDR: &str = "127.0.0.1:4111";

/// Largest project file or instructions file Krusta reads, in bytes (1 MiB).
pub const MAX_FILE_LEN: u64 = 1024 * 1024;

/// How the app was started.
///
/// `krusta dev` sets [`ENV_MODE`] to `dev`. Anything else, including no value, is
/// [`RunMode::Production`], so a deployed app never turns on dev-only features by accident.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunMode {
    /// Started by `krusta dev`: Studio is served and errors are verbose.
    Dev,
    /// Any other start.
    Production,
}

impl RunMode {
    /// Reads [`ENV_MODE`].
    pub fn from_env() -> Self {
        Self::parse(std::env::var(ENV_MODE).ok().as_deref())
    }

    /// Maps the value of [`ENV_MODE`] to a mode. Only the exact string `dev` means dev.
    ///
    /// ```
    /// use krusta_core::app::RunMode;
    ///
    /// assert_eq!(RunMode::parse(Some("dev")), RunMode::Dev);
    /// assert_eq!(RunMode::parse(Some("DEV ")), RunMode::Production);
    /// assert_eq!(RunMode::parse(None), RunMode::Production);
    /// ```
    pub fn parse(value: Option<&str>) -> Self {
        match value {
            Some("dev") => Self::Dev,
            _ => Self::Production,
        }
    }

    /// The value `krusta dev` puts in [`ENV_MODE`] for this mode.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dev => "dev",
            Self::Production => "production",
        }
    }
}

/// Name of a Krusta app.
///
/// Also the Cargo package name and the binary name, so it follows the stricter of their
/// rules: 1 to 64 characters among `a-z 0-9 - _`, starting with a lowercase letter.
///
/// ```
/// use krusta_core::app::AppName;
///
/// assert!(AppName::try_from("my-agent").is_ok());
/// assert!(AppName::try_from("My Agent").is_err());
/// assert!(AppName::try_from("1st").is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AppName(String);

/// Maximum length of an [`AppName`], in bytes.
pub const MAX_APP_NAME_LEN: usize = 64;

impl AppName {
    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for AppName {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        let starts_with_letter = value.chars().next().is_some_and(|c| c.is_ascii_lowercase());
        let valid_chars = value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_');
        if value.len() > MAX_APP_NAME_LEN || !starts_with_letter || !valid_chars {
            return Err(Error::invalid_input(format!(
                "app name {value:?} must have 1 to {MAX_APP_NAME_LEN} characters among a-z 0-9 - _ \
                 and start with a lowercase letter"
            )));
        }
        Ok(Self(value))
    }
}

impl TryFrom<&str> for AppName {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for AppName {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self> {
        Self::try_from(value)
    }
}

impl From<AppName> for String {
    fn from(name: AppName) -> String {
        name.0
    }
}

impl AsRef<str> for AppName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AppName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl JsonSchema for AppName {
    fn schema_name() -> Cow<'static, str> {
        "AppName".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_APP_NAME_LEN,
            "pattern": "^[a-z][a-z0-9_-]*$",
            "description": "Name of a Krusta app; also its Cargo package and binary name."
        })
    }
}

/// A path inside the project (or inside a build bundle), relative to its root.
///
/// Always written with `/`, whatever the operating system. Lexically it can never leave
/// the root, and it names the same file on Linux, macOS and Windows:
///
/// - 1 to 512 characters, segments separated by `/`, no empty segment (so no leading or
///   trailing `/`);
/// - none of `\ : * ? " < > |` and no control character (C0 or C1), which rules out drive
///   letters, UNC paths and alternate data streams;
/// - no segment ends with `.` or a space, which rules out `.` and `..` and the names
///   Windows would silently trim;
/// - no segment is a Windows device name (`CON`, `PRN`, `AUX`, `NUL`, `COM1` to `COM9`,
///   `LPT1` to `LPT9`), with or without an extension, in any case.
///
/// Symbolic links are not looked at: code that copies or serves files from a path someone
/// else wrote must also check that the file it reaches stays inside the root.
///
/// ```
/// use krusta_core::app::ProjectPath;
///
/// assert!(ProjectPath::try_from("agents/support.md").is_ok());
/// for bad in ["/etc/passwd", "../secret", "a//b", "a\\b", "./a", "", "agents/con.md"] {
///     assert!(ProjectPath::try_from(bad).is_err(), "{bad}");
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ProjectPath(String);

/// Maximum length of a [`ProjectPath`], in characters (Unicode scalar values).
pub const MAX_PROJECT_PATH_LEN: usize = 512;

/// Pattern of one path segment in the JSON Schema: allowed characters, not ending in `.` or
/// a space. No look-around, so it works in ECMAScript and in Go (RE2). Device names are
/// checked in code and described in the schema.
const PROJECT_PATH_SEGMENT: &str =
    r#"[^/\\:*?"<>|\x00-\x1f\x7f-\x9f]*[^/\\:*?"<>|\x00-\x1f\x7f-\x9f. ]"#;

impl ProjectPath {
    /// The path as a string slice, with `/` separators.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Joins this path to `root`, using the separators of the current platform.
    pub fn resolve(&self, root: &Path) -> PathBuf {
        self.0
            .split('/')
            .fold(root.to_path_buf(), |path, segment| path.join(segment))
    }
}

fn is_forbidden_path_char(c: char) -> bool {
    c.is_control() || matches!(c, '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
}

/// `CON`, `PRN`, `AUX`, `NUL`, `COM1`-`COM9` or `LPT1`-`LPT9`, ignoring case and anything
/// after the first `.`.
fn is_windows_device_name(segment: &str) -> bool {
    let stem = segment
        .split('.')
        .next()
        .unwrap_or(segment)
        .to_ascii_uppercase();
    match stem.as_bytes() {
        b"CON" | b"PRN" | b"AUX" | b"NUL" => true,
        [b'C', b'O', b'M', digit] | [b'L', b'P', b'T', digit] => (b'1'..=b'9').contains(digit),
        _ => false,
    }
}

fn project_path_problem(value: &str) -> Option<&'static str> {
    let len = value.chars().count();
    if len == 0 || len > MAX_PROJECT_PATH_LEN {
        return Some("must have 1 to 512 characters");
    }
    if value.chars().any(is_forbidden_path_char) {
        return Some("must not contain control characters or any of \\ : * ? \" < > |");
    }
    let mut segments = value.split('/');
    if segments
        .clone()
        .any(|s| s.is_empty() || s.ends_with('.') || s.ends_with(' '))
    {
        return Some("must be relative, with no empty segment and none ending in `.` or a space");
    }
    if segments.any(is_windows_device_name) {
        return Some("must not use a Windows device name (CON, NUL, COM1, ...) as a segment");
    }
    None
}

impl TryFrom<String> for ProjectPath {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        match project_path_problem(&value) {
            Some(reason) => Err(Error::invalid_input(format!("path {value:?} {reason}"))),
            None => Ok(Self(value)),
        }
    }
}

impl TryFrom<&str> for ProjectPath {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for ProjectPath {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self> {
        Self::try_from(value)
    }
}

impl From<ProjectPath> for String {
    fn from(path: ProjectPath) -> String {
        path.0
    }
}

impl AsRef<str> for ProjectPath {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProjectPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl JsonSchema for ProjectPath {
    fn schema_name() -> Cow<'static, str> {
        "ProjectPath".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let pattern = format!("^{PROJECT_PATH_SEGMENT}(/{PROJECT_PATH_SEGMENT})*$");
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_PROJECT_PATH_LEN,
            "pattern": pattern,
            "description": "Path relative to the project root, with `/` separators. No segment is empty, ends with `.` or a space, or is a Windows device name (CON, PRN, AUX, NUL, COM1-COM9, LPT1-LPT9, with any extension, in any case)."
        })
    }
}

/// Hex-encoded SHA-256 digest: exactly 64 lowercase hexadecimal characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Sha256Hex(String);

impl Sha256Hex {
    /// The digest as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Sha256Hex {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        if value.len() == 64
            && value
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            Ok(Self(value))
        } else {
            Err(Error::invalid_input(
                "SHA-256 digest must be 64 lowercase hexadecimal characters",
            ))
        }
    }
}

impl TryFrom<&str> for Sha256Hex {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for Sha256Hex {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::try_from(value)
    }
}

impl AsRef<str> for Sha256Hex {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<Sha256Hex> for String {
    fn from(digest: Sha256Hex) -> String {
        digest.0
    }
}

impl fmt::Display for Sha256Hex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl JsonSchema for Sha256Hex {
    fn schema_name() -> Cow<'static, str> {
        "Sha256Hex".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[0-9a-f]{64}$",
            "description": "Hex-encoded SHA-256 digest."
        })
    }
}

/// One agent declared in `krusta.json`.
///
/// Only what you want to change without recompiling lives here. Tools, memory and
/// everything else stay in Rust code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentConfig {
    /// Id the agent is served under (`/v1/agents/{id}`).
    pub id: AgentId,
    /// What the agent does, for people (Studio, the agent list).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Model that answers. When absent, the app's code chooses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelInfo>,
    /// Markdown file with the agent's instructions, relative to the project root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<ProjectPath>,
}

impl AgentConfig {
    /// Reads the instructions file, if one is declared.
    ///
    /// Blocking file I/O: call it at startup, or through `spawn_blocking` from async code.
    pub fn read_instructions(&self, project_dir: &Path) -> Result<Option<String>> {
        self.instructions
            .as_ref()
            .map(|path| read_small_file(&path.resolve(project_dir)))
            .transpose()
    }
}

/// Contents of `krusta.json`, the project file.
///
/// Deserializing checks that agent ids are unique. Unknown fields are ignored, so a file
/// written for a newer Krusta still loads (fields are only ever added within `v1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "RawAppConfig")]
pub struct AppConfig {
    /// Name of the app; also the Cargo package and binary name.
    pub name: AppName,
    /// Agents the app serves, in display order. Ids are unique.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    agents: Vec<AgentConfig>,
}

/// The shape of [`AppConfig`] before the cross-field checks. `schemars` requires it to
/// implement `JsonSchema` because of `#[serde(try_from)]`; the published schema keeps the
/// name and description of `AppConfig`.
#[derive(Deserialize, JsonSchema)]
struct RawAppConfig {
    /// Name of the app; also the Cargo package and binary name.
    name: AppName,
    /// Agents the app serves, in display order. Ids are unique.
    #[serde(default)]
    agents: Vec<AgentConfig>,
}

impl TryFrom<RawAppConfig> for AppConfig {
    type Error = Error;
    fn try_from(raw: RawAppConfig) -> Result<Self> {
        check_unique_agents(&raw.agents)?;
        Ok(Self {
            name: raw.name,
            agents: raw.agents,
        })
    }
}

fn check_unique_agents(agents: &[AgentConfig]) -> Result<()> {
    let mut seen = HashSet::new();
    match agents.iter().find(|agent| !seen.insert(&agent.id)) {
        Some(agent) => Err(Error::invalid_input(format!(
            "agent id {:?} is declared more than once",
            agent.id.as_str()
        ))),
        None => Ok(()),
    }
}

impl AppConfig {
    /// A project with no agents.
    pub fn new(name: AppName) -> Self {
        Self {
            name,
            agents: Vec::new(),
        }
    }

    /// Parses the contents of a project file.
    pub fn from_json(json: &str) -> Result<Self> {
        serde_json::from_str(json).map_err(|err| {
            Error::invalid_input(format!("invalid {CONFIG_FILE}: {err}")).with_source(err)
        })
    }

    /// Reads `<project_dir>/krusta.json`.
    ///
    /// Blocking file I/O: call it at startup, or through `spawn_blocking` from async code.
    pub fn load(project_dir: &Path) -> Result<Self> {
        Self::from_json(&read_small_file(&project_dir.join(CONFIG_FILE))?)
    }

    /// The project directory of a running app.
    ///
    /// In order: [`ENV_PROJECT_DIR`] (set by `krusta dev`); the directory of the running
    /// executable when it holds [`CONFIG_FILE`] (a bundle from `krusta build`); the current
    /// directory (`cargo run` from the project root).
    ///
    /// Blocking file I/O (it checks whether [`CONFIG_FILE`] exists beside the executable):
    /// call it at startup, or through `spawn_blocking` from async code.
    pub fn project_dir_from_env() -> Result<PathBuf> {
        if let Some(dir) = std::env::var_os(ENV_PROJECT_DIR) {
            return Ok(PathBuf::from(dir));
        }
        let beside_exe = std::env::current_exe()
            .ok()
            .and_then(|exe| exe.parent().map(Path::to_path_buf))
            .filter(|dir| dir.join(CONFIG_FILE).is_file());
        match beside_exe {
            Some(dir) => Ok(dir),
            None => std::env::current_dir().map_err(Error::backend),
        }
    }

    /// Agents the app serves, in display order. Ids are unique.
    ///
    /// The list itself is private so that ids stay unique: add to it with
    /// [`add_agent`](Self::add_agent).
    ///
    /// ```
    /// use krusta_core::app::AppConfig;
    ///
    /// let config = AppConfig::from_json(r#"{"name":"demo","agents":[{"id":"a"},{"id":"b"}]}"#)?;
    /// let ids: Vec<&str> = config.agents().iter().map(|agent| agent.id.as_str()).collect();
    /// assert_eq!(ids, ["a", "b"]);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    ///
    /// ```compile_fail
    /// # use krusta_core::app::{AppConfig, AppName};
    /// let mut config = AppConfig::new(AppName::try_from("demo")?);
    /// config.agents.clear(); // error: field `agents` is private
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn agents(&self) -> &[AgentConfig] {
        &self.agents
    }

    /// The agent with this id, if declared.
    pub fn agent(&self, id: &AgentId) -> Option<&AgentConfig> {
        self.agents.iter().find(|agent| &agent.id == id)
    }

    /// Adds an agent. Fails with `conflict` if the id is already declared.
    pub fn add_agent(&mut self, agent: AgentConfig) -> Result<()> {
        if self.agent(&agent.id).is_some() {
            return Err(Error::conflict(format!(
                "agent id {:?} is already declared",
                agent.id.as_str()
            )));
        }
        self.agents.push(agent);
        Ok(())
    }

    /// Pretty JSON, as written to [`CONFIG_FILE`], ending with a newline.
    pub fn to_json_pretty(&self) -> Result<String> {
        serde_json::to_string_pretty(self)
            .map(|json| json + "\n")
            .map_err(|err| Error::internal(err.to_string()).with_source(err))
    }
}

/// One file of a build bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ManifestFile {
    /// Path inside the bundle.
    pub path: ProjectPath,
    /// SHA-256 of the contents.
    pub sha256: Sha256Hex,
    /// Size in bytes.
    pub size_bytes: u64,
}

/// What `krusta build` produced: written as `krusta-manifest.json` at the
/// root of the bundle, next to the binary.
///
/// The bundle is everything the app needs to run: the release binary, `krusta.json` and
/// the instructions files it references. Every file is listed with its digest, so a
/// deployer can check the bundle before running it.
///
/// Parsing rejects a manifest that breaks the rules its field docs state. Unknown fields
/// are ignored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "RawAppManifest")]
pub struct AppManifest {
    /// Wire version of this manifest (`v1`).
    pub wire_version: String,
    /// Name of the app.
    pub name: AppName,
    /// Version of the app's Cargo package.
    pub version: String,
    /// Version of the Krusta CLI that built the bundle.
    pub krusta_version: String,
    /// When the bundle was built.
    pub built_at: Timestamp,
    /// Target triple the binary was compiled for, for example `x86_64-unknown-linux-gnu`.
    pub target: String,
    /// Path of the binary inside the bundle.
    pub entrypoint: ProjectPath,
    /// Agents declared in `krusta.json` when the bundle was built.
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
    /// Every file of the bundle except the manifest itself, sorted by path (byte order).
    pub files: Vec<ManifestFile>,
}

/// The shape of [`AppManifest`] before [`AppManifest::validate`]. Like [`RawAppConfig`],
/// it implements `JsonSchema` only because `#[serde(try_from)]` requires it; the published
/// schema keeps the name and description of `AppManifest`.
#[derive(Deserialize, JsonSchema)]
struct RawAppManifest {
    /// Wire version of this manifest (`v1`).
    wire_version: String,
    /// Name of the app.
    name: AppName,
    /// Version of the app's Cargo package.
    version: String,
    /// Version of the Krusta CLI that built the bundle.
    krusta_version: String,
    /// When the bundle was built.
    built_at: Timestamp,
    /// Target triple the binary was compiled for, for example `x86_64-unknown-linux-gnu`.
    target: String,
    /// Path of the binary inside the bundle.
    entrypoint: ProjectPath,
    /// Agents declared in `krusta.json` when the bundle was built.
    #[serde(default)]
    agents: Vec<AgentConfig>,
    /// Every file of the bundle except the manifest itself, sorted by path (byte order).
    files: Vec<ManifestFile>,
}

impl TryFrom<RawAppManifest> for AppManifest {
    type Error = Error;
    fn try_from(raw: RawAppManifest) -> Result<Self> {
        let manifest = Self {
            wire_version: raw.wire_version,
            name: raw.name,
            version: raw.version,
            krusta_version: raw.krusta_version,
            built_at: raw.built_at,
            target: raw.target,
            entrypoint: raw.entrypoint,
            agents: raw.agents,
            files: raw.files,
        };
        manifest.validate()?;
        Ok(manifest)
    }
}

impl AppManifest {
    /// Checks the rules the field docs state: wire version `v1`, files sorted by path
    /// without duplicates, and the entrypoint listed among the files.
    ///
    /// `krusta build` calls it before writing. Deserialization calls it too, so a manifest
    /// read from JSON is already checked; call it again after changing fields by hand.
    pub fn validate(&self) -> Result<()> {
        if self.wire_version != crate::WIRE_VERSION {
            return Err(Error::invalid_input(format!(
                "manifest wire version {:?} is not {:?}",
                self.wire_version,
                crate::WIRE_VERSION
            )));
        }
        if self
            .files
            .windows(2)
            .any(|pair| pair[0].path >= pair[1].path)
        {
            return Err(Error::invalid_input(
                "manifest files must be sorted by path, without duplicates",
            ));
        }
        if !self.files.iter().any(|file| file.path == self.entrypoint) {
            return Err(Error::invalid_input(format!(
                "manifest entrypoint {:?} is not among its files",
                self.entrypoint.as_str()
            )));
        }
        check_unique_agents(&self.agents)
    }
}

/// Reads a project file (such as [`CONFIG_FILE`] or an instructions file) the way the
/// runtime does: it must be a regular UTF-8 file of at most [`MAX_FILE_LEN`] bytes.
///
/// A missing, oversized, non-UTF-8 or non-regular file is an `invalid_input` error; other
/// I/O failures are `backend` errors. Blocking file I/O: call it through `spawn_blocking`
/// from async code.
///
/// ```
/// use krusta_core::app::{MAX_FILE_LEN, read_small_file};
///
/// let dir = std::env::temp_dir().join(format!("krusta-doc-{}", std::process::id()));
/// std::fs::create_dir_all(&dir)?;
/// let small = dir.join("agent.md");
/// std::fs::write(&small, "You are helpful.")?;
/// assert_eq!(read_small_file(&small)?, "You are helpful.");
///
/// let big = dir.join("big.md");
/// std::fs::write(&big, vec![b'a'; MAX_FILE_LEN as usize + 1])?;
/// assert!(read_small_file(&big).is_err());
/// assert!(read_small_file(&dir).is_err()); // not a regular file
/// std::fs::remove_dir_all(&dir)?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn read_small_file(path: &Path) -> Result<String> {
    use std::io::Read;

    let describe = |err: std::io::Error| {
        let message = format!("cannot read {}: {err}", path.display());
        if matches!(
            err.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData
        ) {
            Error::invalid_input(message).with_source(err)
        } else {
            Error::new(ErrorCode::Backend, message).with_source(err)
        }
    };
    // Refuse FIFOs, devices and directories before opening: reading them could block.
    if !std::fs::metadata(path).map_err(describe)?.is_file() {
        return Err(Error::invalid_input(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    let file = std::fs::File::open(path).map_err(describe)?;
    let mut text = String::new();
    file.take(MAX_FILE_LEN + 1)
        .read_to_string(&mut text)
        .map_err(describe)?;
    if text.len() as u64 > MAX_FILE_LEN {
        return Err(Error::invalid_input(format!(
            "{} is larger than {MAX_FILE_LEN} bytes",
            path.display()
        )));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agent(id: &str) -> AgentConfig {
        AgentConfig {
            id: AgentId::try_from(id).unwrap(),
            description: None,
            model: None,
            instructions: None,
        }
    }

    #[test]
    fn app_names() {
        for ok in ["a", "demo", "my-agent_2", &"a".repeat(MAX_APP_NAME_LEN)] {
            assert!(AppName::try_from(ok).is_ok(), "{ok}");
        }
        for bad in ["", "Demo", "-a", "_a", "9a", "a b", "a.b", &"a".repeat(65)] {
            assert!(AppName::try_from(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn project_paths() {
        for ok in [
            "a",
            "agents/support.md",
            "a/b/c.txt",
            "..a",
            ".env",
            "console.md",
            "com10",
            "lpt0.txt",
            "\u{e9}",
        ] {
            assert!(ProjectPath::try_from(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "/a",
            "a/",
            "a//b",
            "../a",
            "a/../b",
            "a/..",
            ".",
            "./a",
            "a/./b",
            "a\\b",
            "C:/x",
            "c:x",
            "a\nb",
            "a\0b",
            "a\u{85}b",
            "a.",
            "a ",
            "a./b",
            "...",
            "a..",
            "CON",
            "agents/con.md",
            "Nul.txt.md",
            "aux",
            "COM1",
            "lpt9.md",
            "a*b",
            "a?b",
            "a|b",
            "a<b",
            "a>b",
            "a\"b",
            "//srv/share",
        ] {
            assert!(ProjectPath::try_from(bad).is_err(), "{bad:?}");
        }
        let resolved = ProjectPath::try_from("agents/support.md")
            .unwrap()
            .resolve(Path::new("root"));
        assert_eq!(
            resolved,
            Path::new("root").join("agents").join("support.md")
        );
    }

    #[test]
    fn path_length_counts_characters() {
        assert!(ProjectPath::try_from("\u{e9}".repeat(MAX_PROJECT_PATH_LEN)).is_ok());
        assert!(ProjectPath::try_from("\u{e9}".repeat(MAX_PROJECT_PATH_LEN + 1)).is_err());
    }

    #[test]
    fn path_schema_pattern_has_no_look_around() {
        let schema = serde_json::to_value(schemars::schema_for!(ProjectPath)).unwrap();
        let pattern = schema["pattern"].as_str().unwrap();
        assert!(!pattern.contains("(?"), "{pattern}");
    }

    #[test]
    fn manifest_validation() {
        let digest = Sha256Hex::try_from("0".repeat(64)).unwrap();
        let file = |path: &str| ManifestFile {
            path: ProjectPath::try_from(path).unwrap(),
            sha256: digest.clone(),
            size_bytes: 1,
        };
        let mut manifest = AppManifest {
            wire_version: crate::WIRE_VERSION.to_owned(),
            name: AppName::try_from("demo").unwrap(),
            version: "0.1.0".to_owned(),
            krusta_version: "0.0.0".to_owned(),
            built_at: Timestamp(0),
            target: "x86_64-unknown-linux-gnu".to_owned(),
            entrypoint: ProjectPath::try_from("demo").unwrap(),
            agents: vec![],
            files: vec![file("demo"), file("krusta.json")],
        };
        assert!(manifest.validate().is_ok());
        manifest.files.reverse();
        assert!(manifest.validate().is_err(), "unsorted");
        manifest.files = vec![file("demo"), file("demo")];
        assert!(manifest.validate().is_err(), "duplicate");
        manifest.files = vec![file("krusta.json")];
        assert!(manifest.validate().is_err(), "entrypoint missing");
        manifest.files = vec![file("demo")];
        manifest.wire_version = "v2".to_owned();
        assert!(manifest.validate().is_err(), "wire version");
    }

    #[test]
    fn manifest_parsing_validates() {
        let digest = "0".repeat(64);
        let manifest = |files: &str| {
            format!(
                r#"{{"wire_version":"v1","name":"demo","version":"0.1.0","krusta_version":"0.0.0",
                "built_at":0,"target":"x86_64-unknown-linux-gnu","entrypoint":"demo","files":{files}}}"#
            )
        };
        let ok = manifest(&format!(
            r#"[{{"path":"demo","sha256":"{digest}","size_bytes":1}}]"#
        ));
        let parsed: AppManifest = serde_json::from_str(&ok).unwrap();
        assert_eq!(parsed.entrypoint.as_str(), "demo");
        let no_entrypoint = manifest(&format!(
            r#"[{{"path":"other","sha256":"{digest}","size_bytes":1}}]"#
        ));
        let err = serde_json::from_str::<AppManifest>(&no_entrypoint).unwrap_err();
        assert!(err.to_string().contains("entrypoint"), "{err}");
        let wrong_version = ok.replace(r#""wire_version":"v1""#, r#""wire_version":"v2""#);
        assert!(serde_json::from_str::<AppManifest>(&wrong_version).is_err());
    }

    #[test]
    fn sha256_hex() {
        let digest: Sha256Hex = "a".repeat(64).parse().unwrap();
        assert_eq!(AsRef::<str>::as_ref(&digest), digest.as_str());
        assert!("A".parse::<Sha256Hex>().is_err());
        assert!(Sha256Hex::try_from("a".repeat(64)).is_ok());
        assert!(Sha256Hex::try_from("A".repeat(64)).is_err());
        assert!(Sha256Hex::try_from("a".repeat(63)).is_err());
    }

    #[test]
    fn config_round_trip_and_unknown_fields() {
        let json = r#"{"$schema":"x","name":"demo","future":1,
            "agents":[{"id":"a","instructions":"agents/a.md","later":true}]}"#;
        let config = AppConfig::from_json(json).unwrap();
        assert_eq!(config.name.as_str(), "demo");
        let again = AppConfig::from_json(&config.to_json_pretty().unwrap()).unwrap();
        assert_eq!(again, config);
    }

    #[test]
    fn config_rejects_duplicate_agents_and_bad_paths() {
        let dup = r#"{"name":"demo","agents":[{"id":"a"},{"id":"a"}]}"#;
        assert!(AppConfig::from_json(dup).is_err());
        let escape = r#"{"name":"demo","agents":[{"id":"a","instructions":"../x.md"}]}"#;
        assert!(AppConfig::from_json(escape).is_err());
    }

    #[test]
    fn config_parse_errors_keep_their_source() {
        let err = AppConfig::from_json("not json").unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert!(std::error::Error::source(&err).is_some());

        let missing = std::env::temp_dir().join("krusta-no-such-file-228.json");
        let err = read_small_file(&missing).unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn add_agent_refuses_duplicates_without_changing_anything() {
        let mut config = AppConfig::new(AppName::try_from("demo").unwrap());
        config.add_agent(agent("a")).unwrap();
        assert!(config.add_agent(agent("a")).is_err());
        assert_eq!(config.agents().len(), 1);
    }

    #[test]
    fn load_reads_instructions() {
        let dir = std::env::temp_dir().join(format!("krusta-app-{}", crate::id::RunId::generate()));
        std::fs::create_dir_all(dir.join("agents")).unwrap();
        std::fs::write(
            dir.join(CONFIG_FILE),
            r#"{"name":"demo","agents":[{"id":"a","instructions":"agents/a.md"},{"id":"b"}]}"#,
        )
        .unwrap();
        std::fs::write(dir.join("agents").join("a.md"), "Be brief.").unwrap();
        let config = AppConfig::load(&dir).unwrap();
        let a = config.agent(&AgentId::try_from("a").unwrap()).unwrap();
        assert_eq!(
            a.read_instructions(&dir).unwrap().as_deref(),
            Some("Be brief.")
        );
        let b = config.agent(&AgentId::try_from("b").unwrap()).unwrap();
        assert_eq!(b.read_instructions(&dir).unwrap(), None);
        assert!(AppConfig::load(&dir.join("missing")).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn run_mode_only_exact_dev() {
        assert_eq!(RunMode::parse(Some("dev")), RunMode::Dev);
        for other in [
            None,
            Some(""),
            Some("Dev"),
            Some("production"),
            Some("dev "),
        ] {
            assert_eq!(RunMode::parse(other), RunMode::Production);
        }
        assert_eq!(RunMode::parse(Some(RunMode::Dev.as_str())), RunMode::Dev);
    }
}
