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
use crate::error::{Error, Result};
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
    ///
    /// ```
    /// use krusta_core::app::RunMode;
    ///
    /// assert_eq!(RunMode::parse(Some("dev")), RunMode::Dev);
    /// assert_eq!(RunMode::parse(Some("DEV ")), RunMode::Production);
    /// assert_eq!(RunMode::parse(None), RunMode::Production);
    /// ```
    pub fn from_env() -> Self {
        Self::parse(std::env::var(ENV_MODE).ok().as_deref())
    }

    /// Maps the value of [`ENV_MODE`] to a mode. Only the exact string `dev` means dev.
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
/// Always written with `/`, whatever the operating system. It can never leave the root:
/// absolute paths, `..`, `.`, empty segments, backslashes and control characters are
/// rejected, so joining it to the root is safe even when the file comes from someone else.
///
/// ```
/// use krusta_core::app::ProjectPath;
///
/// assert!(ProjectPath::try_from("agents/support.md").is_ok());
/// for bad in ["/etc/passwd", "../secret", "a//b", "a\\b", "./a", ""] {
///     assert!(ProjectPath::try_from(bad).is_err(), "{bad}");
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ProjectPath(String);

/// Maximum length of a [`ProjectPath`], in bytes.
pub const MAX_PROJECT_PATH_LEN: usize = 512;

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

impl TryFrom<String> for ProjectPath {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        let reason = if value.is_empty() || value.len() > MAX_PROJECT_PATH_LEN {
            Some(format!("must have 1 to {MAX_PROJECT_PATH_LEN} bytes"))
        } else if value
            .chars()
            .any(|c| c.is_control() || c == '\\' || c == ':')
        {
            Some("must not contain control characters, `\\` or `:`".to_owned())
        } else if value
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
        {
            Some("must be relative, without empty, `.` or `..` segments".to_owned())
        } else {
            None
        };
        match reason {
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
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_PROJECT_PATH_LEN,
            "pattern": "^(?!/)(?!.*(^|/)\\.{1,2}(/|$))(?!.*//)[^\\\\:\\u0000-\\u001f\\u007f]+$",
            "description": "Path relative to the project root, with `/` separators; never leaves the root."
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

/// One agent declared in [`krusta.json`](CONFIG_FILE).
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
    /// Model that answers. `None` leaves the choice to the code.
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

/// Contents of [`krusta.json`](CONFIG_FILE), the project file.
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
    pub agents: Vec<AgentConfig>,
}

/// The shape of [`AppConfig`] before the cross-field checks. Its JSON Schema is the one
/// published as `AppConfig`, so its docs are the field docs readers see.
#[derive(Deserialize, JsonSchema)]
#[schemars(rename = "AppConfig")]
/// Contents of `krusta.json`, the Krusta project file. Agent ids are unique.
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
        serde_json::from_str(json)
            .map_err(|err| Error::invalid_input(format!("invalid {CONFIG_FILE}: {err}")))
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
            .map_err(Error::backend)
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

/// What `krusta build` produced: written as [`krusta-manifest.json`](MANIFEST_FILE) at the
/// root of the bundle, next to the binary.
///
/// The bundle is everything the app needs to run: the release binary, `krusta.json` and
/// the instructions files it references. Every file is listed with its digest, so a
/// deployer can check the bundle before running it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AppManifest {
    /// Wire version of this manifest ([`WIRE_VERSION`](crate::WIRE_VERSION)).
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
    /// Every file of the bundle except the manifest itself, sorted by path.
    pub files: Vec<ManifestFile>,
}

/// Reads a UTF-8 file of at most [`MAX_FILE_LEN`] bytes.
fn read_small_file(path: &Path) -> Result<String> {
    use std::io::Read;

    let describe = |err: std::io::Error| {
        let message = format!("cannot read {}: {err}", path.display());
        if err.kind() == std::io::ErrorKind::NotFound {
            Error::invalid_input(message)
        } else {
            Error::new(crate::error::ErrorCode::Backend, message).with_source(err)
        }
    };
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
        for ok in ["a", "agents/support.md", "a/b/c.txt", "..a", "a.."] {
            assert!(ProjectPath::try_from(ok).is_ok(), "{ok}");
        }
        for bad in [
            "", "/a", "a/", "a//b", "../a", "a/../b", "a/..", ".", "./a", "a/./b", "a\\b", "C:/x",
            "c:x", "a\nb", "a\0b",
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
    fn sha256_hex() {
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
    fn add_agent_refuses_duplicates_without_changing_anything() {
        let mut config = AppConfig::new(AppName::try_from("demo").unwrap());
        config.add_agent(agent("a")).unwrap();
        assert!(config.add_agent(agent("a")).is_err());
        assert_eq!(config.agents.len(), 1);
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
