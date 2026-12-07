//! Validated identifiers ("parse, don't validate").
//!
//! Every identifier is a *newtype*: a struct with a single private `String` field. You can
//! only get one through [`TryFrom`] / [`FromStr`](std::str::FromStr) (or Serde, which calls
//! the same validation), so a `ThreadId` that exists is always valid. Functions that take a
//! `ThreadId` never re-check it, and a `RunId` cannot be passed where a `ThreadId` is expected.
//!
//! Rules shared by all ids, so they are safe in URLs, file names and every backend:
//! 1 to 128 ASCII characters among `A-Z a-z 0-9 _ - . :`.

use std::borrow::Cow;
use std::fmt;

use crate::error::Error;

/// Maximum length of an identifier, in bytes.
pub const MAX_ID_LEN: usize = 128;

/// Builds a new unique id: `<prefix>_<time><counter><random>`, all lowercase hex.
///
/// Unique within a process and, with overwhelming probability, across processes. Not a
/// secret: do not use ids as tokens.
fn generate_raw(prefix: &str) -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let millis = crate::time::Timestamp::now().as_millis();
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    // `RandomState` is seeded randomly by the standard library: a cheap source of entropy
    // that avoids a dependency on `rand` in the core crate.
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(count);
    let random = hasher.finish();
    format!("{prefix}_{millis:011x}{:04x}{random:016x}", count & 0xffff)
}

/// JSON Schema pattern of the ids [`validate_id`] accepts: allowed characters, at least one
/// of them not a dot. No look-around, so it works in ECMAScript and in Go (RE2).
pub(crate) const ID_PATTERN: &str = "^[A-Za-z0-9_.:-]*[A-Za-z0-9_:-][A-Za-z0-9_.:-]*$";

fn validate_id(kind: &str, value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > MAX_ID_LEN {
        return Err(Error::invalid_input(format!(
            "{kind} must have 1 to {MAX_ID_LEN} characters, got {}",
            value.len()
        )));
    }
    if let Some(bad) = value
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':')))
    {
        return Err(Error::invalid_input(format!(
            "{kind} contains invalid character {bad:?}"
        )));
    }
    // `.` and `..` are path segments with a meaning in URLs and file paths: an id that is
    // only dots would be normalized away (`/v1/runs/../events` is `/v1/events`).
    if value.bytes().all(|b| b == b'.') {
        return Err(Error::invalid_input(format!(
            "{kind} must not consist only of dots"
        )));
    }
    Ok(())
}

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident, $kind:literal, $prefix:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        #[derive(serde::Serialize, serde::Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            /// Generates a new unique id.
            #[doc = concat!("The prefix is `", $prefix, "_`.")]
            pub fn generate() -> Self {
                Self(generate_raw($prefix))
            }

            /// The id as a string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = Error;
            fn try_from(value: String) -> Result<Self, Error> {
                validate_id($kind, &value)?;
                Ok(Self(value))
            }
        }

        impl TryFrom<&str> for $name {
            type Error = Error;
            fn try_from(value: &str) -> Result<Self, Error> {
                Self::try_from(value.to_owned())
            }
        }

        impl std::str::FromStr for $name {
            type Err = Error;
            fn from_str(value: &str) -> Result<Self, Error> {
                Self::try_from(value)
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl schemars::JsonSchema for $name {
            fn schema_name() -> Cow<'static, str> {
                stringify!($name).into()
            }

            fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({
                    "type": "string",
                    "minLength": 1,
                    "maxLength": MAX_ID_LEN,
                    "pattern": ID_PATTERN,
                    "description": concat!("Identifier of a ", $kind, ".")
                })
            }
        }
    };
}

define_id!(
    /// Identifies an agent registered in a Krusta app (for example `support`).
    AgentId,
    "agent",
    "agent"
);
define_id!(
    /// Identifies a conversation thread.
    ThreadId,
    "thread",
    "thr"
);
define_id!(
    /// Identifies a message inside a thread.
    MessageId,
    "message",
    "msg"
);
define_id!(
    /// Identifies one execution of an agent or workflow.
    RunId,
    "run",
    "run"
);
define_id!(
    /// Identifies who owns threads and memory (a user, a tenant, ...).
    ResourceId,
    "resource",
    "res"
);
define_id!(
    /// Identifies a tool call proposed by a model, so its result can be matched to it.
    ToolCallId,
    "tool call",
    "call"
);
define_id!(
    /// Identifies a job in a [`Queue`](crate::connector::Queue).
    JobId,
    "job",
    "job"
);
define_id!(
    /// Identifies a live sandbox.
    SandboxId,
    "sandbox",
    "sbx"
);
define_id!(
    /// Identifies one executor process (a server replica, a queue worker) when it claims
    /// runs ([`RunClaim`](crate::claim::RunClaim)). Generate one per process.
    ///
    /// ```
    /// use krusta_core::id::WorkerId;
    ///
    /// let worker = WorkerId::generate();
    /// assert!(worker.as_str().starts_with("wrk_"));
    /// ```
    WorkerId,
    "worker",
    "wrk"
);

define_id!(
    /// Identifies a tenant: the isolation boundary inside one app (RFC 0011). Every stored
    /// record carries one, and ids of other kinds are unique only within their tenant.
    ///
    /// ```
    /// use krusta_core::id::TenantId;
    ///
    /// assert_eq!(TenantId::local().as_str(), "default");
    /// assert!(TenantId::try_from("acme").is_ok());
    /// ```
    TenantId,
    "tenant",
    "ten"
);
define_id!(
    /// Identifies a project inside a tenant: an optional grouping of threads, knowledge,
    /// sources, budget and keys (RFC 0011).
    ProjectId,
    "project",
    "prj"
);
define_id!(
    /// Identifies a knowledge source in a tenant: a repository, a document collection, a
    /// site (RFC 0011).
    SourceId,
    "source",
    "src"
);
define_id!(
    /// Identifies a service account in a tenant: the identity behind an API key (RFC 0011).
    ServiceAccountId,
    "service account",
    "svc"
);
define_id!(
    /// Identifies a dataset in a tenant: a named, versioned list of items (RFC 0017).
    DatasetId,
    "dataset",
    "ds"
);
define_id!(
    /// Identifies an item of a dataset (RFC 0017). Unique within its dataset.
    DatasetItemId,
    "dataset item",
    "dsi"
);

define_id!(
    /// Identifies an experiment in a tenant: one run of a target over a dataset version
    /// (RFC 0017).
    ExperimentId,
    "experiment",
    "exp"
);
define_id!(
    /// Identifies a stored score (RFC 0017). Built by
    /// [`score_id`](crate::feedback::score_id) from what the score is about, so a score
    /// written again replaces the earlier one.
    ScoreId,
    "score",
    "sc"
);
define_id!(
    /// Identifies an annotation queue in a tenant (RFC 0017).
    AnnotationQueueId,
    "annotation queue",
    "aq"
);

/// The tenant of local use and single-tenant servers.
const LOCAL_TENANT: &str = "default";

impl TenantId {
    /// The implicit tenant of local use and single-tenant servers: `default`.
    pub fn local() -> Self {
        Self(LOCAL_TENANT.to_owned())
    }

    /// Whether this is the [`local`](Self::local) tenant, `default`.
    ///
    /// ```
    /// use krusta_core::id::TenantId;
    ///
    /// assert!(TenantId::local().is_local());
    /// assert!(!TenantId::try_from("acme")?.is_local());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn is_local(&self) -> bool {
        self.0 == LOCAL_TENANT
    }
}

/// Maximum length of a [`UserId`], in characters.
pub const MAX_USER_ID_LEN: usize = 256;

/// JSON Schema pattern of the user ids [`UserId`] accepts: no control characters. The
/// class holds the characters themselves, which JSON escapes as `\u0000`, not regex
/// `\u` escapes, which Go's RE2 does not take.
pub(crate) const USER_ID_PATTERN: &str = "^[^\u{0}-\u{1f}\u{7f}-\u{9f}]+$";

/// A user, as the application's authenticator names it (RFC 0011).
///
/// Not a `define_id!` id: user ids come from identity providers (emails, `auth0|123`), so
/// the rule is 1 to 256 characters with no control characters. Validated by [`TryFrom`], also
/// on the wire.
///
/// ```
/// use krusta_core::id::UserId;
///
/// assert!(UserId::try_from("auth0|123").is_ok());
/// assert!(UserId::try_from("ana@example.com").is_ok());
/// assert!(UserId::try_from("").is_err());
/// assert!(UserId::try_from("line\nbreak").is_err());
/// ```
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct UserId(Cow<'static, str>);

/// Whether `id` follows the [`UserId`] rule. A `const fn`, so [`UserId::from_static`] can
/// check literals at compile time.
const fn is_valid_user_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    let mut chars = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // C0 controls and DEL, then C1 controls (U+0080..=U+009F, encoded C2 80..=C2 9F).
        if b < 0x20 || b == 0x7f {
            return false;
        }
        if b == 0xc2 && i + 1 < bytes.len() && bytes[i + 1] >= 0x80 && bytes[i + 1] <= 0x9f {
            return false;
        }
        // Count characters by their first byte (continuation bytes are 10xxxxxx).
        if b & 0xc0 != 0x80 {
            chars += 1;
        }
        i += 1;
    }
    chars >= 1 && chars <= MAX_USER_ID_LEN
}

impl UserId {
    /// Builds a user id from a string literal, checked at compile time in `const` context.
    ///
    /// ```
    /// use krusta_core::id::UserId;
    ///
    /// const ANA: UserId = UserId::from_static("ana");
    /// assert_eq!(ANA.as_str(), "ana");
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if `id` is invalid. In a `const` item this panic becomes a compile error,
    /// which is the intended use.
    pub const fn from_static(id: &'static str) -> Self {
        assert!(
            is_valid_user_id(id),
            "invalid user id: use 1 to 256 characters without control characters"
        );
        Self(Cow::Borrowed(id))
    }

    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for UserId {
    type Error = Error;
    fn try_from(value: String) -> Result<Self, Error> {
        let len = value.chars().count();
        if len == 0 || len > MAX_USER_ID_LEN {
            return Err(Error::invalid_input(format!(
                "user id must have 1 to {MAX_USER_ID_LEN} characters, got {len}"
            )));
        }
        if value.chars().any(char::is_control) {
            return Err(Error::invalid_input(
                "user id must not contain control characters",
            ));
        }
        Ok(Self(Cow::Owned(value)))
    }
}

impl TryFrom<&str> for UserId {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self, Error> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for UserId {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self, Error> {
        Self::try_from(value)
    }
}

impl From<UserId> for String {
    fn from(id: UserId) -> String {
        id.0.into_owned()
    }
}

impl AsRef<str> for UserId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for UserId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl schemars::JsonSchema for UserId {
    fn schema_name() -> Cow<'static, str> {
        "UserId".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_USER_ID_LEN,
            "pattern": USER_ID_PATTERN,
            "description": "A user, as the application's authenticator names it: 1 to 256 characters with no control characters."
        })
    }
}

/// Name of a tool as the model sees it.
///
/// Stricter than ids because model providers are: 1 to 64 characters among
/// `A-Z a-z 0-9 _ -`.
///
/// Names known at compile time use [`ToolName::from_static`], which is a `const fn`: an
/// invalid literal is a **compile error** when used in a `const`, not a runtime failure.
///
/// ```
/// use krusta_core::id::ToolName;
///
/// const WEATHER: ToolName = ToolName::from_static("get_weather");
/// assert_eq!(WEATHER.as_str(), "get_weather");
///
/// // Names from runtime data go through `TryFrom` and return a `Result`.
/// assert!(ToolName::try_from("get weather").is_err());
/// ```
///
/// ```compile_fail
/// use krusta_core::id::ToolName;
/// const BAD: ToolName = ToolName::from_static("has space"); // does not compile
/// ```
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct ToolName(Cow<'static, str>);

/// Maximum length of a [`ToolName`], in bytes.
pub const MAX_TOOL_NAME_LEN: usize = 64;

const fn is_valid_tool_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_TOOL_NAME_LEN {
        return false;
    }
    // `for` loops are not allowed in `const fn` yet, so this is a `while` loop.
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if !(b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
            return false;
        }
        i += 1;
    }
    true
}

impl ToolName {
    /// Builds a tool name from a string literal, checked at compile time in `const` context.
    ///
    /// # Panics
    ///
    /// Panics if `name` is invalid. In a `const` item this panic becomes a compile error,
    /// which is the intended use.
    pub const fn from_static(name: &'static str) -> Self {
        assert!(
            is_valid_tool_name(name),
            "invalid tool name: use 1 to 64 characters among A-Z a-z 0-9 _ -"
        );
        Self(Cow::Borrowed(name))
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl schemars::JsonSchema for ToolName {
    fn schema_name() -> Cow<'static, str> {
        "ToolName".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_TOOL_NAME_LEN,
            "pattern": "^[A-Za-z0-9_-]+$",
            "description": "Name of a tool as the model sees it."
        })
    }
}

impl TryFrom<String> for ToolName {
    type Error = Error;
    fn try_from(value: String) -> Result<Self, Error> {
        if is_valid_tool_name(&value) {
            Ok(Self(Cow::Owned(value)))
        } else {
            Err(Error::invalid_input(format!(
                "tool name {value:?} must have 1 to {MAX_TOOL_NAME_LEN} characters among A-Z a-z 0-9 _ -"
            )))
        }
    }
}

impl TryFrom<&str> for ToolName {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self, Error> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for ToolName {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self, Error> {
        Self::try_from(value)
    }
}

impl AsRef<str> for ToolName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<ToolName> for String {
    fn from(name: ToolName) -> String {
        name.0.into_owned()
    }
}

impl fmt::Display for ToolName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Stable name of a scorer (RFC 0016), such as `faithfulness` or `called_tool`. Same rules
/// as [`ToolName`]: 1 to 64 characters among `A-Z a-z 0-9 _ -`.
///
/// Stored scores are grouped by it, so a built-in scorer never changes its name. Names
/// known at compile time use [`ScorerName::from_static`], a `const fn`.
///
/// ```
/// use krusta_core::id::ScorerName;
///
/// const RELEVANCY: ScorerName = ScorerName::from_static("answer_relevancy");
/// assert_eq!(RELEVANCY.as_str(), "answer_relevancy");
/// assert!(ScorerName::try_from("answer relevancy").is_err());
/// ```
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct ScorerName(Cow<'static, str>);

impl ScorerName {
    /// Builds a scorer name from a string literal, checked at compile time in `const`
    /// context.
    ///
    /// # Panics
    ///
    /// Panics if `name` is invalid. In a `const` item this panic becomes a compile error,
    /// which is the intended use.
    pub const fn from_static(name: &'static str) -> Self {
        assert!(
            is_valid_tool_name(name),
            "invalid scorer name: use 1 to 64 characters among A-Z a-z 0-9 _ -"
        );
        Self(Cow::Borrowed(name))
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl schemars::JsonSchema for ScorerName {
    fn schema_name() -> Cow<'static, str> {
        "ScorerName".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": MAX_TOOL_NAME_LEN,
            "pattern": "^[A-Za-z0-9_-]+$",
            "description": "Stable name of a scorer."
        })
    }
}

impl TryFrom<String> for ScorerName {
    type Error = Error;
    fn try_from(value: String) -> Result<Self, Error> {
        if is_valid_tool_name(&value) {
            Ok(Self(Cow::Owned(value)))
        } else {
            Err(Error::invalid_input(format!(
                "scorer name {value:?} must have 1 to {MAX_TOOL_NAME_LEN} characters among A-Z a-z 0-9 _ -"
            )))
        }
    }
}

impl TryFrom<&str> for ScorerName {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self, Error> {
        Self::try_from(value.to_owned())
    }
}

impl std::str::FromStr for ScorerName {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self, Error> {
        Self::try_from(value)
    }
}

impl AsRef<str> for ScorerName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<ScorerName> for String {
    fn from(name: ScorerName) -> String {
        name.0.into_owned()
    }
}

impl fmt::Display for ScorerName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Defines a name with the rules of [`ToolName`]: 1 to 64 characters among
/// `A-Z a-z 0-9 _ -`, built through `TryFrom` and checked on deserialization. The long form
/// takes another validator, the rule it states in errors and the matching JSON Schema
/// pattern.
macro_rules! define_name {
    ($(#[$meta:meta])* $name:ident, $kind:literal, $schema_description:literal) => {
        define_name!(
            $(#[$meta])* $name,
            $kind,
            $schema_description,
            is_valid_tool_name,
            "A-Z a-z 0-9 _ -",
            "^[A-Za-z0-9_-]+$"
        );
    };
    (
        $(#[$meta:meta])* $name:ident,
        $kind:literal,
        $schema_description:literal,
        $is_valid:path,
        $rule:literal,
        $pattern:literal
    ) => {
        $(#[$meta])*
        #[derive(
            Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize,
            serde::Deserialize,
        )]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            /// The name as a string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl schemars::JsonSchema for $name {
            fn schema_name() -> Cow<'static, str> {
                stringify!($name).into()
            }

            fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({
                    "type": "string",
                    "minLength": 1,
                    "maxLength": MAX_TOOL_NAME_LEN,
                    "pattern": $pattern,
                    "description": $schema_description
                })
            }
        }

        impl TryFrom<String> for $name {
            type Error = Error;
            fn try_from(value: String) -> Result<Self, Error> {
                if $is_valid(&value) {
                    Ok(Self(value))
                } else {
                    Err(Error::invalid_input(format!(
                        concat!($kind, " {:?} must have 1 to {} characters among ", $rule),
                        value, MAX_TOOL_NAME_LEN
                    )))
                }
            }
        }

        impl TryFrom<&str> for $name {
            type Error = Error;
            fn try_from(value: &str) -> Result<Self, Error> {
                Self::try_from(value.to_owned())
            }
        }

        impl std::str::FromStr for $name {
            type Err = Error;
            fn from_str(value: &str) -> Result<Self, Error> {
                Self::try_from(value)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<$name> for String {
            fn from(name: $name) -> String {
                name.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

define_name!(
    /// Name of a lease that workers sharing a store hold one at a time, such as
    /// `run_recovery` for the worker that restarts lapsed runs (RFC 0012). Same rules as
    /// [`ToolName`].
    ///
    /// ```
    /// use krusta_core::id::LeaseName;
    ///
    /// assert_eq!(LeaseName::try_from("run_recovery")?.as_str(), "run_recovery");
    /// assert!(LeaseName::try_from("run recovery").is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    LeaseName,
    "lease name",
    "Name of a lease held by one worker at a time."
);
define_name!(
    /// Name of a dataset, unique in its tenant (RFC 0017). Same rules as [`ToolName`]: 1 to
    /// 64 characters among `A-Z a-z 0-9 _ -`. Other records reference the dataset by its
    /// [`DatasetId`], so a rename breaks nothing.
    ///
    /// ```
    /// use krusta_core::id::DatasetName;
    ///
    /// assert_eq!(DatasetName::try_from("support-golden")?.as_str(), "support-golden");
    /// assert!(DatasetName::try_from("support golden").is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    DatasetName,
    "dataset name",
    "Name of a dataset, unique in its tenant."
);
define_name!(
    /// Name of an external event a run can wait for (a durable wait, RFC 0012), such as
    /// `payment_received`. Same rules as [`ToolName`]: 1 to 64 characters among
    /// `A-Z a-z 0-9 _ -`.
    ///
    /// ```
    /// use krusta_core::id::SignalName;
    ///
    /// assert!(SignalName::try_from("payment_received").is_ok());
    /// assert!(SignalName::try_from("payment received").is_err());
    /// ```
    SignalName,
    "signal name",
    "Name of an external event a run waits for."
);

/// Whether `name` is a valid [`ProviderName`]: 1 to 64 characters among
/// `A-Z a-z 0-9 _ - .`, not only dots.
fn is_valid_provider_name(name: &str) -> bool {
    (1..=MAX_TOOL_NAME_LEN).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && !name.bytes().all(|b| b == b'.')
}

define_name!(
    /// Name of a model provider, as in OpenTelemetry's `gen_ai.provider.name`, such as
    /// `anthropic`, `openai` or `gcp.gemini`: 1 to 64 characters among
    /// `A-Z a-z 0-9 _ - .`, not only dots. [`ModelInfo::provider_name`] builds one from
    /// the name a model provider reports.
    ///
    /// [`ModelInfo::provider_name`]: crate::connector::ModelInfo::provider_name
    ///
    /// ```
    /// use krusta_core::id::ProviderName;
    ///
    /// assert_eq!(ProviderName::try_from("anthropic")?.as_str(), "anthropic");
    /// assert!(ProviderName::try_from("azure.ai.openai").is_ok());
    /// assert!(ProviderName::try_from("..").is_err());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    ProviderName,
    "provider name",
    "Name of a model provider, as in OpenTelemetry's gen_ai.provider.name.",
    is_valid_provider_name,
    "A-Z a-z 0-9 _ - . (not only dots)",
    "^[A-Za-z0-9_.-]*[A-Za-z0-9_-][A-Za-z0-9_.-]*$"
);

define_name!(
    /// Name of a secret within its owner (the app, a tenant or a project), such as
    /// `anthropic_api_key`. Same rules as [`ToolName`]. A name, never the secret's value.
    ///
    /// ```
    /// use krusta_core::id::SecretName;
    ///
    /// assert!(SecretName::try_from("anthropic_api_key").is_ok());
    /// assert!(SecretName::try_from("").is_err());
    /// ```
    SecretName,
    "secret name",
    "Name of a secret within its owner."
);

#[cfg(test)]
mod tests {

    #[test]
    fn dot_only_ids_are_rejected() {
        for bad in [".", "..", "..."] {
            assert!(super::validate_id("id", bad).is_err(), "{bad}");
        }
        assert!(super::validate_id("id", "a.b").is_ok());
        assert!(super::validate_id("id", ".hidden").is_ok());
    }
    use super::*;

    #[test]
    fn id_schema_requires_a_character_that_is_not_a_dot() {
        let schema = schemars::schema_for!(ThreadId);
        assert_eq!(schema.get("pattern").unwrap(), ID_PATTERN);
        // The middle class is the allowed set without `.`, so `.` and `..` cannot match.
        assert_eq!(
            ID_PATTERN,
            "^[A-Za-z0-9_.:-]*[A-Za-z0-9_:-][A-Za-z0-9_.:-]*$"
        );
    }

    #[test]
    fn accepts_valid_ids() {
        for ok in ["t_1", "thread-2024.01:abc", "A", &"x".repeat(MAX_ID_LEN)] {
            assert!(ThreadId::try_from(ok).is_ok(), "{ok}");
        }
    }

    #[test]
    fn rejects_invalid_ids() {
        for bad in [
            "",
            "has space",
            "slash/no",
            "acentuação",
            &"x".repeat(MAX_ID_LEN + 1),
        ] {
            let err = ThreadId::try_from(bad).unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{bad}");
        }
    }

    #[test]
    fn serde_runs_the_same_validation() {
        let ok: ThreadId = serde_json::from_str("\"t_1\"").unwrap();
        assert_eq!(ok.as_str(), "t_1");
        assert!(serde_json::from_str::<ThreadId>("\"bad id\"").is_err());
    }

    #[test]
    fn generated_ids_are_valid_and_unique() {
        let a = RunId::generate();
        let b = RunId::generate();
        assert_ne!(a, b);
        assert!(a.as_str().starts_with("run_"));
        assert!(RunId::try_from(a.as_str()).is_ok());
    }

    #[test]
    fn tool_names_follow_provider_rules() {
        assert!(ToolName::try_from("get_weather").is_ok());
        assert!(ToolName::try_from("get.weather").is_err());
        assert!(ToolName::try_from("x".repeat(65)).is_err());
    }

    #[test]
    fn provider_names_accept_otel_names() {
        for ok in ["anthropic", "gcp.gemini", "azure.ai.openai", "aws.bedrock"] {
            let name = ProviderName::try_from(ok).unwrap();
            let json = serde_json::to_string(&name).unwrap();
            assert_eq!(serde_json::from_str::<ProviderName>(&json).unwrap(), name);
        }
        for bad in [
            "",
            ".",
            "..",
            "has space",
            "a/b",
            &"x".repeat(MAX_TOOL_NAME_LEN + 1),
        ] {
            let err = ProviderName::try_from(bad).unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{bad:?}");
        }
        assert!(serde_json::from_str::<ProviderName>("\"..\"").is_err());
    }

    #[test]
    fn user_ids_allow_provider_formats() {
        for ok in [
            "auth0|123",
            "ana@example.com",
            "José",
            &"x".repeat(MAX_USER_ID_LEN),
            // Counted in characters: 256 three-byte characters are 768 bytes.
            &"用".repeat(MAX_USER_ID_LEN),
        ] {
            assert!(UserId::try_from(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "tab\there",
            "nul\0",
            &"x".repeat(MAX_USER_ID_LEN + 1),
            &"用".repeat(MAX_USER_ID_LEN + 1),
        ] {
            let err = UserId::try_from(bad).unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{bad:?}");
        }
        assert!(serde_json::from_str::<UserId>("\"\"").is_err());
    }

    #[test]
    fn static_user_ids_follow_the_same_rule() {
        const ANA: UserId = UserId::from_static("ana");
        assert_eq!(ANA, UserId::try_from("ana").unwrap());
        for id in [
            "auth0|123",
            "José",
            "用",
            "tab\there",
            "c1\u{85}",
            "",
            "\u{7f}",
        ] {
            assert_eq!(is_valid_user_id(id), UserId::try_from(id).is_ok(), "{id:?}");
        }
        assert!(is_valid_user_id(&"用".repeat(MAX_USER_ID_LEN)));
        assert!(!is_valid_user_id(&"用".repeat(MAX_USER_ID_LEN + 1)));
    }

    #[test]
    fn the_local_tenant_is_a_valid_id() {
        assert_eq!(TenantId::try_from("default").unwrap(), TenantId::local());
    }
}
