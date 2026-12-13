//! Datasets: named, versioned lists of items that experiments run on (RFC 0017).
//!
//! A [`Dataset`] holds [`DatasetItem`]s: an `input` for the target, an optional
//! `ground_truth` for scorers, and optional [`ToolMock`]s that serve recorded tool outputs
//! so an experiment never calls a real tool. Every write to a dataset creates a new
//! [`DatasetVersion`], and every item keeps its history ([`ItemRevision`]), so an
//! experiment that pinned a version reads the same items later.
//!
//! These are the types; the store that keeps them is `DatasetStore` (RFC 0017). A
//! [`Snapshot`] is one dataset version as a JSON Lines file, for export and import.
//!
//! ```
//! use krusta_core::dataset::{ItemSource, NewItem};
//! use serde_json::json;
//!
//! let item = NewItem::new(json!("What is the refund window?"))
//!     .with_ground_truth(json!("30 days"))
//!     .with_source(ItemSource::Manual);
//! item.validate()?;
//! # Ok::<(), krusta_core::Error>(())
//! ```

use std::borrow::Cow;
use std::io::{BufRead, Read, Write};

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::id::{DatasetId, DatasetItemId, DatasetName, ScorerName, TenantId, ToolName};
use crate::page::{MAX_PAGE_BYTES, Page, PageRequest};
use crate::time::Timestamp;
use crate::trace::{SpanId, TraceId};

mod mock;

pub use mock::{MockDecision, MockSet, ToolMockReport};

/// Largest serialized [`DatasetItem`] (one snapshot line), in bytes: 1 MiB.
pub const MAX_ITEM_BYTES: usize = 1024 * 1024;
/// Most items a dataset holds at its latest version.
pub const MAX_ITEMS: u64 = 100_000;
/// Most bytes of serialized items a dataset holds at its latest version: 256 MiB.
pub const MAX_DATASET_ITEM_BYTES: u64 = 256 * 1024 * 1024;
/// Largest serialized [`Dataset`] record (schemas and metadata included): 256 KiB.
pub const MAX_DATASET_BYTES: usize = 256 * 1024;
/// Most items created or updated, and most deleted, in one [`ItemWrite`].
pub const MAX_WRITE_ITEMS: usize = 1000;
/// Longest description, in characters. Every free text of RFC 0017 (descriptions, mock
/// error messages, score comments, queue texts) shares this limit.
pub const MAX_DESCRIPTION_CHARS: usize = 4096;
/// Most entries in a list field of an item (`tool_mocks`, `scorers`).
pub const MAX_LIST_ENTRIES: usize = 100;
/// Longest display name (an import's file name, an experiment or queue name), in
/// characters. Every display name of RFC 0017 shares this limit.
pub const MAX_NAME_CHARS: usize = 200;
/// Longest search text of an [`ItemFilter`], in characters.
pub const MAX_SEARCH_CHARS: usize = 200;
/// Largest snapshot, in bytes: a dataset at its limits ([`MAX_DATASET_ITEM_BYTES`] of
/// items, a [`MAX_DATASET_BYTES`] record), the rest of the header and one line break per
/// line, so every export imports again. What `POST /v1/datasets/{id}/snapshot` accepts.
#[expect(
    clippy::cast_possible_truncation,
    reason = "256 MiB and 100 001 fit in usize on every supported target"
)]
pub const MAX_SNAPSHOT_BYTES: usize =
    MAX_DATASET_ITEM_BYTES as usize + MAX_DATASET_BYTES + HEADER_SLACK + (MAX_ITEMS as usize + 1);

/// Largest version: every wire integer fits in 53 bits.
const MAX_VERSION: u64 = (1 << 53) - 1;

/// Version of a dataset: 1 for the first write, then one more for every write (an item
/// added, changed or deleted; a batch is one write; a purge creates none). Built with
/// `TryFrom<u64>`; 0 and values above 2^53 - 1 are invalid.
///
/// ```
/// use krusta_core::dataset::DatasetVersion;
///
/// let v1 = DatasetVersion::FIRST;
/// assert_eq!(v1.get(), 1);
/// assert_eq!(v1.next()?.get(), 2);
/// assert!(DatasetVersion::try_from(0).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct DatasetVersion(u64);

impl DatasetVersion {
    /// The version of a dataset's first write.
    pub const FIRST: Self = Self(1);

    /// The version as a number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The version after this one. `invalid_input` past 2^53 - 1.
    pub fn next(self) -> Result<Self> {
        Self::try_from(self.0 + 1)
    }
}

impl TryFrom<u64> for DatasetVersion {
    type Error = Error;
    fn try_from(value: u64) -> Result<Self> {
        if value == 0 || value > MAX_VERSION {
            return Err(Error::invalid_input(format!(
                "a dataset version is 1 to {MAX_VERSION}, got {value}"
            )));
        }
        Ok(Self(value))
    }
}

impl From<DatasetVersion> for u64 {
    fn from(version: DatasetVersion) -> u64 {
        version.0
    }
}

impl std::fmt::Display for DatasetVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl JsonSchema for DatasetVersion {
    fn schema_name() -> Cow<'static, str> {
        "DatasetVersion".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Version of a dataset, from 1.",
            "type": "integer",
            "minimum": 1,
            "maximum": MAX_VERSION,
        })
    }
}

/// A named, versioned list of items in one tenant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct Dataset {
    /// Tenant the dataset belongs to (RFC 0011).
    pub tenant_id: TenantId,
    /// The dataset's id.
    pub id: DatasetId,
    /// Name, unique in the tenant.
    pub name: DatasetName,
    /// What the dataset is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema that every item's `input` must match, checked on every write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    /// JSON Schema that every item's `ground_truth` must match when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_truth_schema: Option<Value>,
    /// Version after the latest write; absent before the first write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<DatasetVersion>,
    /// Items at `latest_version`.
    pub item_count: u64,
    /// Free-form data of the application.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// When the dataset was created.
    pub created_at: Timestamp,
    /// When the dataset or its items last changed.
    pub updated_at: Timestamp,
}

impl Dataset {
    /// A dataset made from `new` in `tenant`, with no version yet. Stores call this in
    /// `create_dataset`, after [`NewDataset::validate`]. `invalid_input` when the record
    /// (ids and timestamps included) is larger than [`MAX_DATASET_BYTES`].
    pub fn create(
        tenant: TenantId,
        id: DatasetId,
        new: NewDataset,
        now: Timestamp,
    ) -> Result<Self> {
        let dataset = Self {
            tenant_id: tenant,
            id,
            name: new.name,
            description: new.description,
            input_schema: new.input_schema,
            ground_truth_schema: new.ground_truth_schema,
            latest_version: None,
            item_count: 0,
            metadata: new.metadata,
            created_at: now,
            updated_at: now,
        };
        check_size("dataset", &dataset, MAX_DATASET_BYTES)?;
        Ok(dataset)
    }

    /// Applies `patch` (after [`DatasetPatch::validate`]) and checks that the record still
    /// fits in [`MAX_DATASET_BYTES`]. Never touches versions or counts. On error the
    /// dataset is unchanged.
    pub fn apply(&mut self, patch: DatasetPatch, now: Timestamp) -> Result<()> {
        let mut next = self.clone();
        if let Some(name) = patch.name {
            next.name = name;
        }
        if let Some(description) = patch.description {
            next.description = description;
        }
        if let Some(schema) = patch.input_schema {
            next.input_schema = schema;
        }
        if let Some(schema) = patch.ground_truth_schema {
            next.ground_truth_schema = schema;
        }
        if let Some(metadata) = patch.metadata {
            next.metadata = metadata;
        }
        next.updated_at = now;
        check_size("dataset", &next, MAX_DATASET_BYTES)?;
        *self = next;
        Ok(())
    }

    /// The version a read of `requested` resolves to: the latest version when `None`
    /// (`Ok(None)` for a dataset with no version yet), else `requested` itself.
    /// `invalid_input` for a version the dataset does not have.
    ///
    /// ```
    /// use krusta_core::dataset::{Dataset, DatasetVersion, NewDataset};
    /// use krusta_core::id::{DatasetId, DatasetName, TenantId};
    /// use krusta_core::time::Timestamp;
    ///
    /// let new = NewDataset::new(DatasetName::try_from("support")?);
    /// let tenant = TenantId::try_from("acme")?;
    /// let dataset = Dataset::create(tenant, DatasetId::generate(), new, Timestamp::now())?;
    /// assert_eq!(dataset.resolve_version(None)?, None);
    /// assert!(dataset.resolve_version(Some(DatasetVersion::FIRST)).is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn resolve_version(
        &self,
        requested: Option<DatasetVersion>,
    ) -> Result<Option<DatasetVersion>> {
        let latest = self.latest_version;
        match requested {
            None => Ok(latest),
            Some(version) if latest.is_some_and(|latest| version <= latest) => Ok(Some(version)),
            Some(version) => Err(Error::invalid_input(format!(
                "dataset `{}` has no version {version}",
                self.id
            ))),
        }
    }
}

/// Checks the totals a dataset would have after a write: at most [`MAX_ITEMS`] items and
/// [`MAX_DATASET_ITEM_BYTES`] bytes of items. Stores call it once they know the new
/// totals, before they commit. Every failure is `invalid_input`.
///
/// ```
/// use krusta_core::dataset::{MAX_ITEMS, check_totals};
///
/// assert!(check_totals(MAX_ITEMS, 0).is_ok());
/// assert!(check_totals(MAX_ITEMS + 1, 0).is_err());
/// ```
pub fn check_totals(items: u64, bytes: u64) -> Result<()> {
    if items > MAX_ITEMS {
        return Err(Error::invalid_input(format!(
            "a dataset holds at most {MAX_ITEMS} items"
        )));
    }
    if bytes > MAX_DATASET_ITEM_BYTES {
        return Err(Error::invalid_input(format!(
            "a dataset holds at most {MAX_DATASET_ITEM_BYTES} bytes of items"
        )));
    }
    Ok(())
}

/// Checks the rules of `import_items` that need no store: at most [`MAX_ITEMS`] items,
/// every item valid ([`NewItem::validate`], with the failure named by [`at_item`]) and no
/// id twice. Every failure is `invalid_input`.
///
/// ```
/// use krusta_core::dataset::{NewItem, check_import};
/// use krusta_core::id::DatasetItemId;
/// use serde_json::json;
///
/// let id = DatasetItemId::generate();
/// let twice = [
///     NewItem::new(json!("a")).with_id(id.clone()),
///     NewItem::new(json!("b")).with_id(id),
/// ];
/// assert!(check_import(&twice).is_err());
/// assert!(check_import(&[NewItem::new(json!("a")), NewItem::new(json!("b"))]).is_ok());
/// ```
pub fn check_import(items: &[NewItem]) -> Result<()> {
    check_import_len(items.len())?;
    let mut seen = std::collections::HashSet::new();
    for (index, item) in items.iter().enumerate() {
        item.validate().map_err(|err| at_item(index, err))?;
        if let Some(id) = &item.id
            && !seen.insert(id)
        {
            return Err(Error::invalid_input(format!(
                "item `{id}` appears twice in the import"
            )));
        }
    }
    Ok(())
}

/// The cheap part of [`check_import`]: an import of `len` items holds at most
/// [`MAX_ITEMS`]. A store that copies the items before it runs [`check_import`] (to move
/// the work off the runtime) calls this first, after the `not_found` and `conflict`
/// checks, so an oversized import is rejected before anything is copied. `invalid_input`
/// when it is too long.
///
/// ```
/// use krusta_core::dataset::{MAX_ITEMS, check_import_len};
///
/// assert!(check_import_len(10).is_ok());
/// assert!(check_import_len(MAX_ITEMS as usize + 1).is_err());
/// ```
pub fn check_import_len(len: usize) -> Result<()> {
    if u64::try_from(len).unwrap_or(u64::MAX) > MAX_ITEMS {
        return Err(Error::invalid_input(format!(
            "an import holds at most {MAX_ITEMS} items"
        )));
    }
    Ok(())
}

/// `err`, raised by item `index` of an import or a write, with the index in its message
/// (`item 3: ...`). It keeps its code (the fault stays where it was) and becomes the
/// source, so stores use it for every per-item failure.
///
/// ```
/// use krusta_core::dataset::at_item;
/// use krusta_core::{Error, ErrorCode};
///
/// let err = at_item(3, Error::invalid_input("too large"));
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
/// assert_eq!(err.message(), "item 3: too large");
/// ```
pub fn at_item(index: usize, err: Error) -> Error {
    Error::new(err.code(), format!("item {index}: {}", err.message())).with_source(err)
}

/// One revision of a write, built and serialized before a store takes its lock or
/// transaction, so that CPU work can run off the store's lock (on a blocking pool).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BuiltRevision {
    /// The item it writes.
    pub id: DatasetItemId,
    /// What it does: [`ItemChange::Created`], [`ItemChange::Updated`] (an item the
    /// caller named) or [`ItemChange::Deleted`].
    pub change: ItemChange,
    /// The item's size, which counts towards [`MAX_DATASET_ITEM_BYTES`]; 0 for a deletion.
    pub size: u64,
    /// The [`ItemRevision`] as JSON.
    pub record: String,
}

impl BuiltRevision {
    /// The deletion of `id` at `version`.
    ///
    /// # Errors
    ///
    /// `internal` if the revision cannot be serialized.
    pub fn deleted(id: DatasetItemId, version: DatasetVersion) -> Result<Self> {
        Ok(Self {
            id,
            change: ItemChange::Deleted,
            size: 0,
            record: revision_json(&ItemRevision::deleted(version))?,
        })
    }
}

/// Builds the revisions of the `upsert` items of an [`ItemWrite`] at `version`, written
/// at `now`: an item with an id updates it, an item without one is created with a
/// generated id. The first failure keeps its code and names the item's index
/// ([`at_item`]).
///
/// ```
/// use krusta_core::dataset::{DatasetVersion, ItemChange, NewItem, build_write};
/// use krusta_core::id::DatasetId;
/// use krusta_core::time::Timestamp;
/// use serde_json::json;
///
/// let dataset = DatasetId::generate();
/// let items = [NewItem::new(json!("a"))];
/// let built = build_write(&dataset, items, DatasetVersion::FIRST, Timestamp::now())?;
/// assert_eq!(built[0].change, ItemChange::Created);
/// # Ok::<(), krusta_core::Error>(())
/// ```
///
/// # Errors
///
/// `invalid_input` for an item that is not valid, `internal` if a revision cannot be
/// serialized.
pub fn build_write(
    dataset: &DatasetId,
    upsert: impl IntoIterator<Item = NewItem>,
    version: DatasetVersion,
    now: Timestamp,
) -> Result<Vec<BuiltRevision>> {
    build(dataset, upsert, Ids::Write, version, now)
}

/// Builds the revisions of an import at `version`, written at `now`: every item is
/// created, with its own id when it has one. Errors as [`build_write`].
///
/// ```
/// use krusta_core::dataset::{DatasetVersion, ItemChange, NewItem, build_import};
/// use krusta_core::id::{DatasetId, DatasetItemId};
/// use krusta_core::time::Timestamp;
/// use serde_json::json;
///
/// let id = DatasetItemId::generate();
/// let items = [NewItem::new(json!("a")).with_id(id.clone())];
/// let built = build_import(&DatasetId::generate(), items, DatasetVersion::FIRST, Timestamp::now())?;
/// assert_eq!((&built[0].id, built[0].change), (&id, ItemChange::Created));
/// # Ok::<(), krusta_core::Error>(())
/// ```
///
/// # Errors
///
/// As [`build_write`].
pub fn build_import(
    dataset: &DatasetId,
    items: impl IntoIterator<Item = NewItem>,
    version: DatasetVersion,
    now: Timestamp,
) -> Result<Vec<BuiltRevision>> {
    build(dataset, items, Ids::Import, version, now)
}

/// What an item's own id means when revisions are built.
#[derive(Clone, Copy)]
enum Ids {
    /// It names an item to update.
    Write,
    /// It is the id of a new item.
    Import,
}

fn build(
    dataset: &DatasetId,
    upsert: impl IntoIterator<Item = NewItem>,
    ids: Ids,
    version: DatasetVersion,
    now: Timestamp,
) -> Result<Vec<BuiltRevision>> {
    upsert
        .into_iter()
        .enumerate()
        .map(|(index, new)| {
            let at = |err| at_item(index, err);
            let update = new.id.is_some() && matches!(ids, Ids::Write);
            let id = new.id.clone().unwrap_or_else(DatasetItemId::generate);
            let (item, size) =
                DatasetItem::from_new_sized(new, id.clone(), dataset.clone(), version, now)
                    .map_err(at)?;
            let (change, revision) = if update {
                (ItemChange::Updated, ItemRevision::updated(item))
            } else {
                (ItemChange::Created, ItemRevision::created(item))
            };
            Ok(BuiltRevision {
                id,
                change,
                size: u64::try_from(size).unwrap_or(u64::MAX),
                record: revision_json(&revision)?,
            })
        })
        .collect()
}

/// `revision` as JSON; a failure is our bug (`internal`).
fn revision_json(revision: &ItemRevision) -> Result<String> {
    serde_json::to_string(revision)
        .map_err(|err| Error::internal("cannot serialize an item revision").with_source(err))
}

/// What `create_dataset` takes: the fields a caller chooses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct NewDataset {
    /// Name, unique in the tenant.
    pub name: DatasetName,
    /// What the dataset is for, at most 4096 characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema for item inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    /// JSON Schema for item ground truths.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_truth_schema: Option<Value>,
    /// Free-form data of the application.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl NewDataset {
    /// A dataset named `name`, with nothing else set.
    pub fn new(name: DatasetName) -> Self {
        Self {
            name,
            description: None,
            input_schema: None,
            ground_truth_schema: None,
            metadata: Map::new(),
        }
    }

    /// Sets the description.
    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Sets the metadata.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.metadata = metadata;
        self
    }

    /// Checks the description and the size of the record. Setting a schema answers
    /// `unsupported` until a JSON Schema validator is approved (RFC 0017, open question 1).
    ///
    /// ```
    /// use krusta_core::dataset::NewDataset;
    /// use krusta_core::id::DatasetName;
    ///
    /// let new = NewDataset::new(DatasetName::try_from("golden")?).with_description("Answers.");
    /// new.validate()?;
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn validate(&self) -> Result<()> {
        check_text("a description", self.description.as_deref())?;
        check_no_schema(
            self.input_schema.as_ref(),
            self.ground_truth_schema.as_ref(),
        )?;
        check_size("dataset", self, MAX_DATASET_BYTES)
    }
}

/// Fields of a dataset to change. `None` leaves a field as it is; for an optional field,
/// `Some(None)` clears it. On the wire an absent field is `None` and `null` is
/// `Some(None)`.
///
/// ```
/// use krusta_core::dataset::DatasetPatch;
///
/// let clear: DatasetPatch = serde_json::from_str(r#"{"description": null}"#)?;
/// assert_eq!(clear.description, Some(None));
/// let keep: DatasetPatch = serde_json::from_str("{}")?;
/// assert_eq!(keep.description, None);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct DatasetPatch {
    /// New name. A name cannot be cleared: `null` is the same as absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<DatasetName>,
    /// New description; `null` clears it.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub description: Option<Option<String>>,
    /// New input schema; `null` clears it.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub input_schema: Option<Option<Value>>,
    /// New ground truth schema; `null` clears it.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub ground_truth_schema: Option<Option<Value>>,
    /// New metadata, replacing the old; `{}` clears it, and `null` is the same as absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

impl DatasetPatch {
    /// Checks the description and refuses schemas, as [`NewDataset::validate`].
    pub fn validate(&self) -> Result<()> {
        if let Some(description) = &self.description {
            check_text("a description", description.as_deref())?;
        }
        check_no_schema(
            self.input_schema.as_ref().and_then(Option::as_ref),
            self.ground_truth_schema.as_ref().and_then(Option::as_ref),
        )
    }
}

/// Deserializes a field that is present, `null` included, as `Some`: with
/// `#[serde(default)]`, an absent field stays `None`.
#[expect(
    clippy::option_option,
    reason = "absent, null and a value are three different patches (RFC 0017)"
)]
fn present<'de, D, T>(deserializer: D) -> std::result::Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// One item of a dataset, as of one version.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct DatasetItem {
    /// The item's id, unique in its dataset.
    pub id: DatasetItemId,
    /// Dataset the item belongs to.
    pub dataset_id: DatasetId,
    /// Version at which this revision was written.
    pub version: DatasetVersion,
    /// What the target receives. For an agent: a string (one user message), or an array
    /// of messages (a conversation, the last one from the user).
    pub input: Value,
    /// The expected answer, given to scorers as `ScoreInput::expected`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_truth: Option<Value>,
    /// Outputs of the tools the target will call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_mocks: Vec<ToolMock>,
    /// Overrides the experiment's policy for calls without a mock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmocked_tool_policy: Option<UnmockedToolPolicy>,
    /// Scorers that score this item. Empty: every scorer of the experiment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scorers: Vec<ScorerName>,
    /// Where the item came from.
    pub source: ItemSource,
    /// Free-form data of the application.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// When this revision was written.
    pub created_at: Timestamp,
}

impl DatasetItem {
    /// The revision that `new` (after [`NewItem::validate`]) writes as item `id` of
    /// `dataset` at `version`. `invalid_input` when the item, ids and timestamp included,
    /// is larger than [`MAX_ITEM_BYTES`]: the size of its snapshot line, so every stored
    /// item exports and imports again.
    pub fn from_new(
        new: NewItem,
        id: DatasetItemId,
        dataset: DatasetId,
        version: DatasetVersion,
        now: Timestamp,
    ) -> Result<Self> {
        Self::from_new_sized(new, id, dataset, version, now).map(|(item, _)| item)
    }

    /// [`from_new`](Self::from_new), also returning the item's
    /// [`serialized_len`](Self::serialized_len), which the size check has just measured.
    /// Stores that keep the size of each item call this, so the item is serialized once.
    ///
    /// ```
    /// use krusta_core::dataset::{DatasetItem, DatasetVersion, NewItem};
    /// use krusta_core::id::{DatasetId, DatasetItemId};
    /// use krusta_core::time::Timestamp;
    /// use serde_json::json;
    ///
    /// let (item, size) = DatasetItem::from_new_sized(
    ///     NewItem::new(json!("Refund order 7")),
    ///     DatasetItemId::generate(),
    ///     DatasetId::generate(),
    ///     DatasetVersion::FIRST,
    ///     Timestamp::now(),
    /// )?;
    /// assert_eq!(size, item.serialized_len()?);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_new_sized(
        new: NewItem,
        id: DatasetItemId,
        dataset: DatasetId,
        version: DatasetVersion,
        now: Timestamp,
    ) -> Result<(Self, usize)> {
        let item = Self {
            id,
            dataset_id: dataset,
            version,
            input: new.input,
            ground_truth: new.ground_truth,
            tool_mocks: new.tool_mocks,
            unmocked_tool_policy: new.unmocked_tool_policy,
            scorers: new.scorers,
            source: new.source,
            metadata: new.metadata,
            created_at: now,
        };
        let size = checked_size("item", &item, MAX_ITEM_BYTES)?;
        Ok((item, size))
    }

    /// Size of the item as one snapshot line, in bytes, without the line break.
    pub fn serialized_len(&self) -> Result<usize> {
        serialized_len(self)
    }
}

/// Where an item came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemSource {
    /// Written through the API or the SDK.
    Manual,
    /// Copied from a stored trace ("add to dataset").
    Trace {
        /// The trace.
        trace_id: TraceId,
        /// The span the item was built from, when not the root agent span.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        span_id: Option<SpanId>,
    },
    /// Imported from a file (CSV, JSON, JSON Lines, a snapshot).
    Import {
        /// Name of the file, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file_name: Option<String>,
    },
    /// A source added by a newer version. Accepted when read back, refused in a write.
    #[serde(other)]
    Unknown,
}

impl ItemSource {
    /// The kind of source, without its fields; `None` for `Unknown`, which no filter can
    /// name.
    pub const fn kind(&self) -> Option<ItemSourceKind> {
        match self {
            Self::Manual => Some(ItemSourceKind::Manual),
            Self::Trace { .. } => Some(ItemSourceKind::Trace),
            Self::Import { .. } => Some(ItemSourceKind::Import),
            Self::Unknown => None,
        }
    }
}

/// [`ItemSource`] without its fields, for filters. Request-only: no fallback variant, so
/// an unknown kind is refused when the filter is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemSourceKind {
    /// [`ItemSource::Manual`].
    Manual,
    /// [`ItemSource::Trace`].
    Trace,
    /// [`ItemSource::Import`].
    Import,
}

/// One revision in an item's history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemRevision {
    /// Version the revision was written at.
    pub version: DatasetVersion,
    /// What the revision did.
    pub change: ItemChange,
    /// The item as written; absent for a deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<DatasetItem>,
}

impl ItemRevision {
    /// The revision that created `item`, at the item's version.
    ///
    /// ```
    /// use krusta_core::dataset::{DatasetItem, DatasetVersion, ItemChange, ItemRevision, NewItem};
    /// use krusta_core::id::{DatasetId, DatasetItemId};
    /// use krusta_core::time::Timestamp;
    /// use serde_json::json;
    ///
    /// let item = DatasetItem::from_new(NewItem::new(json!("hi")), DatasetItemId::generate(),
    ///     DatasetId::generate(), DatasetVersion::FIRST, Timestamp(0))?;
    /// let created = ItemRevision::created(item.clone());
    /// assert_eq!(created.change, ItemChange::Created);
    /// assert_eq!(ItemRevision::updated(item).change, ItemChange::Updated);
    /// assert_eq!(created.version, DatasetVersion::FIRST);
    /// let deleted = ItemRevision::deleted(DatasetVersion::FIRST.next()?);
    /// assert!(deleted.item.is_none());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn created(item: DatasetItem) -> Self {
        Self {
            version: item.version,
            change: ItemChange::Created,
            item: Some(item),
        }
    }

    /// The revision that updated its item to `item`, at the item's version.
    pub fn updated(item: DatasetItem) -> Self {
        Self {
            version: item.version,
            change: ItemChange::Updated,
            item: Some(item),
        }
    }

    /// The revision that deleted its item at `version`.
    pub const fn deleted(version: DatasetVersion) -> Self {
        Self {
            version,
            change: ItemChange::Deleted,
            item: None,
        }
    }
}

/// What a revision did to its item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemChange {
    /// The item was created.
    Created,
    /// The item was changed.
    Updated,
    /// The item was deleted. Earlier versions still contain it.
    Deleted,
    /// A change added by a newer version.
    #[serde(other)]
    Unknown,
}

/// The fields a caller writes for one item; the store sets the id (when absent), the
/// version and the timestamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct NewItem {
    /// Present to update an item (or to keep an id on import), absent to create one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<DatasetItemId>,
    /// What the target receives.
    pub input: Value,
    /// The expected answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_truth: Option<Value>,
    /// Outputs of the tools the target will call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_mocks: Vec<ToolMock>,
    /// Overrides the experiment's policy for calls without a mock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmocked_tool_policy: Option<UnmockedToolPolicy>,
    /// Scorers that score this item. Empty: every scorer of the experiment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scorers: Vec<ScorerName>,
    /// Where the item came from.
    #[serde(default = "manual")]
    pub source: ItemSource,
    /// Free-form data of the application.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl From<DatasetItem> for NewItem {
    /// The item as `import_items` takes it: the same id and content, without the
    /// dataset, version and timestamp it was stored with.
    ///
    /// ```
    /// use krusta_core::dataset::{DatasetItem, DatasetVersion, NewItem};
    /// use krusta_core::id::{DatasetId, DatasetItemId};
    /// use krusta_core::time::Timestamp;
    /// use serde_json::json;
    ///
    /// let new = NewItem::new(json!("hi")).with_ground_truth(json!("hello"));
    /// let id = DatasetItemId::generate();
    /// let item = DatasetItem::from_new(new.clone(), id.clone(), DatasetId::generate(),
    ///     DatasetVersion::FIRST, Timestamp(0))?;
    /// assert_eq!(NewItem::from(item), new.with_id(id));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    fn from(item: DatasetItem) -> Self {
        Self {
            id: Some(item.id),
            input: item.input,
            ground_truth: item.ground_truth,
            tool_mocks: item.tool_mocks,
            unmocked_tool_policy: item.unmocked_tool_policy,
            scorers: item.scorers,
            source: item.source,
            metadata: item.metadata,
        }
    }
}

const fn manual() -> ItemSource {
    ItemSource::Manual
}

impl NewItem {
    /// A new item with `input` and nothing else, written by hand.
    pub fn new(input: Value) -> Self {
        Self {
            id: None,
            input,
            ground_truth: None,
            tool_mocks: Vec::new(),
            unmocked_tool_policy: None,
            scorers: Vec::new(),
            source: ItemSource::Manual,
            metadata: Map::new(),
        }
    }

    /// Sets the id: an update of that item, or an id kept on import.
    #[must_use]
    pub fn with_id(mut self, id: DatasetItemId) -> Self {
        self.id = Some(id);
        self
    }

    /// Sets the expected answer.
    #[must_use]
    pub fn with_ground_truth(mut self, ground_truth: Value) -> Self {
        self.ground_truth = Some(ground_truth);
        self
    }

    /// Sets the tool mocks.
    #[must_use]
    pub fn with_tool_mocks(mut self, mocks: Vec<ToolMock>) -> Self {
        self.tool_mocks = mocks;
        self
    }

    /// Sets the policy for calls without a mock.
    #[must_use]
    pub fn with_unmocked_tool_policy(mut self, policy: UnmockedToolPolicy) -> Self {
        self.unmocked_tool_policy = Some(policy);
        self
    }

    /// Sets the scorers.
    #[must_use]
    pub fn with_scorers(mut self, scorers: Vec<ScorerName>) -> Self {
        self.scorers = scorers;
        self
    }

    /// Sets the source.
    #[must_use]
    pub fn with_source(mut self, source: ItemSource) -> Self {
        self.source = source;
        self
    }

    /// Sets the metadata.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.metadata = metadata;
        self
    }

    /// Checks what a write needs, before anything is stored: no `Unknown` variant (a
    /// newer client's value would be lost), at most 100 mocks and 100 scorers, and a
    /// serialized item of at most [`MAX_ITEM_BYTES`]. Every failure is `invalid_input`.
    ///
    /// ```
    /// use krusta_core::dataset::{MockMatcher, MockResult, NewItem, ToolMock};
    /// use krusta_core::id::ToolName;
    /// use serde_json::json;
    ///
    /// let mock = ToolMock::new(
    ///     ToolName::from_static("refund"),
    ///     MockMatcher::Any,
    ///     MockResult::Output { output: json!({"ok": true}) },
    /// );
    /// NewItem::new(json!("Refund order 7")).with_tool_mocks(vec![mock]).validate()?;
    ///
    /// let unknown: NewItem = serde_json::from_value(json!({"input": "x", "source": {"type": "later"}}))?;
    /// assert!(unknown.validate().is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn validate(&self) -> Result<()> {
        if self.source == ItemSource::Unknown {
            return Err(Error::invalid_input("unknown item source type"));
        }
        if let ItemSource::Import {
            file_name: Some(name),
        } = &self.source
        {
            check_name("a file name", name)?;
        }
        if self.unmocked_tool_policy == Some(UnmockedToolPolicy::Unknown) {
            return Err(Error::invalid_input("unknown unmocked_tool_policy"));
        }
        if self.tool_mocks.len() > MAX_LIST_ENTRIES {
            return Err(Error::invalid_input(format!(
                "an item has at most {MAX_LIST_ENTRIES} tool mocks"
            )));
        }
        if self.scorers.len() > MAX_LIST_ENTRIES {
            return Err(Error::invalid_input(format!(
                "an item names at most {MAX_LIST_ENTRIES} scorers"
            )));
        }
        for (index, mock) in self.tool_mocks.iter().enumerate() {
            mock.validate()
                .map_err(|err| at_index("tool_mocks", index, err))?;
        }
        check_size("item", self, MAX_ITEM_BYTES)
    }
}

/// `err`, raised by entry `index` of the list `list`, with the entry named in its message.
/// It keeps its code (the fault stays where it was) and becomes the source.
fn at_index(list: &str, index: usize, err: Error) -> Error {
    Error::new(err.code(), format!("{list}[{index}]: {}", err.message())).with_source(err)
}

/// A recorded output of one tool call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ToolMock {
    /// The tool the mock answers for.
    pub tool: ToolName,
    /// How a call is matched to this mock.
    pub matcher: MockMatcher,
    /// What the call returns.
    pub result: MockResult,
}

impl ToolMock {
    /// A mock of `tool`.
    pub fn new(tool: ToolName, matcher: MockMatcher, result: MockResult) -> Self {
        Self {
            tool,
            matcher,
            result,
        }
    }

    /// `invalid_input` when the matcher or the result is a variant this version cannot
    /// read (a mock it cannot serve must never turn into a live call), or when an error
    /// message is longer than 4096 characters.
    pub fn validate(&self) -> Result<()> {
        if self.matcher == MockMatcher::Unknown {
            return Err(Error::invalid_input("unknown mock matcher type"));
        }
        match &self.result {
            MockResult::Unknown => Err(Error::invalid_input("unknown mock result type")),
            MockResult::Error { message } => check_text("a mock error message", Some(message)),
            MockResult::Output { .. } => Ok(()),
        }
    }
}

/// How a tool call is matched to a [`ToolMock`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MockMatcher {
    /// Arguments equal to these as JSON values: object key order is ignored, arrays
    /// compare in order, and numbers compare by type and value as `serde_json::Value`
    /// does (`1` and `1.0` differ).
    Arguments {
        /// The expected arguments.
        arguments: Value,
    },
    /// Any arguments.
    Any,
    /// A matcher added by a newer version: the item fails with `mock_mismatch` before its
    /// target runs.
    #[serde(other)]
    Unknown,
}

impl MockMatcher {
    /// Whether a call with `arguments` matches. `Unknown` matches nothing.
    ///
    /// ```
    /// use krusta_core::dataset::MockMatcher;
    /// use serde_json::json;
    ///
    /// let matcher = MockMatcher::Arguments { arguments: json!({"a": 1, "b": [1, 2]}) };
    /// assert!(matcher.matches(&json!({"b": [1, 2], "a": 1})));
    /// assert!(!matcher.matches(&json!({"a": 1.0, "b": [1, 2]})));
    /// assert!(!matcher.matches(&json!({"a": 1, "b": [2, 1]})));
    /// assert!(MockMatcher::Any.matches(&json!(null)));
    /// ```
    pub fn matches(&self, arguments: &Value) -> bool {
        match self {
            Self::Arguments {
                arguments: expected,
            } => expected == arguments,
            Self::Any => true,
            Self::Unknown => false,
        }
    }
}

/// What a mocked tool call returns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MockResult {
    /// The tool succeeded with this output.
    Output {
        /// The output.
        output: Value,
    },
    /// The tool failed with this message; the model sees an error result.
    Error {
        /// The error message.
        message: String,
    },
    /// A result added by a newer version: the item fails with `mock_mismatch` before its
    /// target runs.
    #[serde(other)]
    Unknown,
}

/// What happens to a tool call that no mock covers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum UnmockedToolPolicy {
    /// The real tool runs. Only for read-only tools you trust.
    Allow,
    /// The item fails with `tool_not_mocked` before the tool runs.
    #[default]
    Deny,
    /// A policy added by a newer version, read back from storage: acts as `Deny`.
    #[serde(other)]
    Unknown,
}

impl UnmockedToolPolicy {
    /// Whether an unmocked call may run. Only `Allow` lets it; `Unknown` fails closed.
    pub const fn allows_live_calls(self) -> bool {
        matches!(self, Self::Allow)
    }
}

/// One write to a dataset: creates, updates and deletes, applied as one new version.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemWrite {
    /// 0 to 1000 items to create (no id) or update (with an id).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upsert: Vec<NewItem>,
    /// 0 to 1000 items to delete.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delete: Vec<DatasetItemId>,
    /// The version the caller read: `0` means "no version yet". When set and different
    /// from the dataset's, the write fails with `conflict`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(max = 9_007_199_254_740_991_u64))]
    pub expected_version: Option<u64>,
}

impl ItemWrite {
    /// Checks the rules that need no store: not empty, at most 1000 of each kind, no id
    /// twice (in `upsert`, in `delete`, or in both), and every item valid
    /// ([`NewItem::validate`]). Every failure is `invalid_input`, naming the item's index.
    ///
    /// ```
    /// use krusta_core::dataset::{ItemWrite, NewItem};
    /// use krusta_core::id::DatasetItemId;
    /// use serde_json::json;
    ///
    /// let id = DatasetItemId::generate();
    /// let write = ItemWrite::default()
    ///     .with_upsert(vec![NewItem::new(json!("a")).with_id(id.clone())])
    ///     .with_delete(vec![id]);
    /// assert!(write.validate().is_err());
    /// assert!(ItemWrite::default().validate().is_err());
    /// ```
    pub fn validate(&self) -> Result<()> {
        if self.upsert.is_empty() && self.delete.is_empty() {
            return Err(Error::invalid_input(
                "a write creates, updates or deletes at least one item",
            ));
        }
        if self.upsert.len() > MAX_WRITE_ITEMS || self.delete.len() > MAX_WRITE_ITEMS {
            return Err(Error::invalid_input(format!(
                "a write has at most {MAX_WRITE_ITEMS} items to upsert and {MAX_WRITE_ITEMS} to delete"
            )));
        }
        if self
            .expected_version
            .is_some_and(|version| version > MAX_VERSION)
        {
            return Err(Error::invalid_input(format!(
                "expected_version is 0 to {MAX_VERSION}"
            )));
        }
        let mut seen = std::collections::HashSet::new();
        let upsert_ids = self.upsert.iter().filter_map(|item| item.id.as_ref());
        for id in upsert_ids.chain(&self.delete) {
            if !seen.insert(id) {
                return Err(Error::invalid_input(format!(
                    "item `{id}` appears twice in one write"
                )));
            }
        }
        for (index, item) in self.upsert.iter().enumerate() {
            item.validate()
                .map_err(|err| at_index("upsert", index, err))?;
        }
        Ok(())
    }

    /// Sets the items to create or update.
    #[must_use]
    pub fn with_upsert(mut self, items: Vec<NewItem>) -> Self {
        self.upsert = items;
        self
    }

    /// Sets the items to delete.
    #[must_use]
    pub fn with_delete(mut self, ids: Vec<DatasetItemId>) -> Self {
        self.delete = ids;
        self
    }

    /// Sets the version the caller read (0 for "no version yet").
    #[must_use]
    pub fn expecting(mut self, version: u64) -> Self {
        self.expected_version = Some(version);
        self
    }
}

/// What a write returns (`POST /v1/datasets/{id}/items`): the version it created.
///
/// ```
/// use krusta_core::dataset::{DatasetVersion, ItemWriteResult};
///
/// let result: ItemWriteResult = serde_json::from_str(r#"{"version": 3}"#)?;
/// assert_eq!(result, ItemWriteResult::new(DatasetVersion::try_from(3)?));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemWriteResult {
    /// The new version.
    pub version: DatasetVersion,
}

impl ItemWriteResult {
    /// The result of a write that created `version`.
    pub const fn new(version: DatasetVersion) -> Self {
        Self { version }
    }
}

/// Item search.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemFilter {
    /// 1 to 200 characters matched, with ASCII case folding and literally (no
    /// wildcards), against any string value inside `input`, `ground_truth` or
    /// `metadata`; keys and other values are not searched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Only items whose source has this type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ItemSourceKind>,
}

impl ItemFilter {
    /// Items with `text` in a string value.
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: Some(text.into()),
            source: None,
        }
    }

    /// Only items whose source has this type.
    #[must_use]
    pub fn with_source(mut self, source: ItemSourceKind) -> Self {
        self.source = Some(source);
        self
    }

    /// `invalid_input` for an empty or too long `text`.
    pub fn validate(&self) -> Result<()> {
        if let Some(text) = &self.text {
            let chars = text.chars().count();
            if chars == 0 || chars > MAX_SEARCH_CHARS {
                return Err(Error::invalid_input(format!(
                    "search text is 1 to {MAX_SEARCH_CHARS} characters"
                )));
            }
        }
        Ok(())
    }

    /// Whether `item` matches, by the rules of the fields. The reference every backend
    /// must agree with.
    ///
    /// ```
    /// use krusta_core::dataset::{DatasetItem, ItemFilter};
    /// use serde_json::json;
    ///
    /// let item: DatasetItem = serde_json::from_value(json!({
    ///     "id": "dsi_1", "dataset_id": "ds_1", "version": 1,
    ///     "input": {"question": "Refund WINDOW?"}, "source": {"type": "manual"},
    ///     "created_at": 0
    /// }))?;
    /// assert!(ItemFilter::text("window").matches(&item));
    /// let by_key = ItemFilter::text("question");
    /// assert!(!by_key.matches(&item));
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub fn matches(&self, item: &DatasetItem) -> bool {
        self.matcher().matches(item)
    }

    /// The filter prepared for a search over many items: the search text is lowercased
    /// once, and one scratch buffer is reused for every value. Stores build one per search
    /// and call [`ItemMatcher::matches`] on each item; the result is the same as
    /// [`matches`](Self::matches).
    ///
    /// ```
    /// use krusta_core::dataset::{DatasetItem, ItemFilter};
    /// use serde_json::json;
    ///
    /// let item: DatasetItem = serde_json::from_value(json!({
    ///     "id": "dsi_1", "dataset_id": "ds_1", "version": 1,
    ///     "input": "Refund WINDOW?", "source": {"type": "manual"}, "created_at": 0
    /// }))?;
    /// let mut matcher = ItemFilter::text("window").matcher();
    /// assert!(matcher.matches(&item));
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub fn matcher(&self) -> ItemMatcher {
        ItemMatcher {
            source: self.source,
            needle: self.text.as_deref().map(str::to_ascii_lowercase),
            lower: String::new(),
        }
    }
}

/// One `list_items` search that a store feeds with stored records in item id order, in
/// batches it reads under its lock and hands to [`feed`](Self::feed) off it. It keeps the
/// matching items until the page and one more match, or until they pass
/// [`MAX_PAGE_BYTES`] (after two, so an oversized first item still gets a next cursor);
/// [`page`](Self::page) then cuts the page as
/// [`PageRequest::split_overfetch_sized`] does.
///
/// ```
/// use krusta_core::dataset::{DatasetItem, DatasetVersion, ItemFilter, ItemSearch, NewItem};
/// use krusta_core::id::{DatasetId, DatasetItemId};
/// use krusta_core::page::PageRequest;
/// use krusta_core::time::Timestamp;
/// use serde_json::json;
///
/// let records: Vec<String> = ["dsi_1", "dsi_2"]
///     .into_iter()
///     .map(|id| {
///         let id = DatasetItemId::try_from(id)?;
///         let (item, _) = DatasetItem::from_new_sized(
///             NewItem::new(json!("a")), id, DatasetId::generate(),
///             DatasetVersion::FIRST, Timestamp::now(),
///         )?;
///         Ok(serde_json::to_string(&item)?)
///     })
///     .collect::<Result<_, Box<dyn std::error::Error>>>()?;
/// let page = PageRequest::first(1);
/// let mut search = ItemSearch::new(&ItemFilter::default(), &page);
/// let decode = |text: &str| Ok(serde_json::from_str::<DatasetItem>(text).expect("valid"));
/// search.feed(records, decode)?;
/// assert!(search.is_done());
/// let page = search.page(|item| item.id.to_string());
/// assert_eq!((page.items.len(), page.next_cursor.as_deref()), (1, Some("dsi_1")));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct ItemSearch {
    matcher: ItemMatcher,
    /// The page it fills.
    request: PageRequest,
    /// The page's limit plus one.
    wanted: usize,
    /// The matches so far, with the length of their stored records.
    items: Vec<(DatasetItem, usize)>,
    /// The bytes of those records.
    bytes: usize,
}

impl ItemSearch {
    /// A search for `filter` (already validated) that fills `page`.
    pub fn new(filter: &ItemFilter, page: &PageRequest) -> Self {
        Self {
            matcher: filter.matcher(),
            request: page.clone(),
            wanted: page.effective_limit().saturating_add(1),
            items: Vec::new(),
            bytes: 0,
        }
    }

    /// Whether the search has what the page needs; a store stops reading then.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.items.len() >= self.wanted || (self.bytes > MAX_PAGE_BYTES && self.items.len() >= 2)
    }

    /// Decodes each stored record with `decode` and keeps the matching items, stopping as
    /// soon as the search [`is_done`](Self::is_done). CPU work: run it off the store's
    /// lock and the async runtime.
    ///
    /// # Errors
    ///
    /// The first error of `decode` (a record that does not decode is the backend's fault).
    pub fn feed(
        &mut self,
        records: impl IntoIterator<Item = String>,
        mut decode: impl FnMut(&str) -> Result<DatasetItem>,
    ) -> Result<()> {
        for record in records {
            if self.is_done() {
                break;
            }
            let item = decode(&record)?;
            if self.matcher.matches(&item) {
                self.bytes = self.bytes.saturating_add(record.len());
                self.items.push((item, record.len()));
            }
        }
        Ok(())
    }

    /// The page of the matches, and the cursor (by `cursor_of` the last item kept) when
    /// more follow.
    pub fn page(self, cursor_of: impl FnOnce(&DatasetItem) -> String) -> Page<DatasetItem> {
        let (items, next_cursor) = self.request.split_overfetch_sized(self.items, cursor_of);
        Page { items, next_cursor }
    }
}

/// An [`ItemFilter`] prepared for a search over many items ([`ItemFilter::matcher`]): the
/// search text is already lowercased, and the matcher keeps a scratch buffer, so matching
/// an item allocates nothing once the buffer has grown to the longest value.
#[derive(Debug, Clone)]
pub struct ItemMatcher {
    source: Option<ItemSourceKind>,
    /// The search text, lowercased (ASCII).
    needle: Option<String>,
    /// Scratch space for each lowercased value; keeps its capacity between items.
    lower: String,
}

impl ItemMatcher {
    /// Whether `item` matches, by the rules of [`ItemFilter`]'s fields.
    pub fn matches(&mut self, item: &DatasetItem) -> bool {
        if let Some(kind) = self.source
            && item.source.kind() != Some(kind)
        {
            return false;
        }
        let Some(needle) = &self.needle else {
            return true;
        };
        let lower = &mut self.lower;
        contains_text(&item.input, needle, lower)
            || item
                .ground_truth
                .as_ref()
                .is_some_and(|value| contains_text(value, needle, lower))
            || item
                .metadata
                .values()
                .any(|value| contains_text(value, needle, lower))
    }
}

/// Whether a string value inside `value` contains `needle` (already lowercase ASCII),
/// ignoring ASCII case. `lower` is scratch space for the lowercased value.
fn contains_text(value: &Value, needle: &str, lower: &mut String) -> bool {
    match value {
        Value::String(text) => contains_ignore_ascii_case(text, needle, lower),
        Value::Array(values) => values
            .iter()
            .any(|value| contains_text(value, needle, lower)),
        Value::Object(map) => map
            .values()
            .any(|value| contains_text(value, needle, lower)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

/// Whether `haystack` contains `needle` (already lowercase ASCII), ignoring ASCII case.
/// `haystack` is lowercased into `lower`, which keeps its capacity between calls.
fn contains_ignore_ascii_case(haystack: &str, needle: &str, lower: &mut String) -> bool {
    lower.clear();
    lower.push_str(haystack);
    lower.make_ascii_lowercase();
    lower.contains(needle)
}

/// One version of a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct VersionInfo {
    /// The version.
    pub version: DatasetVersion,
    /// When it was written.
    pub created_at: Timestamp,
    /// Items it created, updated or deleted.
    pub changed: u64,
}

impl VersionInfo {
    /// Version `version`, written at `created_at`, that changed `changed` items.
    ///
    /// ```
    /// use krusta_core::dataset::{DatasetVersion, VersionInfo};
    /// use krusta_core::time::Timestamp;
    ///
    /// let info = VersionInfo::new(DatasetVersion::FIRST, Timestamp(0), 3);
    /// assert_eq!(info.changed, 3);
    /// ```
    pub const fn new(version: DatasetVersion, created_at: Timestamp, changed: u64) -> Self {
        Self {
            version,
            created_at,
            changed,
        }
    }
}

/// Most trace ids [`PurgedSources`] lists: 10 000.
pub const MAX_PURGED_TRACE_IDS: usize = 10_000;

/// What `DatasetStore::purge_item` returns: the trace ids that the removed revisions held
/// in [`ItemSource::Trace`], so an operator can delete those traces too.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PurgedSources {
    /// Trace ids, deduplicated and sorted, at most [`MAX_PURGED_TRACE_IDS`].
    pub trace_ids: Vec<TraceId>,
    /// Whether ids beyond [`MAX_PURGED_TRACE_IDS`] were left out.
    pub truncated: bool,
}

impl PurgedSources {
    /// The trace ids of the [`ItemSource::Trace`] sources among `sources`, deduplicated,
    /// sorted and capped. Every backend builds its answer with it.
    ///
    /// ```
    /// use krusta_core::dataset::{ItemSource, PurgedSources};
    /// use krusta_core::trace::TraceId;
    ///
    /// let trace = ItemSource::Trace { trace_id: TraceId::from_u128(7), span_id: None };
    /// let purged = PurgedSources::from_sources([&trace, &ItemSource::Manual, &trace]);
    /// assert_eq!(purged.trace_ids, vec![TraceId::from_u128(7)]);
    /// assert!(!purged.truncated);
    /// ```
    pub fn from_sources<'a>(sources: impl IntoIterator<Item = &'a ItemSource>) -> Self {
        let ids: std::collections::BTreeSet<TraceId> = sources
            .into_iter()
            .filter_map(|source| match source {
                ItemSource::Trace { trace_id, .. } => Some(trace_id.clone()),
                _ => None,
            })
            .collect();
        let truncated = ids.len() > MAX_PURGED_TRACE_IDS;
        Self {
            trace_ids: ids.into_iter().take(MAX_PURGED_TRACE_IDS).collect(),
            truncated,
        }
    }
}

/// Parses the cursor of `DatasetStore::list_datasets`: the name of the last dataset of a
/// page. Anything else is `invalid_input`.
///
/// ```
/// use krusta_core::dataset::name_cursor;
///
/// assert_eq!(name_cursor("faq")?.as_str(), "faq");
/// assert!(name_cursor("").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn name_cursor(cursor: &str) -> Result<DatasetName> {
    DatasetName::try_from(cursor)
        .map_err(|err| Error::invalid_input("malformed dataset cursor").with_source(err))
}

/// Parses the cursor of `DatasetStore::list_items`: the id of the last item of a page.
/// Anything else is `invalid_input`.
///
/// ```
/// use krusta_core::dataset::item_cursor;
///
/// assert_eq!(item_cursor("dsi_1")?.as_str(), "dsi_1");
/// assert!(item_cursor("not an id").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn item_cursor(cursor: &str) -> Result<DatasetItemId> {
    DatasetItemId::try_from(cursor)
        .map_err(|err| Error::invalid_input("malformed item cursor").with_source(err))
}

/// Parses the cursor of `DatasetStore::item_history` and `list_versions`: the decimal
/// version of the last entry of a page. Anything else is `invalid_input`.
///
/// ```
/// use krusta_core::dataset::version_cursor;
///
/// assert_eq!(version_cursor("3")?.get(), 3);
/// assert!(version_cursor("0").is_err());
/// assert!(version_cursor("three").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn version_cursor(cursor: &str) -> Result<DatasetVersion> {
    let number = cursor
        .parse::<u64>()
        .map_err(|err| Error::invalid_input("malformed version cursor").with_source(err))?;
    DatasetVersion::try_from(number)
        .map_err(|err| Error::invalid_input("malformed version cursor").with_source(err))
}

/// The only snapshot format, serialized as `krusta.dataset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub enum SnapshotFormat {
    /// `krusta.dataset`.
    #[serde(rename = "krusta.dataset")]
    KrustaDataset,
}

/// The format version this crate writes and reads.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;

/// First line of a snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SnapshotHeader {
    /// Lets a reader reject other files early.
    pub format: SnapshotFormat,
    /// [`SNAPSHOT_FORMAT_VERSION`]; a reader rejects higher versions.
    pub format_version: u32,
    /// The dataset as it was exported.
    pub dataset: Dataset,
    /// The version the items are from.
    pub version: DatasetVersion,
    /// Items that follow the header.
    pub item_count: u64,
}

impl SnapshotHeader {
    /// The header of `dataset` at `version` with `item_count` items.
    pub fn new(dataset: Dataset, version: DatasetVersion, item_count: u64) -> Self {
        Self {
            format: SnapshotFormat::KrustaDataset,
            format_version: SNAPSHOT_FORMAT_VERSION,
            dataset,
            version,
            item_count,
        }
    }
}

/// Reads and writes snapshots: one dataset version as JSON Lines, the
/// [`SnapshotHeader`] first, then one [`DatasetItem`] per line. Synchronous (`std::io`):
/// async callers run it in `spawn_blocking` (AGENTS.md rule 13).
///
/// ```
/// use krusta_core::dataset::{Dataset, DatasetItem, NewDataset, NewItem, Snapshot, SnapshotHeader, DatasetVersion};
/// use krusta_core::id::{DatasetId, DatasetItemId, DatasetName, TenantId};
/// use krusta_core::time::Timestamp;
/// use serde_json::json;
///
/// let dataset = Dataset::create(TenantId::local(), DatasetId::generate(),
///     NewDataset::new(DatasetName::try_from("golden")?), Timestamp(0))?;
/// let item = DatasetItem::from_new(NewItem::new(json!("hi")), DatasetItemId::generate(),
///     dataset.id.clone(), DatasetVersion::FIRST, Timestamp(0))?;
///
/// let mut file = Vec::new();
/// Snapshot::write(&SnapshotHeader::new(dataset, DatasetVersion::FIRST, 1), [item.clone()], &mut file)?;
/// let (header, items) = Snapshot::read(file.as_slice())?;
/// assert_eq!(header.item_count, 1);
/// assert_eq!(items.collect::<Result<Vec<_>, _>>()?, vec![item]);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Snapshot;

impl Snapshot {
    /// Writes the header and the items to `out`, one line each. Items must come in
    /// strictly increasing id order, comparing ids byte by byte (the `Ord` of
    /// [`DatasetItemId`] and the order of `list_items`, so SQL stores sort with a binary
    /// collation), which also rules out an id twice. Fails with `invalid_input`, before
    /// writing anything, for a header a reader would refuse (a format version other than
    /// [`SNAPSHOT_FORMAT_VERSION`], more than [`MAX_ITEMS`] items); and, after writing what
    /// came before, for an item larger than [`MAX_ITEM_BYTES`], an item out of order, or a
    /// count that differs from the header's `item_count`.
    pub fn write(
        header: &SnapshotHeader,
        items: impl IntoIterator<Item = DatasetItem>,
        mut out: impl Write,
    ) -> Result<()> {
        if header.item_count > MAX_ITEMS {
            return Err(Error::invalid_input(format!(
                "a snapshot holds at most {MAX_ITEMS} items"
            )));
        }
        if header.format_version != SNAPSHOT_FORMAT_VERSION {
            return Err(Error::invalid_input(format!(
                "this writer writes snapshot format version {SNAPSHOT_FORMAT_VERSION}"
            )));
        }
        write_line(&mut out, header, MAX_DATASET_BYTES + HEADER_SLACK)?;
        let mut count = 0_u64;
        let mut previous: Option<DatasetItemId> = None;
        for item in items {
            if previous.as_ref().is_some_and(|id| *id >= item.id) {
                return Err(Error::invalid_input(format!(
                    "snapshot items come in increasing id order; `{}` is out of order",
                    item.id
                )));
            }
            previous = Some(item.id.clone());
            count += 1;
            if count > header.item_count {
                return Err(Error::invalid_input(format!(
                    "the header announces {} items, more were given",
                    header.item_count
                )));
            }
            write_line(&mut out, &item, MAX_ITEM_BYTES)?;
        }
        if count != header.item_count {
            return Err(Error::invalid_input(format!(
                "the header announces {} items, {count} were written",
                header.item_count
            )));
        }
        out.flush().map_err(Error::backend)
    }

    /// Reads the header, then returns an iterator over the items. Each line is at most
    /// [`MAX_ITEM_BYTES`]; the iterator fails when a line is larger or not an item, and at
    /// the end when the count differs from the header's `item_count`. A snapshot holds at
    /// most [`MAX_ITEMS`] items. Every format failure is `invalid_input`; a failing reader
    /// is `backend`. The reader does not check item order or duplicate ids;
    /// `import_items` refuses a duplicate id.
    pub fn read<R: BufRead>(mut input: R) -> Result<(SnapshotHeader, SnapshotItems<R>)> {
        let line = read_line(&mut input, MAX_DATASET_BYTES + HEADER_SLACK)?
            .filter(|line| !line.is_empty())
            .ok_or_else(|| Error::invalid_input("the snapshot has no header on its first line"))?;
        let header: SnapshotHeader = serde_json::from_slice(&line).map_err(|err| {
            Error::invalid_input("the first line is not a snapshot header").with_source(err)
        })?;
        if header.format_version == 0 {
            return Err(Error::invalid_input(
                "snapshot format version 0 does not exist",
            ));
        }
        if header.format_version > SNAPSHOT_FORMAT_VERSION {
            return Err(Error::invalid_input(format!(
                "snapshot format version {} is newer than this reader ({SNAPSHOT_FORMAT_VERSION})",
                header.format_version
            )));
        }
        if header.item_count > MAX_ITEMS {
            return Err(Error::invalid_input(format!(
                "a snapshot holds at most {MAX_ITEMS} items"
            )));
        }
        let expected = header.item_count;
        Ok((
            header,
            SnapshotItems {
                input,
                expected,
                read: 0,
                line: 1,
                done: false,
            },
        ))
    }
}

/// Room in the header line besides the dataset record.
const HEADER_SLACK: usize = 64 * 1024;

/// The items of a snapshot, read one line at a time. See [`Snapshot::read`].
#[derive(Debug)]
pub struct SnapshotItems<R> {
    input: R,
    expected: u64,
    read: u64,
    /// Physical line number of the last line read; the header is line 1.
    line: u64,
    done: bool,
}

impl<R: BufRead> SnapshotItems<R> {
    /// Reads the rest of the input; `true` when every line left is blank (a trailing
    /// blank line), `false` at the first line that is not.
    fn only_blank_lines_left(&mut self) -> Result<bool> {
        while let Some(line) = read_line(&mut self.input, MAX_ITEM_BYTES)? {
            if !line.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl<R: BufRead> Iterator for SnapshotItems<R> {
    type Item = Result<DatasetItem>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let line = match read_line(&mut self.input, MAX_ITEM_BYTES) {
            Ok(line) => line,
            Err(err) => {
                self.done = true;
                return Some(Err(err));
            }
        };
        self.line += 1;
        let line = match line {
            Some(line) if line.is_empty() => match self.only_blank_lines_left() {
                Ok(true) => None,
                Ok(false) => {
                    self.done = true;
                    return Some(Err(Error::invalid_input(format!(
                        "line {} is blank",
                        self.line
                    ))));
                }
                Err(err) => {
                    self.done = true;
                    return Some(Err(err));
                }
            },
            other => other,
        };
        let Some(line) = line else {
            self.done = true;
            return (self.read != self.expected).then(|| {
                Err(Error::invalid_input(format!(
                    "the header announces {} items, the snapshot has {}",
                    self.expected, self.read
                )))
            });
        };
        self.read += 1;
        if self.read > self.expected {
            self.done = true;
            return Some(Err(Error::invalid_input(format!(
                "the header announces {} items, the snapshot has more",
                self.expected
            ))));
        }
        let item = serde_json::from_slice(&line).map_err(|err| {
            Error::invalid_input(format!("line {} is not a dataset item", self.line))
                .with_source(err)
        });
        if item.is_err() {
            self.done = true;
        }
        Some(item)
    }
}

/// Serializes `value` as one line of at most `cap` bytes.
fn write_line(out: &mut impl Write, value: &impl Serialize, cap: usize) -> Result<()> {
    let mut line = serde_json::to_vec(value)
        .map_err(|err| Error::internal("cannot serialize a snapshot line").with_source(err))?;
    if line.len() > cap {
        return Err(Error::invalid_input(format!(
            "a snapshot line is at most {cap} bytes, this one is {}",
            line.len()
        )));
    }
    line.push(b'\n');
    out.write_all(&line).map_err(Error::backend)
}

/// Reads one line without its line break (`\n` or `\r\n`), reading at most `cap + 2`
/// bytes of it; `None` at the end of the input, an empty vector for a blank line. A line
/// longer than `cap` is `invalid_input`.
fn read_line(input: &mut impl BufRead, cap: usize) -> Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(2);
    let read = Read::take(&mut *input, limit)
        .read_until(b'\n', &mut line)
        .map_err(Error::backend)?;
    if read == 0 {
        return Ok(None);
    }
    if line.last() == Some(&b'\n') {
        line.pop();
        if line.last() == Some(&b'\r') {
            line.pop();
        }
    }
    if line.len() > cap {
        return Err(Error::invalid_input(format!(
            "a snapshot line is longer than {cap} bytes"
        )));
    }
    Ok(Some(line))
}

/// `invalid_input` when `value` serializes to more than `cap` bytes.
pub(crate) fn check_size(what: &str, value: &impl Serialize, cap: usize) -> Result<()> {
    checked_size(what, value, cap).map(drop)
}

/// The serialized length of `value`; `invalid_input` when it is above `cap` bytes.
fn checked_size(what: &str, value: &impl Serialize, cap: usize) -> Result<usize> {
    let len = serialized_len(value)?;
    if len > cap {
        return Err(Error::invalid_input(format!(
            "a serialized {what} is at most {cap} bytes, this one is {len}"
        )));
    }
    Ok(len)
}

/// Length of the JSON of `value`, counted without keeping it.
fn serialized_len(value: &impl Serialize) -> Result<usize> {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value)
        .map_err(|err| Error::internal("cannot serialize a dataset record").with_source(err))?;
    Ok(count.0)
}

/// `invalid_input` unless `name` is 1 to [`MAX_NAME_CHARS`] characters. `what` names the
/// value with its article ("an experiment name"). The one check of every display name.
pub(crate) fn check_name(what: &str, name: &str) -> Result<()> {
    if (1..=MAX_NAME_CHARS).contains(&name.chars().count()) {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "{what} is 1 to {MAX_NAME_CHARS} characters"
        )))
    }
}

/// `invalid_input` when `text` is longer than [`MAX_DESCRIPTION_CHARS`]. `what` names the
/// value with its article ("a comment"). The one check of every free text.
pub(crate) fn check_text(what: &str, text: Option<&str>) -> Result<()> {
    if text.is_some_and(|text| text.chars().count() > MAX_DESCRIPTION_CHARS) {
        return Err(Error::invalid_input(format!(
            "{what} is at most {MAX_DESCRIPTION_CHARS} characters"
        )));
    }
    Ok(())
}

/// Schemas need a JSON Schema validator, a dependency not approved yet (RFC 0017, open
/// question 1).
fn check_no_schema(input: Option<&Value>, ground_truth: Option<&Value>) -> Result<()> {
    if input.is_some() || ground_truth.is_some() {
        return Err(Error::unsupported(
            "dataset schemas are not supported yet: no JSON Schema validator is available",
        ));
    }
    Ok(())
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Dataset>();
    assert_send_sync::<DatasetItem>();
    assert_send_sync::<NewItem>();
    assert_send_sync::<ItemWrite>();
    assert_send_sync::<ItemMatcher>();
    assert_send_sync::<BuiltRevision>();
    assert_send_sync::<ItemSearch>();
    assert_send_sync::<SnapshotItems<&[u8]>>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dataset() -> Dataset {
        Dataset::create(
            TenantId::local(),
            DatasetId::try_from("ds_1").unwrap(),
            NewDataset::new(DatasetName::try_from("golden").unwrap()),
            Timestamp(5),
        )
        .unwrap()
    }

    fn item(n: u32) -> DatasetItem {
        DatasetItem::from_new(
            NewItem::new(json!(format!("question {n}"))),
            DatasetItemId::try_from(format!("dsi_{n}")).unwrap(),
            DatasetId::try_from("ds_1").unwrap(),
            DatasetVersion::FIRST,
            Timestamp(7),
        )
        .unwrap()
    }

    fn snapshot(items: &[DatasetItem], announced: u64) -> Vec<u8> {
        let mut file = Vec::new();
        write_line(
            &mut file,
            &SnapshotHeader::new(dataset(), DatasetVersion::FIRST, announced),
            MAX_DATASET_BYTES,
        )
        .unwrap();
        for item in items {
            write_line(&mut file, item, MAX_ITEM_BYTES).unwrap();
        }
        file
    }

    #[test]
    fn versions_are_one_to_two_to_the_53_minus_one() {
        assert!(DatasetVersion::try_from(MAX_VERSION).is_ok());
        assert!(DatasetVersion::try_from(MAX_VERSION + 1).is_err());
        assert!(
            DatasetVersion::try_from(MAX_VERSION)
                .unwrap()
                .next()
                .is_err()
        );
        assert!(serde_json::from_value::<DatasetVersion>(json!(0)).is_err());
        assert_eq!(
            serde_json::to_value(DatasetVersion::FIRST).unwrap(),
            json!(1)
        );
    }

    #[test]
    fn items_round_trip_with_their_wire_shape() {
        let mut item = item(1);
        item.tool_mocks = vec![ToolMock::new(
            ToolName::from_static("refund"),
            MockMatcher::Arguments {
                arguments: json!({"order": 7}),
            },
            MockResult::Error {
                message: "declined".into(),
            },
        )];
        item.source = ItemSource::Trace {
            trace_id: TraceId::from_u128(1),
            span_id: None,
        };
        let value = serde_json::to_value(&item).unwrap();
        assert_eq!(value["tool_mocks"][0]["matcher"]["type"], "arguments");
        assert_eq!(value["tool_mocks"][0]["result"]["type"], "error");
        assert_eq!(value["source"]["type"], "trace");
        assert!(value.get("ground_truth").is_none());
        assert_eq!(serde_json::from_value::<DatasetItem>(value).unwrap(), item);
    }

    #[test]
    fn unknown_variants_are_read_back_but_never_written() {
        let read: DatasetItem = serde_json::from_value(json!({
            "id": "dsi_1", "dataset_id": "ds_1", "version": 1, "input": "x",
            "tool_mocks": [{"tool": "t", "matcher": {"type": "regex"}, "result": {"type": "stream"}}],
            "unmocked_tool_policy": "ask",
            "source": {"type": "crawler"}, "created_at": 0
        }))
        .unwrap();
        assert_eq!(read.source, ItemSource::Unknown);
        assert_eq!(read.tool_mocks[0].matcher, MockMatcher::Unknown);
        assert_eq!(read.unmocked_tool_policy, Some(UnmockedToolPolicy::Unknown));
        assert!(!UnmockedToolPolicy::Unknown.allows_live_calls());
        assert!(!MockMatcher::Unknown.matches(&json!({})));

        let new = NewItem {
            id: None,
            input: read.input,
            ground_truth: None,
            tool_mocks: read.tool_mocks,
            unmocked_tool_policy: None,
            scorers: Vec::new(),
            source: ItemSource::Manual,
            metadata: Map::new(),
        };
        let err = new.validate().unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(err.message().contains("tool_mocks[0]"));
        assert!(std::error::Error::source(&err).is_some());
        let policy =
            NewItem::new(json!("x")).with_unmocked_tool_policy(UnmockedToolPolicy::Unknown);
        assert!(policy.validate().is_err());
    }

    #[test]
    fn item_filters_reject_unknown_source_kinds() {
        assert!(serde_json::from_value::<ItemFilter>(json!({"source": "crawler"})).is_err());
        let filter: ItemFilter = serde_json::from_value(json!({"source": "trace"})).unwrap();
        assert!(!filter.matches(&item(1)));
        assert!(
            ItemFilter {
                text: Some(String::new()),
                source: None
            }
            .validate()
            .is_err()
        );
        assert!(
            ItemFilter {
                text: Some("x".repeat(201)),
                source: None
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn items_above_one_mebibyte_are_refused() {
        let big = NewItem::new(json!("x".repeat(MAX_ITEM_BYTES)));
        assert_eq!(
            big.validate().unwrap_err().code(),
            crate::ErrorCode::InvalidInput
        );
        let many = NewItem::new(json!("x")).with_scorers(vec![ScorerName::from_static("s"); 101]);
        assert!(many.validate().is_err());
    }

    #[test]
    fn writes_check_their_shape_before_the_store() {
        let a = DatasetItemId::try_from("dsi_a").unwrap();
        let twice = ItemWrite::default().with_upsert(vec![
            NewItem::new(json!(1)).with_id(a.clone()),
            NewItem::new(json!(2)).with_id(a.clone()),
        ]);
        assert!(twice.validate().is_err());
        assert!(
            ItemWrite::default()
                .with_delete(vec![a.clone(), a.clone()])
                .validate()
                .is_err()
        );
        let too_many =
            ItemWrite::default().with_upsert(vec![NewItem::new(json!(1)); MAX_WRITE_ITEMS + 1]);
        assert!(too_many.validate().is_err());
        let fine = ItemWrite::default()
            .with_upsert(vec![NewItem::new(json!(1)), NewItem::new(json!(2))])
            .with_delete(vec![a])
            .expecting(0);
        fine.validate().unwrap();
        assert_eq!(serde_json::to_value(&fine).unwrap()["expected_version"], 0);
    }

    #[test]
    fn schemas_are_unsupported_until_a_validator_is_approved() {
        let mut new = NewDataset::new(DatasetName::try_from("golden").unwrap());
        new.input_schema = Some(json!({"type": "string"}));
        assert_eq!(
            new.validate().unwrap_err().code(),
            crate::ErrorCode::Unsupported
        );
        let patch: DatasetPatch =
            serde_json::from_value(json!({"input_schema": {"type": "string"}})).unwrap();
        assert_eq!(
            patch.validate().unwrap_err().code(),
            crate::ErrorCode::Unsupported
        );
        let clear: DatasetPatch = serde_json::from_value(json!({"input_schema": null})).unwrap();
        clear.validate().unwrap();
    }

    #[test]
    fn patches_clear_set_or_keep_each_field() {
        let mut dataset = dataset();
        dataset.description = Some("old".into());
        let patch: DatasetPatch =
            serde_json::from_value(json!({"description": null, "metadata": {"a": 1}})).unwrap();
        dataset.apply(patch, Timestamp(9)).unwrap();
        assert_eq!(dataset.description, None);
        assert_eq!(dataset.metadata["a"], 1);
        assert_eq!(dataset.updated_at, Timestamp(9));
        assert_eq!(dataset.created_at, Timestamp(5));

        let keep: DatasetPatch = serde_json::from_value(json!({"name": "renamed"})).unwrap();
        dataset.apply(keep, Timestamp(10)).unwrap();
        assert_eq!(dataset.name.as_str(), "renamed");
        assert_eq!(dataset.metadata["a"], 1);

        let mut huge = Map::new();
        huge.insert("blob".into(), json!("x".repeat(MAX_DATASET_BYTES)));
        let before = dataset.clone();
        let err = dataset
            .apply(
                DatasetPatch {
                    metadata: Some(huge),
                    ..Default::default()
                },
                Timestamp(11),
            )
            .unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert_eq!(dataset, before);
    }

    #[test]
    fn snapshots_round_trip() {
        let items = vec![item(1), item(2)];
        let mut file = Vec::new();
        Snapshot::write(
            &SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 2),
            items.clone(),
            &mut file,
        )
        .unwrap();
        assert_eq!(file.split(|b| *b == b'\n').count(), 4);
        let (header, read) = Snapshot::read(file.as_slice()).unwrap();
        assert_eq!(header.format, SnapshotFormat::KrustaDataset);
        assert_eq!(
            serde_json::to_value(header.format).unwrap(),
            json!("krusta.dataset")
        );
        assert_eq!(read.collect::<Result<Vec<_>>>().unwrap(), items);
    }

    #[test]
    fn snapshots_check_their_item_count() {
        let short = snapshot(&[item(1)], 2);
        let (_, read) = Snapshot::read(short.as_slice()).unwrap();
        assert!(read.collect::<Result<Vec<_>>>().is_err());

        let long = snapshot(&[item(1), item(2)], 1);
        let (_, read) = Snapshot::read(long.as_slice()).unwrap();
        assert!(read.collect::<Result<Vec<_>>>().is_err());

        let mut too_many = Vec::new();
        write_line(
            &mut too_many,
            &SnapshotHeader::new(dataset(), DatasetVersion::FIRST, MAX_ITEMS + 1),
            MAX_DATASET_BYTES,
        )
        .unwrap();
        assert!(Snapshot::read(too_many.as_slice()).is_err());

        let mut file = Vec::new();
        let err = Snapshot::write(
            &SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 3),
            [item(1)],
            &mut file,
        );
        assert!(err.is_err());
    }

    #[test]
    fn snapshots_refuse_other_files_and_newer_formats() {
        assert!(Snapshot::read(&b""[..]).is_err());
        assert!(Snapshot::read(&b"{\"a\":1}\n"[..]).is_err());
        let mut header =
            serde_json::to_value(SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 0)).unwrap();
        header["format_version"] = json!(2);
        let file = format!("{header}\n");
        assert!(Snapshot::read(file.as_bytes()).is_err());
        header["format_version"] = json!(1);
        header["format"] = json!("other");
        let file = format!("{header}\n");
        assert!(Snapshot::read(file.as_bytes()).is_err());
    }

    #[test]
    fn snapshot_lines_are_capped_while_reading() {
        let mut file = snapshot(&[], 1);
        file.extend(std::iter::repeat_n(b'x', MAX_ITEM_BYTES + 10));
        file.push(b'\n');
        let (_, mut read) = Snapshot::read(file.as_slice()).unwrap();
        let err = read.next().unwrap().unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(read.next().is_none());
    }

    #[test]
    fn an_item_at_the_limit_exports_and_imports_again() {
        let mut item = item(1);
        let overhead = item.serialized_len().unwrap() - "\"question 1\"".len();
        item.input = json!("x".repeat(MAX_ITEM_BYTES - overhead - 2));
        assert_eq!(item.serialized_len().unwrap(), MAX_ITEM_BYTES);
        let mut file = Vec::new();
        Snapshot::write(
            &SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 1),
            [item.clone()],
            &mut file,
        )
        .unwrap();
        let (_, read) = Snapshot::read(file.as_slice()).unwrap();
        assert_eq!(read.collect::<Result<Vec<_>>>().unwrap(), vec![item]);
    }

    #[test]
    fn crlf_and_trailing_blank_lines_are_accepted() {
        let file = String::from_utf8(snapshot(&[item(1)], 1))
            .unwrap()
            .replace('\n', "\r\n")
            + "\r\n";
        let (_, read) = Snapshot::read(file.as_bytes()).unwrap();
        assert_eq!(read.collect::<Result<Vec<_>>>().unwrap().len(), 1);
    }

    #[test]
    fn a_new_item_at_the_limit_is_refused_when_it_becomes_too_large() {
        let mut new = NewItem::new(json!(""));
        let overhead = serde_json::to_vec(&new).unwrap().len() - 2;
        new.input = json!("x".repeat(MAX_ITEM_BYTES - overhead - 2));
        new.validate().unwrap();
        let err = DatasetItem::from_new(
            new,
            DatasetItemId::try_from("dsi_1").unwrap(),
            DatasetId::try_from("ds_1").unwrap(),
            DatasetVersion::FIRST,
            Timestamp(7),
        )
        .unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
    }

    #[test]
    fn a_new_dataset_at_the_limit_is_refused_when_it_becomes_too_large() {
        let mut new = NewDataset::new(DatasetName::try_from("golden").unwrap());
        let overhead = serde_json::to_vec(&new).unwrap().len();
        let mut metadata = Map::new();
        metadata.insert(
            "a".into(),
            json!("x".repeat(MAX_DATASET_BYTES - overhead - 20)),
        );
        new.metadata = metadata;
        new.validate().unwrap();
        let err = Dataset::create(
            TenantId::local(),
            DatasetId::try_from("ds_1").unwrap(),
            new,
            Timestamp(5),
        )
        .unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
    }

    #[test]
    fn unknown_sources_have_no_kind_and_match_no_source_filter() {
        assert_eq!(ItemSource::Unknown.kind(), None);
        let mut unknown = item(1);
        unknown.source = ItemSource::Unknown;
        assert!(
            !ItemFilter::default()
                .with_source(ItemSourceKind::Manual)
                .matches(&unknown)
        );
        assert!(ItemFilter::default().matches(&unknown));
    }

    #[test]
    fn long_file_names_and_huge_expected_versions_are_refused() {
        let import = NewItem::new(json!("x")).with_source(ItemSource::Import {
            file_name: Some("f".repeat(MAX_NAME_CHARS + 1)),
        });
        assert!(import.validate().is_err());
        let write = ItemWrite::default()
            .with_upsert(vec![NewItem::new(json!(1))])
            .expecting(MAX_VERSION + 1);
        assert!(write.validate().is_err());
    }

    #[test]
    fn snapshot_headers_are_checked_on_both_sides() {
        let mut file = Vec::new();
        let header = SnapshotHeader::new(dataset(), DatasetVersion::FIRST, MAX_ITEMS + 1);
        assert!(Snapshot::write(&header, [], &mut file).is_err());
        assert_eq!(file.len(), 0);

        let mut header =
            serde_json::to_value(SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 0)).unwrap();
        header["format_version"] = json!(0);
        assert!(Snapshot::read(format!("{header}\n").as_bytes()).is_err());
        assert!(Snapshot::read(format!("\n{header}\n").as_bytes()).is_err());
    }

    #[test]
    fn blank_lines_between_items_are_refused_with_their_line_number() {
        let mut file = snapshot(&[item(1)], 2);
        file.push(b'\n');
        file.extend(serde_json::to_vec(&item(2)).unwrap());
        file.push(b'\n');
        let (_, read) = Snapshot::read(file.as_slice()).unwrap();
        let err = read.collect::<Result<Vec<_>>>().unwrap_err();
        assert!(
            err.message().contains("line 3 is blank"),
            "{}",
            err.message()
        );

        let mut bad = snapshot(&[], 1);
        bad.extend(b"\n\nnot json\n");
        let (_, read) = Snapshot::read(bad.as_slice()).unwrap();
        let err = read.collect::<Result<Vec<_>>>().unwrap_err();
        assert!(
            err.message().contains("line 2 is blank"),
            "{}",
            err.message()
        );

        let mut wrong = snapshot(&[], 1);
        wrong.extend(b"not json\n");
        let (_, read) = Snapshot::read(wrong.as_slice()).unwrap();
        let err = read.collect::<Result<Vec<_>>>().unwrap_err();
        assert!(err.message().contains("line 2 is not"), "{}", err.message());
    }

    #[test]
    fn item_search_is_the_reference_for_every_backend() {
        let mut item = item(1);
        item.ground_truth = Some(json!({"answer": "Thirty days"}));
        item.metadata
            .insert("tags".into(), json!([{"name": "Billing"}]));
        item.metadata.insert("n".into(), json!(7));
        assert!(ItemFilter::text("thirty").matches(&item));
        assert!(ItemFilter::text("BILLING").matches(&item));
        assert!(!ItemFilter::text("7").matches(&item));
        assert!(!ItemFilter::text("tags").matches(&item));
        assert!(
            ItemFilter::text("question")
                .with_source(ItemSourceKind::Manual)
                .matches(&item)
        );
        assert!(
            !ItemFilter::text("question")
                .with_source(ItemSourceKind::Trace)
                .matches(&item)
        );
        assert!(
            !ItemFilter::text("missing")
                .with_source(ItemSourceKind::Manual)
                .matches(&item)
        );
    }

    #[test]
    fn mock_messages_and_file_names_follow_the_text_caps() {
        let long = ToolMock::new(
            ToolName::from_static("t"),
            MockMatcher::Any,
            MockResult::Error {
                message: "m".repeat(MAX_DESCRIPTION_CHARS + 1),
            },
        );
        assert!(
            NewItem::new(json!("x"))
                .with_tool_mocks(vec![long])
                .validate()
                .is_err()
        );
        let empty = NewItem::new(json!("x")).with_source(ItemSource::Import {
            file_name: Some(String::new()),
        });
        assert!(empty.validate().is_err());
    }

    #[test]
    fn writers_refuse_headers_and_counts_a_reader_would_refuse() {
        let mut header = SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 1);
        header.format_version = 2;
        let mut file = Vec::new();
        assert!(Snapshot::write(&header, [item(1)], &mut file).is_err());
        assert_eq!(file.len(), 0);

        let header = SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 1);
        let mut file = Vec::new();
        assert!(Snapshot::write(&header, [item(1), item(2), item(3)], &mut file).is_err());
        assert_eq!(file.split(|b| *b == b'\n').count(), 3);
    }

    #[test]
    fn writers_refuse_items_out_of_order_or_twice() {
        let header = SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 2);
        let mut file = Vec::new();
        assert!(Snapshot::write(&header, [item(2), item(1)], &mut file).is_err());
        let mut file = Vec::new();
        assert!(Snapshot::write(&header, [item(1), item(1)], &mut file).is_err());
        let mut file = Vec::new();
        Snapshot::write(&header, [item(1), item(2)], &mut file).unwrap();
    }

    #[test]
    fn the_snapshot_limit_is_the_rfc_sum() {
        assert_eq!(MAX_SNAPSHOT_BYTES, 268_863_137);
    }

    #[test]
    fn purged_sources_are_capped() {
        let sources: Vec<_> = (0..=MAX_PURGED_TRACE_IDS as u128)
            .map(|n| ItemSource::Trace {
                trace_id: TraceId::from_u128(n + 1),
                span_id: None,
            })
            .collect();
        let purged = PurgedSources::from_sources(&sources);
        assert_eq!(purged.trace_ids.len(), MAX_PURGED_TRACE_IDS);
        assert!(purged.truncated);
        assert_eq!(purged.trace_ids[0], TraceId::from_u128(1));
        let fits = PurgedSources::from_sources(&sources[..MAX_PURGED_TRACE_IDS]);
        assert!(!fits.truncated);
    }

    #[test]
    fn writers_order_ids_byte_by_byte() {
        let with_id = |id: &str| {
            let mut item = item(1);
            item.id = DatasetItemId::try_from(id).unwrap();
            item
        };
        let header = SnapshotHeader::new(dataset(), DatasetVersion::FIRST, 2);
        let mut file = Vec::new();
        Snapshot::write(&header, [with_id("dsi_B"), with_id("dsi_a")], &mut file).unwrap();
        let mut file = Vec::new();
        assert!(Snapshot::write(&header, [with_id("dsi_a"), with_id("dsi_B")], &mut file).is_err());
    }

    #[test]
    fn an_entry_error_keeps_its_code_and_cause() {
        let err = at_index("upsert", 3, Error::internal("cannot measure the item"));
        assert_eq!(err.code(), crate::ErrorCode::Internal);
        assert_eq!(err.message(), "upsert[3]: cannot measure the item");
        let source = std::error::Error::source(&err).unwrap();
        assert_eq!(source.to_string(), "internal: cannot measure the item");
    }

    #[test]
    fn names_and_texts_share_one_check_each() {
        assert!(check_name("a queue name", &"n".repeat(MAX_NAME_CHARS)).is_ok());
        let err = check_name("a queue name", "").unwrap_err();
        assert_eq!(err.message(), "a queue name is 1 to 200 characters");
        assert!(check_name("a queue name", &"n".repeat(MAX_NAME_CHARS + 1)).is_err());

        assert!(check_text("a comment", None).is_ok());
        assert!(check_text("a comment", Some(&"x".repeat(MAX_DESCRIPTION_CHARS))).is_ok());
        let long = "x".repeat(MAX_DESCRIPTION_CHARS + 1);
        let err = check_text("a comment", Some(&long)).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert_eq!(err.message(), "a comment is at most 4096 characters");

        assert_eq!(crate::feedback::MAX_TEXT_CHARS, MAX_DESCRIPTION_CHARS);
        assert_eq!(crate::feedback::MAX_QUEUE_NAME_CHARS, MAX_NAME_CHARS);
    }

    #[test]
    fn import_checks_name_the_failing_item() {
        let unknown = NewItem::new(json!("b")).with_source(ItemSource::Unknown);
        let err = check_import(&[NewItem::new(json!("a")), unknown]).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(err.message().starts_with("item 1: "), "{}", err.message());

        let id = DatasetItemId::generate();
        let twice = [
            NewItem::new(json!("a")).with_id(id.clone()),
            NewItem::new(json!("b")).with_id(id),
        ];
        let err = check_import(&twice).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(err.message().contains("appears twice"), "{}", err.message());
    }

    #[test]
    fn import_length_allows_the_limit_and_rejects_one_more() {
        let max = usize::try_from(MAX_ITEMS).unwrap();
        assert!(check_import_len(max).is_ok());
        let err = check_import_len(max + 1).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(err.message().contains("at most"), "{}", err.message());
    }

    #[test]
    fn totals_allow_the_limits_and_reject_one_more() {
        assert!(check_totals(MAX_ITEMS, MAX_DATASET_ITEM_BYTES).is_ok());
        assert!(check_totals(MAX_ITEMS + 1, 0).is_err());
        assert!(check_totals(0, MAX_DATASET_ITEM_BYTES + 1).is_err());
    }

    #[test]
    fn a_version_after_the_latest_does_not_resolve() {
        let new = NewDataset::new(DatasetName::try_from("support").unwrap());
        let tenant = TenantId::try_from("acme").unwrap();
        let mut dataset =
            Dataset::create(tenant, DatasetId::generate(), new, Timestamp::now()).unwrap();
        dataset.latest_version = Some(DatasetVersion::FIRST);
        assert_eq!(
            dataset.resolve_version(None).unwrap(),
            Some(DatasetVersion::FIRST)
        );
        assert_eq!(
            dataset
                .resolve_version(Some(DatasetVersion::FIRST))
                .unwrap(),
            Some(DatasetVersion::FIRST)
        );
        let later = DatasetVersion::FIRST.next().unwrap();
        let err = dataset.resolve_version(Some(later)).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
    }

    #[test]
    fn a_sized_item_reports_the_size_it_checked() {
        let build = |input| {
            DatasetItem::from_new_sized(
                NewItem::new(input),
                DatasetItemId::generate(),
                DatasetId::generate(),
                DatasetVersion::FIRST,
                Timestamp::now(),
            )
        };
        let (item, size) = build(json!({"q": "refund"})).unwrap();
        assert_eq!(size, item.serialized_len().unwrap());
        assert_eq!(size, serde_json::to_vec(&item).unwrap().len());

        let err = build(json!("x".repeat(MAX_ITEM_BYTES))).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        assert!(err.message().starts_with("a serialized item is at most"));
    }

    #[test]
    fn a_prepared_matcher_agrees_with_matches_across_items() {
        let build = |input| {
            DatasetItem::from_new(
                NewItem::new(input),
                DatasetItemId::generate(),
                DatasetId::generate(),
                DatasetVersion::FIRST,
                Timestamp(0),
            )
            .unwrap()
        };
        // A long value first, so the scratch buffer is reused for shorter ones after it.
        let items = [
            build(json!("x".repeat(500))),
            build(json!("Refund WINDOW")),
            build(json!("win")),
            build(json!({"q": ["nested", "WiNdOw"]})),
        ];
        for filter in [
            ItemFilter::text("window"),
            ItemFilter::default(),
            ItemFilter::text("window").with_source(ItemSourceKind::Trace),
        ] {
            let mut matcher = filter.matcher();
            for item in &items {
                assert_eq!(matcher.matches(item), filter.matches(item), "{filter:?}");
            }
        }
    }

    #[test]
    fn text_search_ignores_ascii_case_only() {
        let mut lower = String::new();
        let mut contains = |haystack: &str, needle: &str| {
            contains_ignore_ascii_case(haystack, &needle.to_ascii_lowercase(), &mut lower)
        };
        assert!(contains("Reset the WINDOW", "window"));
        assert!(contains("window", "WiNdOw"));
        assert!(contains("anything", ""));
        assert!(!contains("win", "window"));
        // The buffer is reused: a long value does not leak into the next, shorter one.
        assert!(!contains("abc", "window"));
        // Non-ASCII letters match only literally, as before.
        assert!(contains("Café crème", "CAFé"));
        assert!(!contains("Café", "CAFÉ"));
        assert!(!contains("école", "École"));
        assert!(!contains("bär", "BÄR"));
    }
}
