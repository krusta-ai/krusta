//! [`VectorizeStore`]: embeddings in Cloudflare Vectorize (v2), over its REST API.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use krusta_core::connector::{
    DistanceMetric, Filter, VectorMatch, VectorQuery, VectorRecord, VectorStore,
};
use krusta_core::id::TenantId;
use krusta_core::{Error, ErrorCode, Result};
use reqwest::Method;
use reqwest::header::CONTENT_TYPE;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::client::{ApiFailure, CloudflareClient};

/// Most matches a query may return when it asks for metadata (Vectorize limit).
pub const MAX_TOP_K: u32 = 50;
/// Most metadata indexes per Vectorize index (Vectorize limit).
pub const MAX_METADATA_INDEXES: usize = 10;
/// Dimension counts an index may have (Vectorize limit).
const DIMENSION_RANGE: std::ops::RangeInclusive<usize> = 32..=1536;
/// Longest vector id, in bytes (Vectorize limit).
const MAX_ID_BYTES: usize = 64;
/// Vectorize filters only see the first 64 bytes of an indexed string.
const MAX_FILTER_STRING_BYTES: usize = 64;
/// Most vectors per upsert request over the HTTP API (Vectorize limit).
const UPSERT_CHUNK: usize = 5000;
/// Pause between two polls of a mutation.
const POLL_INTERVAL: Duration = Duration::from_millis(500);
/// Longest Vectorize index name, in bytes (Vectorize limit).
const MAX_INDEX_NAME_BYTES: usize = 64;
/// Joins an index name to the tenant hash in the Vectorize index of a tenant other than
/// `default`: `<index>__t<hash>`.
const TENANT_MARK: &str = "__t";
/// Hex digits of the tenant hash (96 bits of SHA-256).
const TENANT_HASH_HEX: usize = 24;

/// The Vectorize index that holds `index` for `tenant` (RFC 0011: an index name is unique
/// per tenant).
///
/// `default` keeps the name as given, so indexes created before tenants existed stay in
/// `default`. Every other tenant gets `<index>__t<hash>`, `<hash>` being the first 24 hex
/// digits of the SHA-256 of the tenant id: Vectorize names allow only lowercase letters,
/// digits, `_` and `-`, which tenant ids are not limited to. No index name may end like
/// that (`invalid_input`), so a name of one tenant is never the Vectorize index of another.
/// A name must also match Vectorize's pattern (`^[a-z][a-z0-9_-]*[a-z0-9]$`), checked here
/// (`invalid_input`) so that no other spelling, such as upper case, can reach the index of
/// another tenant should Vectorize ever match names without regard to case.
/// A name that gets longer than Vectorize's 64 bytes fails with `unsupported`.
fn vectorize_index(tenant: &TenantId, index: &str) -> Result<String> {
    if !is_valid_index_name(index) {
        return Err(Error::invalid_input(format!(
            "Vectorize index names start with a lowercase letter, end with a lowercase letter \
             or digit, and hold only lowercase letters, digits, `_` and `-`: `{index}`"
        )));
    }
    if is_tenant_index(index) {
        return Err(Error::invalid_input(format!(
            "index names cannot end with `{TENANT_MARK}` and {TENANT_HASH_HEX} hex digits, \
             as the Vectorize indexes of tenants do: `{index}`"
        )));
    }
    let name = if tenant.is_local() {
        index.to_owned()
    } else {
        let hash = crate::sigv4::sha256_hex(tenant.as_str().as_bytes());
        format!("{index}{TENANT_MARK}{}", &hash[..TENANT_HASH_HEX])
    };
    if name.len() > MAX_INDEX_NAME_BYTES {
        return Err(Error::unsupported(format!(
            "Vectorize index names have at most {MAX_INDEX_NAME_BYTES} bytes, and in a tenant \
             other than `default` the name takes {} more: `{index}`",
            TENANT_MARK.len() + TENANT_HASH_HEX
        )));
    }
    Ok(name)
}

/// Whether `name` matches Vectorize's index name pattern `^[a-z][a-z0-9_-]*[a-z0-9]$`.
fn is_valid_index_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
        return false;
    };
    bytes.len() >= 2
        && first.is_ascii_lowercase()
        && (last.is_ascii_lowercase() || last.is_ascii_digit())
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// Whether `name` ends like the Vectorize index of a tenant other than `default`.
fn is_tenant_index(name: &str) -> bool {
    name.rsplit_once(TENANT_MARK).is_some_and(|(_, hash)| {
        hash.len() == TENANT_HASH_HEX
            && hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// Type of a Vectorize metadata index.
///
/// Vectorize may add index types; a listed index of a type this version does not know
/// still counts toward [`MAX_METADATA_INDEXES`] and is never recreated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum MetadataIndexType {
    /// String values (filters see the first 64 bytes).
    String,
    /// Number values.
    Number,
    /// Boolean values.
    Boolean,
}

impl MetadataIndexType {
    /// The index type for a metadata value, if Vectorize can index it.
    fn of(value: &Value) -> Option<Self> {
        match value {
            Value::String(_) => Some(Self::String),
            Value::Number(_) => Some(Self::Number),
            Value::Bool(_) => Some(Self::Boolean),
            Value::Null | Value::Array(_) | Value::Object(_) => None,
        }
    }
}

/// What this store knows about one index.
#[derive(Debug, Clone)]
struct IndexInfo {
    dimensions: usize,
    metric: DistanceMetric,
    /// Metadata indexes, loaded on the first upsert. `None` as a value is an index type
    /// this version does not know.
    metadata_indexes: Option<HashMap<String, Option<MetadataIndexType>>>,
}

/// A [`VectorStore`] in Cloudflare Vectorize, for apps running outside Workers.
///
/// # Behaviour worth knowing
///
/// - **Mutations are asynchronous.** Vectorize acknowledges an upsert or delete with a
///   mutation id and applies it later, which can take a couple of minutes (more than two
///   minutes was seen on a new index). By default this store returns as soon
///   as Vectorize accepted the mutation, so a query right after may not see it. With
///   [`with_mutation_wait`](Self::with_mutation_wait) it polls the index `info` endpoint
///   until `processedUpToMutation` reaches the mutation (or the timeout passes, which is a
///   `timeout` error). Even then a query may still miss the write for a while: `info` and
///   `query` are not read from one consistent view, so re-read when you need to see it.
/// - **Filters need metadata indexes**, created *before* the vectors are written. By
///   default `upsert` creates a metadata index for every top-level string, number or
///   boolean field it has not seen yet, up to Vectorize's limit of
///   [`MAX_METADATA_INDEXES`] per index; further fields are stored but cannot be
///   filtered on. Turn this off with
///   [`without_auto_metadata_indexes`](Self::without_auto_metadata_indexes) and use
///   [`create_metadata_index`](Self::create_metadata_index).
/// - **Filters**: `Eq`, `In` and `And` translate to Vectorize's `$eq`, `$in` and implicit
///   AND. Vectorize has no OR and no general NOT, so `Or` and `Not` fail with
///   `unsupported`, as do: filtering one field twice in an `And`, field names with `.` or
///   a leading `$` (`.` means nesting in Vectorize), values that are not strings, numbers
///   or booleans, strings over 64 bytes (Vectorize only indexes their first 64 bytes, so
///   equality could match other values) and an empty `In`.
/// - **Scores**: Vectorize returns cosine similarity for `cosine`, the L2 distance for
///   `euclidean` and the dot product for `dot-product`. The distance is negated so that
///   higher is more similar, as the trait requires; the other two are kept as they are.
/// - **Tenants** (RFC 0011): each tenant has its own Vectorize index per index name, so
///   tenants never share vectors, ids, settings or metadata indexes. The `default` tenant
///   uses the name as given, so indexes created before tenants existed stay in `default`
///   without a migration; another tenant's `docs` is the Vectorize index
///   `docs__t<hash>`, where `<hash>` is the first 24 hex digits of the SHA-256 of the
///   tenant id. Index names that end like that fail with `invalid_input`, and in a tenant
///   other than `default` index names can have at most 37 bytes (Vectorize allows 64).
/// - **Limits**: `top_k` above [`MAX_TOP_K`] fails with `unsupported` (Vectorize caps
///   queries that return metadata at 50); ids are 1 to 64 bytes; an index has 32 to 1536
///   dimensions (`create_index` fails with `unsupported` outside that range); an upsert of
///   more than 5000 records is sent in several requests and is not atomic.
///
/// ```no_run
/// use std::time::Duration;
/// use krusta_cloudflare::{CloudflareClient, VectorizeStore};
/// use krusta_core::connector::{DistanceMetric, VectorQuery, VectorRecord, VectorStore};
/// use krusta_core::id::TenantId;
///
/// # async fn demo() -> krusta_core::Result<()> {
/// let store = VectorizeStore::new(CloudflareClient::from_env()?)
///     .with_mutation_wait(Duration::from_secs(300))?;
/// // Indexes are kept per tenant: `docs` of `acme` is not `docs` of another tenant.
/// let tenant = TenantId::try_from("acme")?;
/// store.create_index(&tenant, "docs", 32, DistanceMetric::Cosine).await?;
/// let record = VectorRecord { id: "a".into(), vector: vec![0.5; 32], metadata: Default::default() };
/// store.upsert(&tenant, "docs", &[record]).await?;
/// let query = VectorQuery { vector: vec![0.5; 32], top_k: 5, filter: None };
/// let matches = store.query(&tenant, "docs", &query).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct VectorizeStore {
    client: CloudflareClient,
    mutation_wait: Option<Duration>,
    auto_metadata_indexes: bool,
    indexes: Arc<Mutex<HashMap<String, IndexInfo>>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct IndexConfig {
    dimensions: usize,
    metric: String,
}

#[derive(Debug, Deserialize)]
struct IndexResponse {
    config: IndexConfig,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MutationResponse {
    mutation_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct InfoResponse {
    #[serde(default)]
    processed_up_to_mutation: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetadataIndexList {
    #[serde(default)]
    metadata_indexes: Vec<MetadataIndexEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetadataIndexEntry {
    property_name: String,
    /// `None` for an index type this version does not know, so listing does not fail
    /// when Vectorize adds one.
    #[serde(deserialize_with = "known_index_type")]
    index_type: Option<MetadataIndexType>,
}

/// Parses a listed index type, mapping types this version does not know to `None`.
fn known_index_type<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<MetadataIndexType>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    Ok(serde_json::from_value(Value::String(raw)).ok())
}

#[derive(Debug, Deserialize)]
struct QueryResponse {
    #[serde(default)]
    matches: Vec<RawMatch>,
}

#[derive(Debug, Deserialize)]
struct RawMatch {
    id: String,
    score: f32,
    #[serde(default)]
    metadata: Option<Map<String, Value>>,
}

/// One line of the NDJSON upsert body.
#[derive(Debug, Serialize)]
struct NdjsonVector<'a> {
    id: &'a str,
    values: &'a [f32],
    #[serde(skip_serializing_if = "Map::is_empty")]
    metadata: &'a Map<String, Value>,
}

fn metric_name(metric: DistanceMetric) -> &'static str {
    match metric {
        DistanceMetric::Cosine => "cosine",
        DistanceMetric::Euclidean => "euclidean",
        DistanceMetric::DotProduct => "dot-product",
    }
}

fn parse_metric(name: &str) -> Result<DistanceMetric> {
    match name {
        "cosine" => Ok(DistanceMetric::Cosine),
        "euclidean" => Ok(DistanceMetric::Euclidean),
        "dot-product" => Ok(DistanceMetric::DotProduct),
        other => Err(Error::new(
            ErrorCode::Backend,
            format!("unknown Vectorize metric `{other}`"),
        )),
    }
}

/// Turns a Vectorize score into the trait's "higher is more similar" score.
pub(crate) fn trait_score(metric: DistanceMetric, raw: f32) -> f32 {
    match metric {
        // Cosine similarity and the dot product: higher is already more similar.
        DistanceMetric::Cosine | DistanceMetric::DotProduct => raw,
        // Euclidean: the L2 distance, 0 for identical vectors, larger is further.
        DistanceMetric::Euclidean => -raw,
    }
}

/// Vectorize reports a missing or duplicate index with an error rather than always with
/// HTTP 404 or 409. Cloudflare gives these failures a generic numeric code, so the error is
/// recognized by its machine-readable identifier (`vectorize.index.not_found`,
/// `vectorize.index.duplicate_name`), never by words in free text: an unrelated failure
/// whose message mentions "not found" keeps the error its HTTP status maps to.
fn vectorize_error(failure: ApiFailure) -> Error {
    let kinds = || failure.errors.iter().filter_map(|e| error_kind(&e.message));
    let code = if kinds().any(|kind| kind == ErrorKind::NotFound) {
        Some(ErrorCode::NotFound)
    } else if kinds().any(|kind| kind == ErrorKind::Duplicate) {
        Some(ErrorCode::Conflict)
    } else {
        None
    };
    match code {
        Some(code) => Error::new(code, format!("Vectorize: {}", failure.message())),
        None => failure.into_error(),
    }
}

/// Vectorize failures that map to their own [`ErrorCode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorKind {
    NotFound,
    Duplicate,
}

/// Reads a Vectorize error identifier such as `vectorize.index.not_found`: dot-separated
/// lower-case words under `vectorize.`, the last one naming the failure. The identifier is
/// the message's first word, so `vectorize.index.not_found: index foo` matches too.
fn error_kind(message: &str) -> Option<ErrorKind> {
    let word = message
        .split(|c: char| c.is_whitespace() || c == ':')
        .find(|word| !word.is_empty())?;
    let rest = word.strip_prefix("vectorize.")?;
    if !rest
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.'))
    {
        return None;
    }
    match rest.rsplit('.').next()? {
        "not_found" => Some(ErrorKind::NotFound),
        "duplicate_name" | "already_exists" => Some(ErrorKind::Duplicate),
        _ => None,
    }
}

fn unsupported(why: &str) -> Error {
    Error::unsupported(format!("Vectorize filters cannot express {why}"))
}

fn check_field(field: &str) -> Result<()> {
    if field.is_empty() || field.contains('.') || field.starts_with('$') {
        return Err(unsupported(&format!(
            "field `{field}` (empty, contains `.` or starts with `$`)"
        )));
    }
    Ok(())
}

fn check_value(value: &Value) -> Result<()> {
    match value {
        Value::String(s) if s.len() > MAX_FILTER_STRING_BYTES => Err(unsupported(
            "strings over 64 bytes (only their first 64 bytes are indexed)",
        )),
        Value::String(_) | Value::Number(_) | Value::Bool(_) => Ok(()),
        Value::Null | Value::Array(_) | Value::Object(_) => {
            Err(unsupported("null, array or object values"))
        }
    }
}

/// Translates a portable [`Filter`] to Vectorize's filter JSON, or fails with
/// `unsupported` when Vectorize cannot express it exactly.
pub(crate) fn translate_filter(filter: &Filter) -> Result<Map<String, Value>> {
    let mut out = Map::new();
    add_filter(filter, &mut out)?;
    Ok(out)
}

fn add_filter(filter: &Filter, out: &mut Map<String, Value>) -> Result<()> {
    let (field, condition) = match filter {
        Filter::Eq { field, value } => {
            check_value(value)?;
            (field, json!({ "$eq": value }))
        }
        Filter::In { field, values } => {
            if values.is_empty() {
                return Err(unsupported("an empty `in`"));
            }
            values.iter().try_for_each(check_value)?;
            (field, json!({ "$in": values }))
        }
        Filter::And { filters } => {
            return filters.iter().try_for_each(|f| add_filter(f, out));
        }
        Filter::Or { .. } => return Err(unsupported("`or`")),
        Filter::Not { .. } => return Err(unsupported("`not`")),
        _ => return Err(unsupported("this filter operator")),
    };
    check_field(field)?;
    if out.contains_key(field) {
        return Err(unsupported(&format!("two conditions on field `{field}`")));
    }
    out.insert(field.clone(), condition);
    Ok(())
}

fn check_dimensions(index: &str, expected: usize, vector: &[f32]) -> Result<()> {
    if vector.len() == expected {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "index `{index}` has {expected} dimensions, got a vector with {}",
            vector.len()
        )))
    }
}

impl VectorizeStore {
    /// A store over the Vectorize indexes of the client's account.
    pub fn new(client: CloudflareClient) -> Self {
        Self {
            client,
            mutation_wait: None,
            auto_metadata_indexes: true,
            indexes: Arc::default(),
        }
    }

    /// After every upsert or delete, waits up to `timeout` until Vectorize has applied the
    /// mutation, so that the next query sees it.
    ///
    /// Fails with `invalid_input` when `timeout` is zero: the write would then report
    /// `timeout` for a mutation Vectorize accepted.
    ///
    /// ```
    /// use std::time::Duration;
    /// use krusta_cloudflare::{CloudflareClient, VectorizeStore};
    /// use krusta_core::ErrorCode;
    ///
    /// let client = CloudflareClient::new("0123456789abcdef0123456789abcdef", "token")?;
    /// let store = VectorizeStore::new(client.clone()).with_mutation_wait(Duration::from_secs(60))?;
    /// let zero = VectorizeStore::new(client).with_mutation_wait(Duration::ZERO);
    /// assert_eq!(zero.unwrap_err().code(), ErrorCode::InvalidInput);
    /// # let _ = store;
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn with_mutation_wait(mut self, timeout: Duration) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::invalid_input("the mutation wait must not be zero"));
        }
        self.mutation_wait = Some(timeout);
        Ok(self)
    }

    /// Stops `upsert` from creating metadata indexes on its own.
    #[must_use]
    pub fn without_auto_metadata_indexes(mut self) -> Self {
        self.auto_metadata_indexes = false;
        self
    }

    fn cache(&self) -> Result<MutexGuard<'_, HashMap<String, IndexInfo>>> {
        self.indexes
            .lock()
            .map_err(|_| Error::internal("Vectorize cache lock poisoned"))
    }

    fn path(index: &str, rest: &str) -> String {
        let index = crate::client::path_segment(index);
        if rest.is_empty() {
            format!("vectorize/v2/indexes/{index}")
        } else {
            format!("vectorize/v2/indexes/{index}/{rest}")
        }
    }

    async fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<T> {
        let mut request = self.client.account_request(method, path);
        if let Some(body) = body {
            request = request.json(&body);
        }
        self.client.send_with(request, vectorize_error).await
    }

    /// Reads an index's settings from Vectorize (`not_found` if it does not exist).
    async fn fetch_index(&self, index: &str) -> Result<IndexInfo> {
        let response: IndexResponse = self.call(Method::GET, &Self::path(index, ""), None).await?;
        Ok(IndexInfo {
            dimensions: response.config.dimensions,
            metric: parse_metric(&response.config.metric)?,
            metadata_indexes: None,
        })
    }

    /// The index's settings, from the cache or from Vectorize.
    async fn index_info(&self, index: &str) -> Result<IndexInfo> {
        if let Some(info) = self.cache()?.get(index) {
            return Ok(info.clone());
        }
        let info = self.fetch_index(index).await?;
        self.cache()?.insert(index.to_owned(), info.clone());
        Ok(info)
    }

    /// Waits until Vectorize has processed `mutation_id` on `index`, polling the index
    /// `info` endpoint. Fails with `timeout` after `timeout`.
    ///
    /// Vectorize only reports the *last* processed mutation, so if another writer's
    /// mutation is processed right after this one, this can wait until the timeout.
    pub(crate) async fn wait_for_mutation(
        &self,
        index: &str,
        mutation_id: &str,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let info: InfoResponse = self
                .call(Method::GET, &Self::path(index, "info"), None)
                .await?;
            if info.processed_up_to_mutation.as_deref() == Some(mutation_id) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::timeout(format!(
                    "Vectorize mutation `{mutation_id}` on `{index}` not processed in {timeout:?}"
                )));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn after_mutation(&self, index: &str, mutation: &MutationResponse) -> Result<()> {
        match self.mutation_wait {
            Some(timeout) => {
                self.wait_for_mutation(index, &mutation.mutation_id, timeout)
                    .await
            }
            None => Ok(()),
        }
    }

    /// Creates a metadata index on `property` of `tenant`'s index `index`, so filters can
    /// use it. Only vectors written afterwards are indexed.
    pub async fn create_metadata_index(
        &self,
        tenant: &TenantId,
        index: &str,
        property: &str,
        index_type: MetadataIndexType,
    ) -> Result<()> {
        let index = &vectorize_index(tenant, index)?;
        let mutation: MutationResponse = self
            .call(
                Method::POST,
                &Self::path(index, "metadata_index/create"),
                Some(json!({ "propertyName": property, "indexType": index_type })),
            )
            .await?;
        self.after_mutation(index, &mutation).await?;
        if let Some(info) = self.cache()?.get_mut(index)
            && let Some(known) = info.metadata_indexes.as_mut()
        {
            known.insert(property.to_owned(), Some(index_type));
        }
        Ok(())
    }

    /// Creates metadata indexes for new scalar fields of `records`, within the limit.
    async fn ensure_metadata_indexes(&self, index: &str, records: &[VectorRecord]) -> Result<()> {
        let cached = self.index_info(index).await?.metadata_indexes;
        let mut known = if let Some(known) = cached {
            known
        } else {
            let list: MetadataIndexList = self
                .call(Method::GET, &Self::path(index, "metadata_index/list"), None)
                .await?;
            list.metadata_indexes
                .into_iter()
                .map(|entry| (entry.property_name, entry.index_type))
                .collect()
        };
        let mut wanted: Vec<(String, MetadataIndexType)> = Vec::new();
        for (field, value) in records.iter().flat_map(|r| &r.metadata) {
            let Some(kind) = MetadataIndexType::of(value) else {
                continue;
            };
            let usable = !field.is_empty() && !field.contains('.') && !field.starts_with('$');
            if usable
                && !known.contains_key(field)
                && !wanted.iter().any(|(f, _)| f == field)
                && known.len() + wanted.len() < MAX_METADATA_INDEXES
            {
                wanted.push((field.clone(), kind));
            }
        }
        for (field, kind) in wanted {
            let mutation: MutationResponse = self
                .call(
                    Method::POST,
                    &Self::path(index, "metadata_index/create"),
                    Some(json!({ "propertyName": field, "indexType": kind })),
                )
                .await?;
            // Vectors only land in a metadata index created before them, so wait even
            // when the store does not wait for ordinary mutations.
            let timeout = self.mutation_wait.unwrap_or(Duration::from_secs(30));
            self.wait_for_mutation(index, &mutation.mutation_id, timeout)
                .await?;
            known.insert(field, Some(kind));
        }
        if let Some(info) = self.cache()?.get_mut(index) {
            info.metadata_indexes = Some(known);
        }
        Ok(())
    }
}

/// Builds the NDJSON body of an upsert.
fn ndjson(records: &[VectorRecord]) -> Result<String> {
    records.iter().try_fold(String::new(), |mut body, record| {
        let line = serde_json::to_string(&NdjsonVector {
            id: &record.id,
            values: &record.vector,
            metadata: &record.metadata,
        })
        .map_err(|err| {
            Error::internal(format!("cannot serialize vector: {err}")).with_source(err)
        })?;
        body.push_str(&line);
        body.push('\n');
        Ok(body)
    })
}

/// Converts Vectorize matches to trait matches, best first.
fn to_matches(metric: DistanceMetric, raw: Vec<RawMatch>) -> Vec<VectorMatch> {
    let mut matches: Vec<VectorMatch> = raw
        .into_iter()
        .map(|m| VectorMatch {
            id: m.id,
            score: trait_score(metric, m.score),
            metadata: m.metadata.unwrap_or_default(),
        })
        .collect();
    matches.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    matches
}

#[async_trait]
impl VectorStore for VectorizeStore {
    async fn create_index(
        &self,
        tenant: &TenantId,
        index: &str,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> Result<()> {
        if !DIMENSION_RANGE.contains(&dimensions) {
            return Err(Error::unsupported(format!(
                "Vectorize indexes have {} to {} dimensions, asked for {dimensions}",
                DIMENSION_RANGE.start(),
                DIMENSION_RANGE.end()
            )));
        }
        let name = vectorize_index(tenant, index)?;
        let compare = |info: IndexInfo| {
            if info.dimensions == dimensions && info.metric == metric {
                Ok(info)
            } else {
                Err(Error::conflict(format!(
                    "index `{index}` exists with {} dimensions and {:?}",
                    info.dimensions, info.metric
                )))
            }
        };
        let info = match self.fetch_index(&name).await {
            Ok(existing) => compare(existing)?,
            Err(err) if err.code() == ErrorCode::NotFound => {
                let body = json!({
                    "name": name,
                    "config": { "dimensions": dimensions, "metric": metric_name(metric) },
                });
                let created: Result<Value> = self
                    .call(Method::POST, "vectorize/v2/indexes", Some(body))
                    .await;
                match created {
                    Ok(_) => IndexInfo {
                        dimensions,
                        metric,
                        metadata_indexes: Some(HashMap::new()),
                    },
                    // Someone else created it in between: compare with theirs.
                    Err(err) if err.code() == ErrorCode::Conflict => {
                        compare(self.fetch_index(&name).await?)?
                    }
                    Err(err) => return Err(err),
                }
            }
            Err(err) => return Err(err),
        };
        self.cache()?.insert(name, info);
        Ok(())
    }

    async fn upsert(&self, tenant: &TenantId, index: &str, records: &[VectorRecord]) -> Result<()> {
        let name = vectorize_index(tenant, index)?;
        let info = self.index_info(&name).await?;
        for record in records {
            check_dimensions(index, info.dimensions, &record.vector)?;
            if record.id.is_empty() || record.id.len() > MAX_ID_BYTES {
                return Err(Error::invalid_input(format!(
                    "Vectorize ids have 1 to {MAX_ID_BYTES} bytes, got `{}`",
                    record.id
                )));
            }
        }
        if records.is_empty() {
            return Ok(());
        }
        if self.auto_metadata_indexes {
            self.ensure_metadata_indexes(&name, records).await?;
        }
        for chunk in records.chunks(UPSERT_CHUNK) {
            let request = self
                .client
                .account_request(Method::POST, &Self::path(&name, "upsert"))
                .header(CONTENT_TYPE, "application/x-ndjson")
                .body(ndjson(chunk)?);
            let mutation: MutationResponse =
                self.client.send_with(request, vectorize_error).await?;
            self.after_mutation(&name, &mutation).await?;
        }
        Ok(())
    }

    async fn query(
        &self,
        tenant: &TenantId,
        index: &str,
        query: &VectorQuery,
    ) -> Result<Vec<VectorMatch>> {
        let name = vectorize_index(tenant, index)?;
        let info = self.index_info(&name).await?;
        check_dimensions(index, info.dimensions, &query.vector)?;
        if query.top_k > MAX_TOP_K {
            return Err(Error::unsupported(format!(
                "Vectorize returns at most {MAX_TOP_K} matches with metadata, asked for {}",
                query.top_k
            )));
        }
        let filter = query.filter.as_ref().map(translate_filter).transpose()?;
        if query.top_k == 0 {
            return Ok(Vec::new());
        }
        let mut body = json!({
            "vector": query.vector,
            "topK": query.top_k,
            "returnValues": false,
            "returnMetadata": "all",
        });
        if let (Some(filter), Some(object)) = (filter, body.as_object_mut()) {
            object.insert("filter".to_owned(), Value::Object(filter));
        }
        let response: QueryResponse = self
            .call(Method::POST, &Self::path(&name, "query"), Some(body))
            .await?;
        let mut matches = to_matches(info.metric, response.matches);
        matches.truncate(query.top_k as usize);
        Ok(matches)
    }

    async fn delete(&self, tenant: &TenantId, index: &str, ids: &[String]) -> Result<()> {
        let name = vectorize_index(tenant, index)?;
        self.index_info(&name).await?;
        if ids.is_empty() {
            return Ok(());
        }
        let mutation: MutationResponse = self
            .call(
                Method::POST,
                &Self::path(&name, "delete_by_ids"),
                Some(json!({ "ids": ids })),
            )
            .await?;
        self.after_mutation(&name, &mutation).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    /// A store whose client points at a closed port: any request would fail with a
    /// transport error, so an `unsupported` answer proves no request was sent.
    fn offline_store() -> VectorizeStore {
        let client = CloudflareClient::new("0123456789abcdef0123456789abcdef", "token")
            .unwrap()
            .with_api_base("http://127.0.0.1:9");
        VectorizeStore::new(client)
    }

    #[test]
    fn a_zero_mutation_wait_is_invalid_input() {
        let err = offline_store()
            .with_mutation_wait(Duration::ZERO)
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let store = offline_store()
            .with_mutation_wait(Duration::from_millis(1))
            .unwrap();
        assert_eq!(store.mutation_wait, Some(Duration::from_millis(1)));
    }

    #[tokio::test]
    async fn dimensions_outside_the_vectorize_range_are_unsupported() {
        let store = offline_store();
        for dimensions in [0, 3, 31, 1537] {
            let err = store
                .create_index(
                    &TenantId::local(),
                    "docs",
                    dimensions,
                    DistanceMetric::Cosine,
                )
                .await
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unsupported, "{dimensions}");
        }
        // In range: the request is sent and fails on the closed port instead.
        let err = store
            .create_index(&TenantId::local(), "docs", 32, DistanceMetric::Cosine)
            .await
            .unwrap_err();
        assert_ne!(err.code(), ErrorCode::Unsupported);
    }

    #[test]
    fn each_tenant_has_its_own_vectorize_index() {
        let acme = TenantId::try_from("acme").unwrap();
        let other = TenantId::try_from("Acme").unwrap();
        assert_eq!(vectorize_index(&TenantId::local(), "docs").unwrap(), "docs");
        let theirs = vectorize_index(&acme, "docs").unwrap();
        assert_eq!(theirs, "docs__t822b33ad87c148a0a20a5ba7");
        assert_ne!(vectorize_index(&other, "docs").unwrap(), theirs);
        for tenant in [TenantId::local(), acme] {
            let err = vectorize_index(&tenant, &theirs).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput);
        }
        // Only the exact shape is reserved.
        assert!(!is_tenant_index("docs__t822b33ad87c148a0a20a5ba"));
        assert!(!is_tenant_index("docs__x822b33ad87c148a0a20a5ba7"));
        // Another spelling of a tenant index is no way around it: upper case, as any name
        // outside Vectorize's pattern, fails before any request.
        for tenant in [TenantId::local(), TenantId::try_from("acme").unwrap()] {
            for name in [
                "docs__t822B33ad87c148a0a20a5ba7",
                "DOCS__t822b33ad87c148a0a20a5ba7",
            ] {
                let err = vectorize_index(&tenant, name).unwrap_err();
                assert_eq!(err.code(), ErrorCode::InvalidInput, "{name}");
            }
        }
    }

    #[test]
    fn index_names_follow_the_vectorize_pattern() {
        for name in ["docs", "kt-idem-123-0", "my_index-2", "a1"] {
            assert!(is_valid_index_name(name), "{name}");
        }
        for name in [
            "", "d", "Docs", "docS", "1docs", "-docs", "_docs", "docs-", "docs_", "do cs", "dócs",
        ] {
            assert!(!is_valid_index_name(name), "{name}");
            let err = vectorize_index(&TenantId::local(), name).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{name}");
        }
    }

    fn eq(field: &str, value: Value) -> Filter {
        Filter::Eq {
            field: field.into(),
            value,
        }
    }

    #[test]
    fn translates_eq_in_and() {
        let filter = Filter::And {
            filters: vec![
                eq("tier", json!(1)),
                Filter::In {
                    field: "lang".into(),
                    values: vec![json!("en"), json!("es")],
                },
                Filter::And {
                    filters: vec![eq("ok", json!(true))],
                },
            ],
        };
        assert_eq!(
            Value::Object(translate_filter(&filter).unwrap()),
            json!({
                "tier": { "$eq": 1 },
                "lang": { "$in": ["en", "es"] },
                "ok": { "$eq": true },
            })
        );
        assert_eq!(
            Value::Object(translate_filter(&Filter::And { filters: vec![] }).unwrap()),
            json!({})
        );
    }

    #[test]
    fn refuses_what_vectorize_cannot_express() {
        let cases = [
            Filter::Or {
                filters: vec![eq("a", json!(1)), eq("b", json!(2))],
            },
            Filter::Not {
                filter: Box::new(eq("a", json!(1))),
            },
            Filter::And {
                filters: vec![eq("a", json!(1)), eq("a", json!(2))],
            },
            eq("a.b", json!(1)),
            eq("$a", json!(1)),
            eq("a", json!(null)),
            eq("a", json!([1])),
            eq("a", json!({ "x": 1 })),
            eq("a", json!("x".repeat(65))),
            Filter::In {
                field: "a".into(),
                values: vec![],
            },
            Filter::In {
                field: "a".into(),
                values: vec![json!(1), json!({})],
            },
        ];
        for filter in cases {
            let err = translate_filter(&filter).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unsupported, "{filter:?}");
        }
    }

    #[test]
    fn scores_are_higher_for_more_similar() {
        assert!((trait_score(DistanceMetric::Cosine, 0.9) - 0.9).abs() < f32::EPSILON);
        // Euclidean: distance 0.5 is closer than 2.0.
        assert!(
            trait_score(DistanceMetric::Euclidean, 0.5)
                > trait_score(DistanceMetric::Euclidean, 2.0)
        );
        // Dot product: Vectorize sends the plain dot product (8 for [2, 2] · [2, 2]), kept.
        assert!((trait_score(DistanceMetric::DotProduct, 8.0) - 8.0).abs() < f32::EPSILON);
        assert!(
            trait_score(DistanceMetric::DotProduct, 8.0)
                > trait_score(DistanceMetric::DotProduct, -4.0)
        );
    }

    #[test]
    fn query_response_maps_to_matches() {
        // Shape of `result` from POST .../query (Cloudflare API reference).
        let fixture = json!({
            "count": 2,
            "matches": [
                { "id": "far", "score": 3.0, "metadata": { "lang": "en" } },
                { "id": "near", "score": 0.0, "namespace": null }
            ]
        });
        let response: QueryResponse = serde_json::from_value(fixture).unwrap();
        let matches = to_matches(DistanceMetric::Euclidean, response.matches);
        let ids: Vec<_> = matches.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["near", "far"]);
        assert!(matches[0].score.abs() < f32::EPSILON);
        assert!((matches[1].score + 3.0).abs() < f32::EPSILON);
        assert_eq!(matches[1].metadata.get("lang"), Some(&json!("en")));
    }

    #[test]
    fn index_info_and_mutation_fixtures_parse() {
        let index: IndexResponse = serde_json::from_value(json!({
            "name": "docs", "description": "", "created_on": "2024-01-01T00:00:00Z",
            "modified_on": "2024-01-01T00:00:00Z",
            "config": { "dimensions": 768, "metric": "dot-product" }
        }))
        .unwrap();
        assert_eq!(index.config.dimensions, 768);
        assert_eq!(
            parse_metric(&index.config.metric).unwrap(),
            DistanceMetric::DotProduct
        );

        let info: InfoResponse = serde_json::from_value(json!({
            "dimensions": 768, "vectorCount": 10,
            "processedUpToDatetime": "2024-01-01T00:00:00Z",
            "processedUpToMutation": "182bd5e5-6e1a-4fe4-a799-aa6d9a6ab26e"
        }))
        .unwrap();
        assert_eq!(
            info.processed_up_to_mutation.as_deref(),
            Some("182bd5e5-6e1a-4fe4-a799-aa6d9a6ab26e")
        );
        let mutation: MutationResponse =
            serde_json::from_value(json!({ "mutationId": "m-1" })).unwrap();
        assert_eq!(mutation.mutation_id, "m-1");
        let list: MetadataIndexList = serde_json::from_value(json!({
            "metadataIndexes": [{ "propertyName": "lang", "indexType": "string" }]
        }))
        .unwrap();
        assert_eq!(
            list.metadata_indexes[0].index_type,
            Some(MetadataIndexType::String)
        );
    }

    #[test]
    fn unknown_metadata_index_types_still_list() {
        let list: MetadataIndexList = serde_json::from_value(json!({
            "metadataIndexes": [
                { "propertyName": "lang", "indexType": "string" },
                { "propertyName": "when", "indexType": "datetime" }
            ]
        }))
        .unwrap();
        let types: Vec<_> = list
            .metadata_indexes
            .iter()
            .map(|entry| (entry.property_name.as_str(), entry.index_type))
            .collect();
        assert_eq!(
            types,
            [("lang", Some(MetadataIndexType::String)), ("when", None)]
        );
    }

    #[test]
    fn ndjson_has_one_vector_per_line() {
        let mut metadata = Map::new();
        metadata.insert("lang".into(), json!("pt"));
        let records = [
            VectorRecord {
                id: "a".into(),
                vector: vec![1.0, 0.5],
                metadata,
            },
            VectorRecord {
                id: "b".into(),
                vector: vec![0.0, 1.0],
                metadata: Map::new(),
            },
        ];
        let body = ndjson(&records).unwrap();
        let lines: Vec<Value> = body
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            lines,
            [
                json!({ "id": "a", "values": [1.0, 0.5], "metadata": { "lang": "pt" } }),
                json!({ "id": "b", "values": [0.0, 1.0] }),
            ]
        );
    }

    #[test]
    fn missing_index_errors_become_not_found() {
        let failure = |status: u16, message: &str| ApiFailure {
            status: StatusCode::from_u16(status).unwrap(),
            errors: vec![crate::client::ApiError {
                code: 3000,
                message: message.into(),
            }],
        };
        let err = vectorize_error(failure(400, "vectorize.index.not_found"));
        assert_eq!(err.code(), ErrorCode::NotFound);
        let err = vectorize_error(failure(409, "vectorize.index.duplicate_name"));
        assert_eq!(err.code(), ErrorCode::Conflict);
        let err = vectorize_error(failure(400, "vectorize.index.not_found: index `docs`"));
        assert_eq!(err.code(), ErrorCode::NotFound);
        assert_eq!(
            vectorize_error(failure(403, "nope")).code(),
            ErrorCode::Unauthorized
        );
    }

    #[test]
    fn free_text_mentioning_not_found_keeps_the_status_mapping() {
        let failure = |status: u16, message: &str| ApiFailure {
            status: StatusCode::from_u16(status).unwrap(),
            errors: vec![crate::client::ApiError {
                code: 3000,
                message: message.into(),
            }],
        };
        for (status, message, code) in [
            (
                500,
                "metadata field not found in storage",
                ErrorCode::Backend,
            ),
            (
                400,
                "duplicate vector ids in request",
                ErrorCode::InvalidInput,
            ),
            (503, "upstream does not exist", ErrorCode::Backend),
            (
                400,
                "vectorize.Index.Not_Found extra words",
                ErrorCode::InvalidInput,
            ),
        ] {
            assert_eq!(
                vectorize_error(failure(status, message)).code(),
                code,
                "{message}"
            );
        }
        assert_eq!(
            vectorize_error(failure(404, "anything")).code(),
            ErrorCode::NotFound
        );
    }
}
