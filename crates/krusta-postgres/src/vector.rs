use std::collections::HashMap;
use std::fmt::Write as _;

use async_trait::async_trait;
use krusta_core::connector::{
    DistanceMetric, Filter, VectorMatch, VectorQuery, VectorRecord, VectorStore,
};
use krusta_core::{Error, Result};
use serde_json::{Map, Value};
use sqlx::postgres::PgArguments;
use sqlx::types::Json;
use sqlx::{Arguments, PgPool};

use crate::{backend, schema};

/// Largest dimension pgvector stores in a `vector` column.
const MAX_DIMENSIONS: usize = 16_000;

/// A [`VectorStore`] on Postgres with [pgvector](https://github.com/pgvector/pgvector).
///
/// All indexes share one table (`krusta_vectors`), keyed by index name, plus a registry
/// table (`krusta_vector_indexes`) with each index's dimensions and metric. Index names are
/// always bound parameters, never part of the SQL text, so any string is a valid name.
///
/// Search is exact (a scan of the index's rows, ordered by score). Filters become SQL over
/// the `metadata` JSONB column, with every field and value bound as a parameter. JSON
/// equality follows Postgres `jsonb` equality, which compares numbers by value (`1` equals
/// `1.0`).
///
/// See the [crate docs](crate) for constructors and migrations.
#[derive(Debug, Clone)]
pub struct PostgresVectorStore {
    pool: PgPool,
}

impl PostgresVectorStore {
    /// Connects to `url` and runs [`migrate`](Self::migrate).
    pub async fn connect(url: &str) -> Result<Self> {
        let store = Self::from_pool(crate::connect(url).await?);
        store.migrate().await?;
        Ok(store)
    }

    /// Uses an existing pool. Does not touch the schema: call [`migrate`](Self::migrate).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Creates the pgvector extension and the tables if they do not exist. Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, schema::VECTOR).await
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Reads an index's settings; unknown indexes are `not_found`.
    async fn settings(&self, index: &str) -> Result<(usize, DistanceMetric)> {
        let row: Option<(i32, String)> =
            sqlx::query_as("SELECT dimensions, metric FROM krusta_vector_indexes WHERE name = $1")
                .bind(index)
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        let (dimensions, metric) = row.ok_or_else(|| Error::not_found("index", index))?;
        let dimensions = usize::try_from(dimensions)
            .map_err(|_| Error::backend(format!("index `{index}` has negative dimensions")))?;
        Ok((dimensions, parse_metric(&metric)?))
    }
}

const fn metric_name(metric: DistanceMetric) -> &'static str {
    match metric {
        DistanceMetric::Cosine => "cosine",
        DistanceMetric::Euclidean => "euclidean",
        DistanceMetric::DotProduct => "dot_product",
    }
}

fn parse_metric(name: &str) -> Result<DistanceMetric> {
    match name {
        "cosine" => Ok(DistanceMetric::Cosine),
        "euclidean" => Ok(DistanceMetric::Euclidean),
        "dot_product" => Ok(DistanceMetric::DotProduct),
        other => Err(Error::backend(format!(
            "unknown metric `{other}` in registry"
        ))),
    }
}

/// SQL score of `embedding` against the query vector `$1`: higher is more similar, with the
/// values the [`VectorStore`] contract asks for. pgvector's operators return distances
/// (`<=>` cosine distance, `<#>` negated inner product, `<->` Euclidean distance).
const fn score_sql(metric: DistanceMetric) -> &'static str {
    match metric {
        // A zero vector has no direction: pgvector returns NaN, which would sort first.
        // Score it 0 like `MemoryVectorStore` (Postgres treats NaN as equal to NaN).
        DistanceMetric::Cosine => "COALESCE(NULLIF(1 - (embedding <=> $1::vector), 'NaN'), 0)",
        DistanceMetric::DotProduct => "-(embedding <#> $1::vector)",
        DistanceMetric::Euclidean => "-(embedding <-> $1::vector)",
    }
}

/// Checks a vector's length and values and encodes it as a pgvector text literal
/// (`[1,2.5,3]`). `f32`'s `Display` prints the shortest string that reads back to the same
/// value, so the encoding is exact.
fn encode_vector(index: &str, expected: usize, vector: &[f32]) -> Result<String> {
    if vector.len() != expected {
        return Err(Error::invalid_input(format!(
            "index `{index}` has {expected} dimensions, got a vector with {}",
            vector.len()
        )));
    }
    if vector.iter().any(|x| !x.is_finite()) {
        return Err(Error::invalid_input(
            "vectors must not contain NaN or infinity",
        ));
    }
    let mut text = String::with_capacity(vector.len() * 8 + 2);
    text.push('[');
    for (i, x) in vector.iter().enumerate() {
        if i > 0 {
            text.push(',');
        }
        // Writing to a `String` cannot fail.
        let _ = write!(text, "{x}");
    }
    text.push(']');
    Ok(text)
}

/// Builds the SQL of a query: text with `$n` placeholders and the bound arguments.
struct SqlBuilder {
    sql: String,
    args: PgArguments,
    next: usize,
}

impl SqlBuilder {
    /// Binds a value and returns its placeholder.
    fn bind<T>(&mut self, value: T) -> Result<String>
    where
        T: for<'q> sqlx::Encode<'q, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send,
    {
        self.args
            .add(value)
            .map_err(|err| Error::invalid_input(format!("cannot bind filter value: {err}")))?;
        self.next += 1;
        Ok(format!("${}", self.next))
    }

    /// Appends the SQL condition of `filter`. Conditions are always `true` or `false`,
    /// never `NULL`, so `Not` of a missing field matches (as in `MemoryVectorStore`).
    fn filter(&mut self, filter: &Filter) -> Result<()> {
        match filter {
            Filter::Eq { field, value } => {
                let field = self.bind(field.clone())?;
                let value = self.bind(Json(value.clone()))?;
                let _ = write!(
                    self.sql,
                    "((metadata -> {field}) IS NOT DISTINCT FROM {value}::jsonb)"
                );
            }
            Filter::In { field, values } => {
                let field = self.bind(field.clone())?;
                let values = self.bind(values.iter().cloned().map(Json).collect::<Vec<_>>())?;
                let _ = write!(
                    self.sql,
                    "COALESCE((metadata -> {field}) = ANY({values}::jsonb[]), FALSE)"
                );
            }
            Filter::And { filters } => self.join(filters, " AND ", "TRUE")?,
            Filter::Or { filters } => self.join(filters, " OR ", "FALSE")?,
            Filter::Not { filter } => {
                self.sql.push_str("(NOT ");
                self.filter(filter)?;
                self.sql.push(')');
            }
            other => {
                return Err(Error::unsupported(format!(
                    "filter {other:?} is not supported by PostgresVectorStore"
                )));
            }
        }
        Ok(())
    }

    fn join(&mut self, filters: &[Filter], separator: &str, empty: &str) -> Result<()> {
        if filters.is_empty() {
            self.sql.push_str(empty);
            return Ok(());
        }
        self.sql.push('(');
        for (i, filter) in filters.iter().enumerate() {
            if i > 0 {
                self.sql.push_str(separator);
            }
            self.filter(filter)?;
        }
        self.sql.push(')');
        Ok(())
    }
}

#[async_trait]
impl VectorStore for PostgresVectorStore {
    async fn create_index(
        &self,
        index: &str,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> Result<()> {
        if dimensions == 0 || dimensions > MAX_DIMENSIONS {
            return Err(Error::invalid_input(format!(
                "dimensions must be between 1 and {MAX_DIMENSIONS}, got {dimensions}"
            )));
        }
        let dims = i32::try_from(dimensions)
            .map_err(|_| Error::invalid_input("dimensions out of range"))?;
        // Insert, or read back the existing settings. `DO UPDATE` with a no-op change makes
        // `RETURNING` produce the row in both cases, atomically.
        let (existing_dims, existing_metric): (i32, String) = sqlx::query_as(
            "INSERT INTO krusta_vector_indexes (name, dimensions, metric) VALUES ($1, $2, $3) \
             ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name \
             RETURNING dimensions, metric",
        )
        .bind(index)
        .bind(dims)
        .bind(metric_name(metric))
        .fetch_one(&self.pool)
        .await
        .map_err(backend)?;
        if existing_dims == dims && existing_metric == metric_name(metric) {
            Ok(())
        } else {
            Err(Error::conflict(format!(
                "index `{index}` exists with other settings"
            )))
        }
    }

    async fn upsert(&self, index: &str, records: &[VectorRecord]) -> Result<()> {
        let (dimensions, _) = self.settings(index).await?;
        // Validate everything before writing anything. A later record with the same id
        // wins, as with repeated single upserts.
        let encoded = records
            .iter()
            .map(|record| encode_vector(index, dimensions, &record.vector))
            .collect::<Result<Vec<_>>>()?;
        let latest: HashMap<&str, usize> = records
            .iter()
            .enumerate()
            .map(|(i, record)| (record.id.as_str(), i))
            .collect();
        let mut positions: Vec<usize> = latest.into_values().collect();
        positions.sort_unstable();
        let mut ids = Vec::with_capacity(positions.len());
        let mut vectors = Vec::with_capacity(positions.len());
        let mut metadata = Vec::with_capacity(positions.len());
        for i in positions {
            if let (Some(record), Some(vector)) = (records.get(i), encoded.get(i)) {
                ids.push(record.id.as_str());
                vectors.push(vector.as_str());
                metadata.push(Json(&record.metadata));
            }
        }
        if ids.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO krusta_vectors (index_name, id, embedding, metadata) \
             SELECT $1, id, embedding::vector, metadata \
             FROM UNNEST($2::TEXT[], $3::TEXT[], $4::JSONB[]) AS t(id, embedding, metadata) \
             ON CONFLICT (index_name, id) DO UPDATE \
             SET embedding = EXCLUDED.embedding, metadata = EXCLUDED.metadata",
        )
        .bind(index)
        .bind(ids)
        .bind(vectors)
        .bind(metadata)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn query(&self, index: &str, query: &VectorQuery) -> Result<Vec<VectorMatch>> {
        let (dimensions, metric) = self.settings(index).await?;
        let mut sql = SqlBuilder {
            sql: String::new(),
            args: PgArguments::default(),
            next: 0,
        };
        sql.bind(encode_vector(index, dimensions, &query.vector)?)?;
        let index_param = sql.bind(index.to_owned())?;
        let limit_param = sql.bind(i64::from(query.top_k))?;
        let _ = write!(
            sql.sql,
            "SELECT id, ({score})::REAL AS score, metadata FROM krusta_vectors \
             WHERE index_name = {index_param} AND ",
            score = score_sql(metric)
        );
        match &query.filter {
            Some(filter) => sql.filter(filter)?,
            None => sql.sql.push_str("TRUE"),
        }
        let _ = write!(sql.sql, " ORDER BY score DESC, id ASC LIMIT {limit_param}");

        let rows: Vec<(String, f32, Json<Map<String, Value>>)> =
            sqlx::query_as_with(&sql.sql, sql.args)
                .fetch_all(&self.pool)
                .await
                .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|(id, score, Json(metadata))| VectorMatch {
                id,
                score,
                metadata,
            })
            .collect())
    }

    async fn delete(&self, index: &str, ids: &[String]) -> Result<()> {
        self.settings(index).await?;
        sqlx::query("DELETE FROM krusta_vectors WHERE index_name = $1 AND id = ANY($2)")
            .bind(index)
            .bind(ids)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }
}
