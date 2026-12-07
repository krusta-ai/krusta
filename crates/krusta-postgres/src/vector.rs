use std::collections::HashMap;
use std::fmt::Write as _;

use async_trait::async_trait;
use krusta_core::connector::{
    DistanceMetric, Filter, VectorMatch, VectorQuery, VectorRecord, VectorStore,
};
use krusta_core::id::TenantId;
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Map, Value};
use tokio_postgres::types::{Json, ToSql};

use crate::{Param, PgPool, db_error, execute, get, pool_error, query_opt};

/// Largest dimension pgvector stores in a `vector` column.
const MAX_DIMENSIONS: usize = 16_000;

/// A [`VectorStore`] on Postgres with [pgvector](https://github.com/pgvector/pgvector).
///
/// All indexes share one table (`krusta_vectors`), keyed by tenant and index name, plus a
/// registry table (`krusta_vector_indexes`) with each index's dimensions and metric, keyed
/// by tenant and name (RFC 0011): the same name in two tenants is two indexes. Index names are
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
        let store = Self::from_pool(crate::connect_pool(url).await?);
        store.migrate().await?;
        Ok(store)
    }

    /// Uses an existing pool. Does not touch the schema: call [`migrate`](Self::migrate).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Creates the pgvector extension and applies the pending schema migrations, recording
    /// the schema version. Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, crate::Component::Vector).await
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Reads an index's settings; unknown indexes are `not_found`.
    async fn settings(&self, tenant: &TenantId, index: &str) -> Result<(usize, DistanceMetric)> {
        let row = query_opt(
            &self.pool,
            "SELECT dimensions, metric FROM krusta_vector_indexes \
             WHERE tenant_id = $1::TEXT AND name = $2::TEXT",
            &[&tenant.as_str(), &index],
        )
        .await?
        .ok_or_else(|| Error::not_found("index", index))?;
        let dimensions: i32 = get(&row, 0)?;
        let metric: String = get(&row, 1)?;
        let dimensions = usize::try_from(dimensions).map_err(|err| {
            Error::new(
                ErrorCode::Backend,
                format!("index `{index}` has negative dimensions"),
            )
            .with_source(err)
        })?;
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
        other => Err(Error::new(
            ErrorCode::Backend,
            format!("unknown metric `{other}` in registry"),
        )),
    }
}

/// SQL score of `embedding` against the query vector `$1` (a pgvector text literal): higher is more similar, with the
/// values the [`VectorStore`] contract asks for. pgvector's operators return distances
/// (`<=>` cosine distance, `<#>` negated inner product, `<->` Euclidean distance).
const fn score_sql(metric: DistanceMetric) -> &'static str {
    match metric {
        // A zero vector has no direction: pgvector returns NaN, which would sort first.
        // Score it 0 like `MemoryVectorStore` (Postgres treats NaN as equal to NaN).
        DistanceMetric::Cosine => {
            "COALESCE(NULLIF(1 - (embedding <=> $1::TEXT::vector), 'NaN'), 0)"
        }
        DistanceMetric::DotProduct => "-(embedding <#> $1::TEXT::vector)",
        DistanceMetric::Euclidean => "-(embedding <-> $1::TEXT::vector)",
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
    let items: Vec<String> = vector.iter().map(f32::to_string).collect();
    Ok(format!("[{}]", items.join(",")))
}

/// Builds the SQL of a query: text with `$n` placeholders and the bound arguments.
#[derive(Default)]
struct SqlBuilder {
    sql: String,
    args: Vec<Box<dyn ToSql + Send + Sync>>,
}

impl SqlBuilder {
    /// Binds a value and returns its placeholder.
    fn bind(&mut self, value: impl ToSql + Send + Sync + 'static) -> String {
        self.args.push(Box::new(value));
        format!("${}", self.args.len())
    }

    /// The bound arguments, in placeholder order.
    fn params(&self) -> Vec<Param<'_>> {
        self.args
            .iter()
            .map(|arg| -> Param<'_> { arg.as_ref() })
            .collect()
    }

    /// Appends the SQL condition of `filter`. Conditions are always `true` or `false`,
    /// never `NULL`, so `Not` of a missing field matches (as in `MemoryVectorStore`).
    fn filter(&mut self, filter: &Filter) -> Result<()> {
        match filter {
            Filter::Eq { field, value } => {
                let field = self.bind(field.clone());
                let value = self.bind(Json(value.clone()));
                let _ = write!(
                    self.sql,
                    "((metadata -> {field}::TEXT) IS NOT DISTINCT FROM {value}::jsonb)"
                );
            }
            Filter::In { field, values } => {
                let field = self.bind(field.clone());
                let values = self.bind(values.iter().cloned().map(Json).collect::<Vec<_>>());
                let _ = write!(
                    self.sql,
                    "COALESCE((metadata -> {field}::TEXT) = ANY({values}::jsonb[]), FALSE)"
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
        tenant: &TenantId,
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
            .map_err(|err| Error::invalid_input("dimensions out of range").with_source(err))?;
        // Insert, or read back the existing settings. `DO UPDATE` with a no-op change makes
        // `RETURNING` produce the row in both cases, atomically.
        let row = query_opt(
            &self.pool,
            "INSERT INTO krusta_vector_indexes (tenant_id, name, dimensions, metric) \
             VALUES ($4::TEXT, $1::TEXT, $2::INTEGER, $3::TEXT) \
             ON CONFLICT (tenant_id, name) DO UPDATE SET name = EXCLUDED.name \
             RETURNING dimensions, metric",
            &[&index, &dims, &metric_name(metric), &tenant.as_str()],
        )
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Backend,
                "upsert of the index registry returned no row",
            )
        })?;
        let existing_dims: i32 = get(&row, 0)?;
        let existing_metric: String = get(&row, 1)?;
        if existing_dims == dims && existing_metric == metric_name(metric) {
            Ok(())
        } else {
            Err(Error::conflict(format!(
                "index `{index}` exists with other settings"
            )))
        }
    }

    async fn upsert(&self, tenant: &TenantId, index: &str, records: &[VectorRecord]) -> Result<()> {
        let (dimensions, _) = self.settings(tenant, index).await?;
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
        execute(
            &self.pool,
            "INSERT INTO krusta_vectors (tenant_id, index_name, id, embedding, metadata) \
             SELECT $5::TEXT, $1::TEXT, id, embedding::vector, metadata \
             FROM UNNEST($2::TEXT[], $3::TEXT[], $4::JSONB[]) AS t(id, embedding, metadata) \
             ON CONFLICT (tenant_id, index_name, id) DO UPDATE \
             SET embedding = EXCLUDED.embedding, metadata = EXCLUDED.metadata",
            &[&index, &ids, &vectors, &metadata, &tenant.as_str()],
        )
        .await?;
        Ok(())
    }

    async fn query(
        &self,
        tenant: &TenantId,
        index: &str,
        query: &VectorQuery,
    ) -> Result<Vec<VectorMatch>> {
        let (dimensions, metric) = self.settings(tenant, index).await?;
        let mut sql = SqlBuilder::default();
        sql.bind(encode_vector(index, dimensions, &query.vector)?);
        let tenant_param = sql.bind(tenant.as_str().to_owned());
        let index_param = sql.bind(index.to_owned());
        let limit_param = sql.bind(i64::from(query.top_k));
        let _ = write!(
            sql.sql,
            "SELECT id, ({score})::REAL AS score, metadata FROM krusta_vectors \
             WHERE tenant_id = {tenant_param}::TEXT AND index_name = {index_param}::TEXT AND ",
            score = score_sql(metric)
        );
        match &query.filter {
            Some(filter) => sql.filter(filter)?,
            None => sql.sql.push_str("TRUE"),
        }
        let _ = write!(
            sql.sql,
            " ORDER BY score DESC, id ASC LIMIT {limit_param}::BIGINT"
        );

        // Filters make many distinct statements, so this one is not cached per connection.
        let client = self.pool.get().await.map_err(pool_error)?;
        client
            .query(&sql.sql, &sql.params())
            .await
            .map_err(db_error)?
            .iter()
            .map(|row| {
                let Json(metadata): Json<Map<String, Value>> = get(row, 2)?;
                Ok(VectorMatch {
                    id: get(row, 0)?,
                    score: get(row, 1)?,
                    metadata,
                })
            })
            .collect()
    }

    async fn delete(&self, tenant: &TenantId, index: &str, ids: &[String]) -> Result<()> {
        self.settings(tenant, index).await?;
        execute(
            &self.pool,
            "DELETE FROM krusta_vectors \
             WHERE tenant_id = $3::TEXT AND index_name = $1::TEXT AND id = ANY($2::TEXT[])",
            &[&index, &ids, &tenant.as_str()],
        )
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vectors_encode_as_pgvector_literals() {
        assert_eq!(encode_vector("i", 0, &[]).unwrap(), "[]");
        assert_eq!(
            encode_vector("i", 3, &[1.0, -2.5, 0.1]).unwrap(),
            "[1,-2.5,0.1]"
        );
        assert!(encode_vector("i", 2, &[1.0]).is_err());
        assert!(encode_vector("i", 1, &[f32::NAN]).is_err());
    }
}
