use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::Result;

/// How similarity is measured. Fixed when the index is created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DistanceMetric {
    /// Cosine similarity (the usual choice for text embeddings).
    Cosine,
    /// Euclidean distance.
    Euclidean,
    /// Dot product.
    DotProduct,
}

/// A vector with its id and metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct VectorRecord {
    /// Unique id inside the index. Upserting the same id replaces the record.
    pub id: String,
    /// The embedding.
    pub vector: Vec<f32>,
    /// Data returned with matches and usable in [`Filter`]s.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

/// Metadata filter, translated by each backend to its native query language.
///
/// A small, portable subset on purpose: anything every backend can express.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Filter {
    /// `metadata[field] == value`.
    Eq {
        /// Metadata key.
        field: String,
        /// Expected value.
        value: Value,
    },
    /// `metadata[field]` is one of `values`.
    In {
        /// Metadata key.
        field: String,
        /// Accepted values.
        values: Vec<Value>,
    },
    /// All filters match.
    And {
        /// Sub-filters.
        filters: Vec<Filter>,
    },
    /// At least one filter matches.
    Or {
        /// Sub-filters.
        filters: Vec<Filter>,
    },
    /// The filter does not match.
    Not {
        /// Sub-filter.
        filter: Box<Filter>,
    },
}

/// A similarity search.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct VectorQuery {
    /// Query embedding.
    pub vector: Vec<f32>,
    /// Maximum number of matches.
    pub top_k: u32,
    /// Optional metadata filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Filter>,
}

/// One search result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct VectorMatch {
    /// Record id.
    pub id: String,
    /// Similarity score. Higher is more similar, whatever the metric.
    pub score: f32,
    /// Record metadata.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

/// Embeddings for semantic recall and RAG.
#[async_trait]
pub trait VectorStore: Send + Sync {
    /// Creates an index. Creating an existing index with the same settings succeeds;
    /// with different settings it fails with `conflict`.
    async fn create_index(
        &self,
        index: &str,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> Result<()>;
    /// Inserts or replaces records. Vectors must have the index's dimensions.
    async fn upsert(&self, index: &str, records: &[VectorRecord]) -> Result<()>;
    /// Returns the most similar records, best first.
    async fn query(&self, index: &str, query: &VectorQuery) -> Result<Vec<VectorMatch>>;
    /// Deletes records by id. Missing ids are ignored.
    async fn delete(&self, index: &str, ids: &[String]) -> Result<()>;
}
