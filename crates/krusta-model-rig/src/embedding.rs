//! [`RigEmbedding`]: a Rig embedding model behind Krusta's `EmbeddingModel`.

use krusta_core::connector::ModelInfo;
use rig_core::DynModel;
use rig_core::operation::Embedding;

/// Any Rig embedding model, used as a Krusta
/// [`EmbeddingModel`](krusta_core::connector::EmbeddingModel).
#[derive(Clone)]
pub struct RigEmbedding {
    model: DynModel<Embedding>,
    info: ModelInfo,
    dimensions: usize,
}

impl RigEmbedding {
    /// Wraps a Rig embedding model that returns vectors of length `dimensions`.
    pub fn new(model: impl Into<DynModel<Embedding>>, info: ModelInfo, dimensions: usize) -> Self {
        Self {
            model: model.into(),
            info,
            dimensions,
        }
    }
}

impl std::fmt::Debug for RigEmbedding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RigEmbedding")
            .field("info", &self.info)
            .field("dimensions", &self.dimensions)
            .finish_non_exhaustive()
    }
}

// The `EmbeddingModel` impl lives here.
