//! [`RigModel`]: a Rig completion model behind Krusta's `ModelProvider`.

use krusta_core::connector::ModelInfo;
use rig_core::DynModel;
use rig_core::operation::Completion;

/// Any Rig completion model, used as a Krusta
/// [`ModelProvider`](krusta_core::connector::ModelProvider).
#[derive(Clone)]
pub struct RigModel {
    model: DynModel<Completion>,
    info: ModelInfo,
}

impl RigModel {
    /// Wraps a Rig model. `info` is what traces report (`gen_ai.provider.name`, model id).
    pub fn new(model: impl Into<DynModel<Completion>>, info: ModelInfo) -> Self {
        Self {
            model: model.into(),
            info,
        }
    }
}

impl std::fmt::Debug for RigModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RigModel")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

// The `ModelProvider` impl (generate + stream) lives here.
