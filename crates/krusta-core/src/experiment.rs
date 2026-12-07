//! Experiments: one run of a target over a dataset version, scored item by item
//! (RFC 0017, "Experiments").
//!
//! This module starts with the types that the tool loop and the stored [`Run`] need:
//! [`ExperimentRef`] names the item a run belongs to, and [`ItemFailure`] says why an
//! item failed. The experiment record, its store and its runner follow.
//!
//! ```
//! use krusta_core::experiment::{ItemFailure, ItemFailureKind};
//!
//! let failure = ItemFailure::new(ItemFailureKind::ToolNotMocked, "`search` has no mock");
//! let json = serde_json::to_value(&failure)?;
//! assert_eq!(json["kind"]["type"], "tool_not_mocked");
//! # Ok::<(), serde_json::Error>(())
//! ```
//!
//! [`Run`]: crate::run::Run

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::ErrorCode;
use crate::id::{DatasetItemId, ExperimentId};

/// The experiment item a run belongs to. Stored on the run, so recovery skips it, online
/// scoring ignores it, and the trace shows where it came from.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ExperimentRef {
    /// The experiment.
    pub experiment_id: ExperimentId,
    /// The dataset item the run is for.
    pub item_id: DatasetItemId,
}

impl ExperimentRef {
    /// The run of `item_id` in `experiment_id`.
    pub fn new(experiment_id: ExperimentId, item_id: DatasetItemId) -> Self {
        Self {
            experiment_id,
            item_id,
        }
    }
}

/// Why an experiment item failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemFailure {
    /// What went wrong.
    pub kind: ItemFailureKind,
    /// A message for people: names the tool or the hook, never a secret.
    pub message: String,
}

impl ItemFailure {
    /// A failure of `kind`.
    pub fn new(kind: ItemFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

/// What made an experiment item fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemFailureKind {
    /// The target returned an error (`code` says which).
    Target {
        /// The error's code.
        code: ErrorCode,
    },
    /// A call's arguments matched no unused mock of its tool.
    MockMismatch,
    /// Every mock of the tool was used.
    MockExhausted,
    /// The tool has no mock and unmocked tools are denied.
    ToolNotMocked,
    /// The attempt ran past the item timeout.
    Timeout,
    /// A `before_each` or `after_each` hook failed.
    Hook,
    /// The target calls tools but cannot serve mocks, and the item needs them.
    MocksUnsupported,
    /// The run tried to wait (an approval, a sleep, a signal) during an experiment.
    WaitInExperiment,
    /// A kind added by a newer version.
    #[serde(other)]
    Unknown,
}

impl ItemFailureKind {
    /// Whether the failure comes from the item's
    /// [`MockSet`](crate::dataset::MockSet) (`mock_mismatch`, `mock_exhausted` or
    /// `tool_not_mocked`). A run that stopped on one failed with
    /// [`ErrorCode::MockFailed`]; an unreadable mock fails the item before any run.
    /// Running the item again gives the same answer, so it is never retried.
    ///
    /// ```
    /// use krusta_core::experiment::ItemFailureKind;
    ///
    /// assert!(ItemFailureKind::MockExhausted.is_mock_failure());
    /// assert!(!ItemFailureKind::Timeout.is_mock_failure());
    /// ```
    pub const fn is_mock_failure(self) -> bool {
        matches!(
            self,
            Self::MockMismatch | Self::MockExhausted | Self::ToolNotMocked
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn failure_kinds_use_their_wire_names() -> Result<(), serde_json::Error> {
        let cases = [
            (
                ItemFailureKind::Target {
                    code: ErrorCode::Timeout,
                },
                json!({"type": "target", "code": "timeout"}),
            ),
            (
                ItemFailureKind::MockMismatch,
                json!({"type": "mock_mismatch"}),
            ),
            (
                ItemFailureKind::MockExhausted,
                json!({"type": "mock_exhausted"}),
            ),
            (
                ItemFailureKind::ToolNotMocked,
                json!({"type": "tool_not_mocked"}),
            ),
            (ItemFailureKind::Timeout, json!({"type": "timeout"})),
            (ItemFailureKind::Hook, json!({"type": "hook"})),
            (
                ItemFailureKind::MocksUnsupported,
                json!({"type": "mocks_unsupported"}),
            ),
            (
                ItemFailureKind::WaitInExperiment,
                json!({"type": "wait_in_experiment"}),
            ),
        ];
        for (kind, wire) in cases {
            assert_eq!(serde_json::to_value(kind)?, wire);
            assert_eq!(serde_json::from_value::<ItemFailureKind>(wire)?, kind);
        }
        Ok(())
    }

    #[test]
    fn unknown_failure_kinds_read_as_unknown() -> Result<(), serde_json::Error> {
        let kind: ItemFailureKind = serde_json::from_value(json!({"type": "from_the_future"}))?;
        assert_eq!(kind, ItemFailureKind::Unknown);
        Ok(())
    }

    #[test]
    fn experiment_refs_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let reference = ExperimentRef::new(
            ExperimentId::try_from("exp_1")?,
            DatasetItemId::try_from("dsi_1")?,
        );
        let wire = serde_json::to_value(&reference)?;
        assert_eq!(wire, json!({"experiment_id": "exp_1", "item_id": "dsi_1"}));
        assert_eq!(serde_json::from_value::<ExperimentRef>(wire)?, reference);
        Ok(())
    }
}
