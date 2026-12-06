//! Types of the software factory (RFC 0010), added to the code as they are first used.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Which limit of a budget was reached.
///
/// ```
/// use krusta_core::factory::BudgetLimit;
///
/// let limit: BudgetLimit = serde_json::from_str("\"tokens\"")?;
/// assert_eq!(limit, BudgetLimit::Tokens);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BudgetLimit {
    /// Tokens over every model call.
    Tokens,
    /// Cost in money.
    Cost,
    /// Wall-clock time while running.
    ActiveTime,
    /// Attempts of the factory's `implement` stage.
    ImplementAttempts,
    /// A limit added by a newer version.
    #[serde(other)]
    Unknown,
}
