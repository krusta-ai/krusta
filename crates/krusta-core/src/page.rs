//! Cursor pagination, shared by every `list_*` operation.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Largest page any backend must return.
pub const MAX_PAGE_SIZE: u32 = 1000;

/// What page to read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PageRequest {
    /// Maximum number of items. Backends clamp it to [`MAX_PAGE_SIZE`].
    pub limit: u32,
    /// Opaque cursor from a previous [`Page::next_cursor`]. `None` reads the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl PageRequest {
    /// First page with up to `limit` items.
    pub const fn first(limit: u32) -> Self {
        Self {
            limit,
            cursor: None,
        }
    }

    /// The limit clamped to `1..=MAX_PAGE_SIZE`.
    pub fn effective_limit(&self) -> usize {
        self.limit.clamp(1, MAX_PAGE_SIZE) as usize
    }
}

impl Default for PageRequest {
    fn default() -> Self {
        Self::first(50)
    }
}

/// One page of results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Page<T> {
    /// The items, in the order defined by the operation.
    pub items: Vec<T>,
    /// Cursor for the next page. `None` when this is the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}
