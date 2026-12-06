//! A name of exactly 64 characters, the limit.

use krusta_core::tool::{ToolContext, TypedTool};
use krusta_macros::tool;

/// Longest name allowed.
#[tool(crate = ::krusta_core, name = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")]
async fn longest(_ctx: &ToolContext, input: u32) -> krusta_core::Result<u32> {
    Ok(input)
}

fn main() {
    assert_eq!(Longest::NAME.as_str().len(), 64);
}
