//! Doc attributes that are not text, and block doc comments.

use krusta_core::Result;
use krusta_core::tool::{ToolContext, TypedTool};
use krusta_macros::tool;

/// Hidden from rustdoc, still described.
#[doc(hidden)]
#[doc(alias = "secret")]
#[tool(crate = ::krusta_core)]
pub async fn hidden_tool(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

/**
 * Adds one.
 *
 * Second paragraph.
 */
#[tool(crate = ::krusta_core)]
pub async fn add_one(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input + 1)
}

fn main() {
    assert_eq!(HiddenTool::DESCRIPTION, "Hidden from rustdoc, still described.");
    assert_eq!(AddOne::DESCRIPTION, "Adds one.\n\nSecond paragraph.");
}
