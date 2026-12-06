use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Returns nothing.
#[tool(crate = ::krusta_core)]
async fn nothing(_ctx: &ToolContext, _input: u32) {}

/// Returns a bare value.
#[tool(crate = ::krusta_core)]
async fn bare(_ctx: &ToolContext, input: u32) -> u32 {
    input
}

fn main() {}
