use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Space in the name.
#[tool(crate = ::krusta_core, name = "get weather")]
async fn spaced(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

/// Non-ASCII function name.
#[tool(crate = ::krusta_core)]
async fn olá(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
