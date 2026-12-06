use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Name given twice.
#[tool(crate = ::krusta_core, name = "a", name = "b")]
async fn twice(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

#[tool(crate = ::krusta_core, description = "a", description = "b")]
async fn described_twice(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
