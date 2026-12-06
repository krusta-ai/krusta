use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Context by value.
#[tool(crate = ::krusta_core)]
async fn by_value(_ctx: ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
