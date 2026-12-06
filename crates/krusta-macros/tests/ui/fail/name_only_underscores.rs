use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// The struct name would be empty.
#[tool(crate = ::krusta_core)]
async fn __(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
