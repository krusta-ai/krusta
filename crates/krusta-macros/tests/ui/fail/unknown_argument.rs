use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Typo in an argument.
#[tool(crate = ::krusta_core, nmae = "x")]
async fn typo(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
