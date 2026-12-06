use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// 65 characters: one over the limit.
#[tool(crate = ::krusta_core, name = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")]
async fn too_long(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
