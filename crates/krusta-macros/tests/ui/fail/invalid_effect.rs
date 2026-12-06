use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Effect that does not exist.
#[tool(crate = ::krusta_core, effect = "readonly")]
async fn lookup(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
