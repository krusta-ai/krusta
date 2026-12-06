use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Not async.
#[tool(crate = ::krusta_core)]
fn not_async(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
