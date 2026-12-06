use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Only the input.
#[tool(crate = ::krusta_core)]
async fn one(input: u32) -> Result<u32> {
    Ok(input)
}

/// Three parameters.
#[tool(crate = ::krusta_core)]
async fn three(_ctx: &ToolContext, input: u32, _extra: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
