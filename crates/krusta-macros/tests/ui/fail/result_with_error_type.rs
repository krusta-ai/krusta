use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Std result with an error type.
#[tool(crate = ::krusta_core)]
async fn std_result(_ctx: &ToolContext, input: u32) -> Result<u32, String> {
    Ok(input)
}

fn main() {}
