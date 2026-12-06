use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// The struct name would be `2faCheck`, which is not an identifier.
#[tool(crate = ::krusta_core)]
async fn _2fa_check(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
