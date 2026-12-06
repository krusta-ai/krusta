use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Generic.
#[tool(crate = ::krusta_core)]
async fn generic<T: Send>(_ctx: &ToolContext, input: T) -> Result<T> {
    Ok(input)
}

fn main() {}
