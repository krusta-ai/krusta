//! `name` and `description` arguments, a raw identifier and a qualified `Result` path.

use krusta_core::tool::{ToolContext, TypedTool};
use krusta_macros::tool;

#[tool(crate = ::krusta_core, name = "custom-name", description = "  Says hi.  ")]
async fn r#type(_ctx: &ToolContext, _input: ()) -> krusta_core::Result<String> {
    Ok("hi".to_owned())
}

/// The doc comment.
#[tool(crate = krusta_core, description = "The argument wins.")]
async fn both(_ctx: &ToolContext, input: u32) -> krusta_core::Result<u32> {
    Ok(input)
}

fn main() {
    assert_eq!(Type::NAME.as_str(), "custom-name");
    assert_eq!(Type::DESCRIPTION, "Says hi.");
    assert_eq!(Both::DESCRIPTION, "The argument wins.");
}
