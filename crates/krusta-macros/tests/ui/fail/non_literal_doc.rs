use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

#[doc = concat!("Built ", "doc.")]
#[tool(crate = ::krusta_core)]
async fn built_doc(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
