use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

struct Holder;

impl Holder {
    /// Takes self.
    #[tool(crate = ::krusta_core)]
    async fn method(&self, _ctx: &ToolContext, input: u32) -> Result<u32> {
        Ok(input)
    }
}

fn main() {}
