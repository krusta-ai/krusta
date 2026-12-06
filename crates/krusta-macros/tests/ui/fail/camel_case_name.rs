use krusta_core::Result;
use krusta_core::tool::ToolContext;
use krusta_macros::tool;

/// Already UpperCamelCase.
#[allow(non_snake_case)]
#[tool(crate = ::krusta_core)]
async fn GetWeather(_ctx: &ToolContext, input: u32) -> Result<u32> {
    Ok(input)
}

fn main() {}
