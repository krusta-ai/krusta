//! The common case: a doc comment as description, the function name as tool name.

use krusta_core::Result;
use krusta_core::tool::{ToolContext, TypedTool};
use krusta_macros::tool;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, JsonSchema)]
pub struct EchoInput {
    pub text: String,
}

#[derive(Serialize, JsonSchema)]
pub struct EchoOutput {
    pub text: String,
}

/// Repeats the text.
///
/// Second paragraph.
#[tool(crate = ::krusta_core)]
pub async fn echo_text(_ctx: &ToolContext, input: EchoInput) -> Result<EchoOutput> {
    Ok(EchoOutput { text: input.text })
}

fn main() {
    assert_eq!(EchoText::NAME.as_str(), "echo_text");
    assert_eq!(EchoText::DESCRIPTION, "Repeats the text.\n\nSecond paragraph.");
}
