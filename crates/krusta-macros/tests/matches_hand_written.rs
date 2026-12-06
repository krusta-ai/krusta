//! `#[tool]` generates the same tool as a hand-written `TypedTool` impl.

use krusta_core::id::{RunId, ToolCallId, ToolName};
use krusta_core::tool::{Tool, ToolContext, ToolEffect, TypedTool};
use krusta_core::{Error, ErrorCode, Result};
use krusta_macros::tool;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Arguments of `divide`.
#[derive(Deserialize, JsonSchema)]
struct DivideInput {
    /// Dividend.
    a: i64,
    /// Divisor. Must not be zero.
    b: i64,
}

/// Result of `divide`.
#[derive(Serialize, JsonSchema)]
struct DivideOutput {
    quotient: i64,
}

fn divide_impl(input: &DivideInput) -> Result<DivideOutput> {
    let quotient = input
        .a
        .checked_div(input.b)
        .ok_or_else(|| Error::invalid_input("division by zero"))?;
    Ok(DivideOutput { quotient })
}

/// Divides two integers.
///
/// Fails when `b` is zero.
#[tool(crate = ::krusta_core)]
async fn divide(_ctx: &ToolContext, input: DivideInput) -> Result<DivideOutput> {
    divide_impl(&input)
}

struct HandWritten;

#[krusta_core::async_trait]
impl TypedTool for HandWritten {
    type Input = DivideInput;
    type Output = DivideOutput;
    const NAME: ToolName = ToolName::from_static("divide");
    const DESCRIPTION: &'static str = "Divides two integers.\n\nFails when `b` is zero.";

    async fn run(&self, _ctx: &ToolContext, input: DivideInput) -> Result<DivideOutput> {
        divide_impl(&input)
    }
}

fn ctx() -> ToolContext {
    ToolContext::new(RunId::generate(), ToolCallId::generate())
}

#[test]
fn spec_matches_hand_written() {
    assert_eq!(Divide.spec(), HandWritten.spec());
}

#[tokio::test]
async fn calls_match_hand_written() {
    let ok = json!({"a": 7, "b": 2});
    assert_eq!(
        Divide.call(&ctx(), ok.clone()).await.unwrap(),
        HandWritten.call(&ctx(), ok).await.unwrap()
    );

    let zero = json!({"a": 7, "b": 0});
    let generated = Divide.call(&ctx(), zero.clone()).await.unwrap_err();
    let hand = HandWritten.call(&ctx(), zero).await.unwrap_err();
    assert_eq!(generated.code(), ErrorCode::InvalidInput);
    assert_eq!(generated.code(), hand.code());

    let bad = json!({"a": "x"});
    let generated = Divide.call(&ctx(), bad.clone()).await.unwrap_err();
    let hand = HandWritten.call(&ctx(), bad).await.unwrap_err();
    assert_eq!(generated.code(), hand.code());
    assert_eq!(generated.to_string(), hand.to_string());
}

#[tokio::test]
async fn works_as_dyn_tool_and_function_stays_callable() {
    let tool: std::sync::Arc<dyn Tool> = std::sync::Arc::new(Divide);
    let out = tool.call(&ctx(), json!({"a": 9, "b": 3})).await.unwrap();
    assert_eq!(out, json!({"quotient": 3}));

    let direct = divide(&ctx(), DivideInput { a: 9, b: 3 }).await.unwrap();
    assert_eq!(direct.quotient, 3);
}

/// Looks a number up.
#[tool(crate = ::krusta_core, effect = "read_only")]
async fn look_up(_ctx: &ToolContext, input: DivideInput) -> Result<DivideOutput> {
    divide_impl(&input)
}

/// Charges a card.
#[tool(crate = ::krusta_core, effect = "idempotent")]
async fn charge(_ctx: &ToolContext, input: DivideInput) -> Result<DivideOutput> {
    divide_impl(&input)
}

#[test]
fn effect_argument_sets_the_effect() {
    assert_eq!(LookUp.spec().effect, ToolEffect::ReadOnly);
    assert_eq!(Charge.spec().effect, ToolEffect::Idempotent);
    assert_eq!(Divide.spec().effect, ToolEffect::NonIdempotent);
}
