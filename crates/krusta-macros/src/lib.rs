//! Procedural macros of Krusta. Use them through the `krusta` crate (`krusta::tool`), not
//! directly.
//!
//! The only macro today is [`macro@tool`]. Like every Krusta macro it is optional sugar:
//! everything it generates can be written by hand (RFC 0002, rule 16).

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{ToTokens, quote_spanned};
use syn::ext::IdentExt;
use syn::parse::Parser;
use syn::spanned::Spanned;
use syn::{
    Attribute, Expr, ExprLit, FnArg, GenericArgument, Ident, ItemFn, Lit, LitStr, Path,
    PathArguments, ReturnType, Type, parse_macro_input,
};

/// Maximum length of a tool name, in bytes. Same rule as `krusta_core::id::ToolName`.
const MAX_TOOL_NAME_LEN: usize = 64;

/// Turns an `async fn` into a tool: a unit struct that implements `TypedTool`.
///
/// The function must look like
/// `async fn name(ctx: &ToolContext, input: Input) -> Result<Output>`. Its doc comment is
/// the description the model sees.
///
/// Through the `krusta` crate you write `use krusta::prelude::*;` and `#[tool]`. This
/// example depends on `krusta-core` only, hence `crate = ::krusta_core`:
///
/// ```
/// use krusta_core::Result;
/// use krusta_core::tool::{Tool, ToolContext};
/// use krusta_macros::tool;
/// use schemars::JsonSchema;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, JsonSchema)]
/// struct WeatherInput {
///     /// City name, for example "Recife".
///     city: String,
/// }
///
/// #[derive(Serialize, JsonSchema)]
/// struct WeatherOutput {
///     celsius: f64,
/// }
///
/// /// Current temperature in a city.
/// #[tool(crate = ::krusta_core)]
/// async fn get_weather(_ctx: &ToolContext, input: WeatherInput) -> Result<WeatherOutput> {
///     let celsius = if input.city == "Recife" { 29.0 } else { 20.0 };
///     Ok(WeatherOutput { celsius })
/// }
///
/// let spec = GetWeather.spec();
/// assert_eq!(spec.name.as_str(), "get_weather");
/// assert_eq!(spec.description, "Current temperature in a city.");
/// ```
///
/// # What it generates
///
/// The function is kept as written (you can still call it directly), with
/// `#[allow(clippy::unused_async)]` added because `#[tool]` requires `async` even when the
/// body awaits nothing. Next to it the macro
/// adds a unit struct named after the function in `UpperCamelCase`, with the same
/// visibility, and a `TypedTool` impl that calls the function. The example above expands to:
///
/// ```ignore
/// /// Current temperature in a city.
/// #[allow(clippy::unused_async)]
/// async fn get_weather(_ctx: &ToolContext, input: WeatherInput) -> Result<WeatherOutput> {
///     /* unchanged */
/// }
///
/// /// Current temperature in a city.
/// #[derive(Debug, Clone, Copy, Default)]
/// struct GetWeather;
///
/// #[::krusta::async_trait]
/// impl ::krusta::tool::TypedTool for GetWeather {
///     type Input = WeatherInput;
///     type Output = WeatherOutput;
///     const NAME: ::krusta::id::ToolName = ::krusta::id::ToolName::from_static("get_weather");
///     const DESCRIPTION: &'static str = "Current temperature in a city.";
///
///     async fn run(
///         &self,
///         ctx: &::krusta::tool::ToolContext,
///         input: Self::Input,
///     ) -> ::krusta::Result<Self::Output> {
///         get_weather(ctx, input).await
///     }
/// }
/// ```
///
/// The description is the doc comment with one leading space removed from each line and
/// surrounding whitespace trimmed.
///
/// # Arguments
///
/// All optional, comma separated:
///
/// - `name = "custom_name"`: tool name the model uses. Defaults to the function name. Must
///   be 1 to 64 characters among `A-Z a-z 0-9 _ -`.
/// - `description = "..."`: replaces the doc comment as the description. A tool needs one
///   of the two.
/// - `crate = path`: where the Krusta items live. Defaults to `::krusta`. Set it to
///   `::krusta_core` when you depend on `krusta-core` instead of `krusta`.
///
/// # Errors
///
/// Compile errors point at the offending code when the function is not `async`, takes
/// `self`, does not take exactly two parameters, is generic, does not return
/// `Result<Output>`, has no description, or has an invalid tool name.
#[proc_macro_attribute]
pub fn tool(args: TokenStream, item: TokenStream) -> TokenStream {
    let function = parse_macro_input!(item as ItemFn);
    let mut options = Options::default();
    let parser = syn::meta::parser(|meta| options.parse(&meta));
    // On error, keep the function so the only diagnostics are about the macro itself.
    Parser::parse(parser, args)
        .and_then(|()| expand(options, &function))
        .unwrap_or_else(|err| {
            let mut tokens = err.into_compile_error();
            tokens.extend(function.to_token_stream());
            tokens
        })
        .into()
}

/// Arguments of `#[tool(...)]`.
#[derive(Default)]
struct Options {
    name: Option<LitStr>,
    description: Option<LitStr>,
    krate: Option<Path>,
}

impl Options {
    fn parse(&mut self, meta: &syn::meta::ParseNestedMeta<'_>) -> syn::Result<()> {
        let slot = if meta.path.is_ident("name") {
            &mut self.name
        } else if meta.path.is_ident("description") {
            &mut self.description
        } else if meta.path.is_ident("crate") {
            if self.krate.is_some() {
                return Err(meta.error("duplicate `crate` argument"));
            }
            self.krate = Some(meta.value()?.parse()?);
            return Ok(());
        } else {
            return Err(
                meta.error("unknown `#[tool]` argument; expected `name`, `description` or `crate`")
            );
        };
        if slot.is_some() {
            return Err(meta.error("duplicate `#[tool]` argument"));
        }
        *slot = Some(meta.value()?.parse()?);
        Ok(())
    }
}

fn expand(options: Options, function: &ItemFn) -> syn::Result<TokenStream2> {
    let sig = &function.sig;
    if sig.asyncness.is_none() {
        return Err(syn::Error::new(
            sig.fn_token.span,
            "`#[tool]` functions must be `async`",
        ));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new(
            sig.generics.span(),
            "`#[tool]` functions cannot be generic",
        ));
    }
    let input_ty = input_type(function)?;
    let output_ty = output_type(&sig.output, sig.paren_token.span.close())?;

    let (name, name_span) = options.name.map_or_else(
        || (sig.ident.unraw().to_string(), sig.ident.span()),
        |lit| (lit.value(), lit.span()),
    );
    check_tool_name(&name, name_span)?;
    let description = match options.description {
        Some(lit) => lit.value().trim().to_owned(),
        None => doc_comment(&function.attrs)?,
    };
    if description.is_empty() {
        return Err(syn::Error::new(
            sig.ident.span(),
            "missing tool description: add a doc comment or `#[tool(description = \"...\")]`",
        ));
    }

    let krate = options.krate.unwrap_or_else(|| syn::parse_quote!(::krusta));
    let vis = &function.vis;
    let fn_ident = &sig.ident;
    let struct_ident = Ident::new(
        &upper_camel_case(&sig.ident.unraw().to_string()),
        sig.ident.span(),
    );
    let span = sig.ident.span();

    Ok(quote_spanned! {span=>
        // `async` is required by `#[tool]`, even when the body has nothing to await.
        #[allow(clippy::unused_async)]
        #function

        #[doc = #description]
        #[derive(Debug, Clone, Copy, Default)]
        #vis struct #struct_ident;

        #[#krate::async_trait]
        impl #krate::tool::TypedTool for #struct_ident {
            type Input = #input_ty;
            type Output = #output_ty;
            const NAME: #krate::id::ToolName = #krate::id::ToolName::from_static(#name);
            const DESCRIPTION: &'static str = #description;

            async fn run(
                &self,
                ctx: &#krate::tool::ToolContext,
                input: Self::Input,
            ) -> #krate::Result<Self::Output> {
                #fn_ident(ctx, input).await
            }
        }
    })
}

/// Type of the second parameter, after checking the parameter list shape.
fn input_type(function: &ItemFn) -> syn::Result<&Type> {
    let sig = &function.sig;
    if let Some(receiver) = sig.receiver() {
        return Err(syn::Error::new(
            receiver.span(),
            "`#[tool]` functions cannot take `self`; write a free function",
        ));
    }
    let mut typed = sig.inputs.iter().filter_map(|arg| match arg {
        FnArg::Typed(pat) => Some(pat),
        FnArg::Receiver(_) => None,
    });
    if let (Some(_ctx), Some(input), None) = (typed.next(), typed.next(), typed.next()) {
        return Ok(&input.ty);
    }
    let span = if sig.inputs.is_empty() {
        sig.paren_token.span.join()
    } else {
        sig.inputs.span()
    };
    Err(syn::Error::new(
        span,
        "`#[tool]` functions take exactly two parameters: `ctx: &ToolContext` and `input: YourInput`",
    ))
}

/// `Output` in a `-> Result<Output>` return type (any path ending in `Result`).
fn output_type(output: &ReturnType, missing_span: Span) -> syn::Result<&Type> {
    let ty = match output {
        ReturnType::Default => {
            return Err(syn::Error::new(
                missing_span,
                "`#[tool]` functions must return `Result<Output>`",
            ));
        }
        ReturnType::Type(_, ty) => ty.as_ref(),
    };
    let wrong = || {
        syn::Error::new(
            ty.span(),
            "`#[tool]` functions must return `Result<Output>`",
        )
    };
    let Type::Path(path) = ty else {
        return Err(wrong());
    };
    let last = path.path.segments.last().ok_or_else(wrong)?;
    if last.ident != "Result" {
        return Err(wrong());
    }
    let PathArguments::AngleBracketed(args) = &last.arguments else {
        return Err(wrong());
    };
    match (args.args.len(), args.args.first()) {
        (1, Some(GenericArgument::Type(output))) => Ok(output),
        _ => Err(wrong()),
    }
}

/// The doc comment as one string: one leading space removed per line, then trimmed.
fn doc_comment(attrs: &[Attribute]) -> syn::Result<String> {
    let mut lines = Vec::new();
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("doc")) {
        let value = &attr.meta.require_name_value()?.value;
        let Expr::Lit(ExprLit {
            lit: Lit::Str(line),
            ..
        }) = value
        else {
            return Err(syn::Error::new(
                value.span(),
                "`#[tool]` only reads literal doc comments; use `#[tool(description = \"...\")]`",
            ));
        };
        let line = line.value();
        lines.push(line.strip_prefix(' ').unwrap_or(&line).to_owned());
    }
    Ok(lines.join("\n").trim().to_owned())
}

fn check_tool_name(name: &str, span: Span) -> syn::Result<()> {
    let valid = !name.is_empty()
        && name.len() <= MAX_TOOL_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(syn::Error::new(
            span,
            format!("invalid tool name `{name}`: use 1 to 64 characters among A-Z a-z 0-9 _ -"),
        ))
    }
}

/// `get_weather` -> `GetWeather`.
fn upper_camel_case(snake: &str) -> String {
    snake
        .split('_')
        .filter(|word| !word.is_empty())
        .map(|word| {
            let mut chars = word.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upper_camel_case_joins_words() {
        assert_eq!(upper_camel_case("get_weather"), "GetWeather");
        assert_eq!(upper_camel_case("add"), "Add");
        assert_eq!(upper_camel_case("_private__thing_"), "PrivateThing");
        assert_eq!(upper_camel_case("fetch_v2"), "FetchV2");
    }

    #[test]
    fn tool_names_follow_the_tool_name_rule() {
        assert!(check_tool_name("get-weather_2", Span::call_site()).is_ok());
        assert!(check_tool_name("", Span::call_site()).is_err());
        assert!(check_tool_name("has space", Span::call_site()).is_err());
        assert!(check_tool_name(&"a".repeat(65), Span::call_site()).is_err());
    }
}
