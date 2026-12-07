//! Procedural macros of Krusta. Use them through the `krusta` crate (`krusta::tool`), not
//! directly.
//!
//! The only macro today is [`macro@tool`]. Like every Krusta macro it is optional sugar:
//! everything it generates can be written by hand (RFC 0002, rule 16).

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{ToTokens, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::parse::Parser;
use syn::spanned::Spanned;
use syn::{
    Attribute, Expr, ExprLit, FnArg, GenericArgument, Ident, ItemFn, Lit, LitStr, Meta,
    MetaNameValue, Path, PathArguments, ReturnType, Type, parse_macro_input,
};

/// Error for a return type that is not `Result<Output>`.
const RETURN_TYPE_ERROR: &str = "`#[tool]` functions must return `krusta::Result<Output>` \
     (the `Result` of the `crate = ...` path, with one type argument)";

/// Maximum length of a tool name, in bytes. Same rule as `krusta_core::id::ToolName`.
const MAX_TOOL_NAME_LEN: usize = 64;

/// Turns an `async fn` into a tool: a unit struct that implements `TypedTool`.
///
/// The function must look like
/// `async fn name(ctx: &ToolContext, input: Input) -> Result<Output>`, where `Result` is
/// `krusta::Result` (or the `Result` of the `crate = ...` path), not `std::result::Result`
/// with an error type. Its doc comment is the description the model sees.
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
/// `#[allow(clippy::unused_async, reason = ..)]` added because `#[tool]` requires `async` even when the
/// body awaits nothing. Next to it the macro
/// adds a unit struct named after the function in `UpperCamelCase`, with the same
/// visibility, and a `TypedTool` impl that calls the function. The example above expands to:
///
/// ```ignore
/// /// Current temperature in a city.
/// #[allow(clippy::unused_async, reason = "`#[tool]` requires `async`")]
/// async fn get_weather(_ctx: &ToolContext, input: WeatherInput) -> Result<WeatherOutput> {
///     /* unchanged */
/// }
///
/// /// Current temperature in a city.
/// #[derive(
///     ::core::fmt::Debug,
///     ::core::clone::Clone,
///     ::core::marker::Copy,
///     ::core::default::Default,
/// )]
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
/// surrounding whitespace trimmed. In a multi-line block comment (`/** ... */`) whose lines
/// all start with `*`, that `*` is removed too. Doc attributes that are not text, such as
/// `#[doc(hidden)]` or `#[doc(alias = "...")]`, are ignored.
///
/// # Naming
///
/// The struct shares the module namespace with every other type. Two tools whose names map
/// to the same struct (`get_weather` and `get__weather`) or a struct of yours with that
/// name do not compile. A function already named in `UpperCamelCase` would collide with
/// its own struct, so the macro rejects it: name the function in `snake_case`.
///
/// # Arguments
///
/// All optional, comma separated:
///
/// - `name = "custom_name"`: tool name the model uses. Defaults to the function name. Must
///   be 1 to 64 characters among `A-Z a-z 0-9 _ -`.
/// - `description = "..."`: replaces the doc comment as the description. A tool needs one
///   of the two.
/// - `effect = "read_only"`: whether a call may run again with the same arguments, one of
///   `"read_only"`, `"idempotent"` and `"non_idempotent"` (`TypedTool::EFFECT`, see
///   `ToolEffect`). Defaults to `"non_idempotent"`.
/// - `crate = path`: where the Krusta items live. Defaults to `::krusta`. Set it to
///   `::krusta_core` when you depend on `krusta-core` instead of `krusta`.
///
/// # Errors
///
/// Compile errors point at the offending code when the function is not `async`, takes
/// `self`, does not take exactly two parameters, takes the context by value instead of
/// `&ToolContext`, is generic, does not return `krusta::Result<Output>`, has a doc comment
/// that is not a literal (`#[doc = concat!(...)]`) and no `description`, has no
/// description, repeats an argument, has an invalid tool name or effect, or is named so that the
/// generated struct would have the function's own name.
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
    effect: Option<LitStr>,
    krate: Option<Path>,
}

impl Options {
    fn parse(&mut self, meta: &syn::meta::ParseNestedMeta<'_>) -> syn::Result<()> {
        let (key, slot) = if meta.path.is_ident("name") {
            ("name", &mut self.name)
        } else if meta.path.is_ident("description") {
            ("description", &mut self.description)
        } else if meta.path.is_ident("effect") {
            ("effect", &mut self.effect)
        } else if meta.path.is_ident("crate") {
            if self.krate.is_some() {
                return Err(meta.error("duplicate `crate` argument"));
            }
            self.krate = Some(meta.value()?.parse()?);
            return Ok(());
        } else {
            return Err(meta.error(
                "unknown `#[tool]` argument; expected `name`, `description`, `effect` or \
                     `crate`",
            ));
        };
        if slot.is_some() {
            return Err(meta.error(format!("duplicate `{key}` argument")));
        }
        *slot = Some(meta.value()?.parse()?);
        Ok(())
    }
}

/// The `EFFECT` constant for `effect = "..."`, or an error naming the accepted values.
fn effect_const(lit: &LitStr, krate: &Path) -> syn::Result<TokenStream2> {
    let variant = match lit.value().as_str() {
        "read_only" => quote!(ReadOnly),
        "idempotent" => quote!(Idempotent),
        "non_idempotent" => quote!(NonIdempotent),
        _ => {
            return Err(syn::Error::new(
                lit.span(),
                "invalid tool effect; expected \"read_only\", \"idempotent\" or \
                 \"non_idempotent\"",
            ));
        }
    };
    Ok(quote! {
        const EFFECT: #krate::tool::ToolEffect = #krate::tool::ToolEffect::#variant;
    })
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
    let effect = options
        .effect
        .map(|lit| effect_const(&lit, &krate))
        .transpose()?;
    let vis = &function.vis;
    let fn_ident = &sig.ident;
    let struct_ident = struct_ident(&sig.ident)?;
    let span = sig.ident.span();

    Ok(quote_spanned! {span=>
        #[allow(clippy::unused_async, reason = "`#[tool]` requires `async`")]
        #function

        #[doc = #description]
        #[derive(
            ::core::fmt::Debug,
            ::core::clone::Clone,
            ::core::marker::Copy,
            ::core::default::Default,
        )]
        #vis struct #struct_ident;

        #[#krate::async_trait]
        impl #krate::tool::TypedTool for #struct_ident {
            type Input = #input_ty;
            type Output = #output_ty;
            const NAME: #krate::id::ToolName = #krate::id::ToolName::from_static(#name);
            const DESCRIPTION: &'static str = #description;
            #effect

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
    if let (Some(ctx), Some(input), None) = (typed.next(), typed.next(), typed.next()) {
        if !matches!(ctx.ty.as_ref(), Type::Reference(reference) if reference.mutability.is_none())
        {
            return Err(syn::Error::new(
                ctx.ty.span(),
                "`#[tool]` functions take the context by shared reference: `ctx: &ToolContext`",
            ));
        }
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

/// `Output` in a `-> Result<Output>` return type (any path ending in `Result` with one
/// type argument, such as `krusta::Result<Output>`).
fn output_type(output: &ReturnType, missing_span: Span) -> syn::Result<&Type> {
    let ty = match output {
        ReturnType::Default => {
            return Err(syn::Error::new(missing_span, RETURN_TYPE_ERROR));
        }
        ReturnType::Type(_, ty) => ty.as_ref(),
    };
    let wrong = || syn::Error::new(ty.span(), RETURN_TYPE_ERROR);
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
///
/// Only `#[doc = ...]` attributes count; `#[doc(hidden)]` and the like are skipped.
fn doc_comment(attrs: &[Attribute]) -> syn::Result<String> {
    let mut lines = Vec::new();
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("doc")) {
        let Meta::NameValue(MetaNameValue { value, .. }) = &attr.meta else {
            continue;
        };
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
        let text = line.value();
        let block = block_comment_lines(&text);
        let attr_lines = block.unwrap_or_else(|| text.split('\n').collect());
        lines.extend(
            attr_lines
                .into_iter()
                .map(|line| line.strip_prefix(' ').unwrap_or(line).to_owned()),
        );
    }
    Ok(lines.join("\n").trim().to_owned())
}

/// Lines of a multi-line block doc comment (`/** ... */`) whose lines after the first all
/// start with `*` (after indentation), with that `*` removed. `None` for anything else, so
/// a `/// * item` list line keeps its bullet.
fn block_comment_lines(text: &str) -> Option<Vec<&str>> {
    let mut lines = text.split('\n');
    let first = lines.next()?;
    let rest: Vec<&str> = lines.collect();
    if rest.is_empty() {
        return None;
    }
    let stripped: Option<Vec<&str>> = rest
        .iter()
        .map(|line| {
            let trimmed = line.trim_start();
            if trimmed.is_empty() {
                Some(trimmed)
            } else {
                trimmed.strip_prefix('*')
            }
        })
        .collect();
    let mut all = vec![first];
    all.extend(stripped?);
    Some(all)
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
            format!(
                "invalid tool name `{name}`: use 1 to {MAX_TOOL_NAME_LEN} characters among \
                 A-Z a-z 0-9 _ -"
            ),
        ))
    }
}

/// The name of the struct `#[tool]` generates for the function `fn_name`, in
/// `UpperCamelCase`, or a compile error when it is not a new, valid identifier.
fn struct_ident(fn_name: &Ident) -> syn::Result<Ident> {
    let struct_name = upper_camel_case(&fn_name.unraw().to_string());
    if fn_name.unraw() == struct_name {
        return Err(syn::Error::new(
            fn_name.span(),
            format!(
                "`#[tool]` generates a struct named `{struct_name}`, the same name as this \
                 function; name the function in `snake_case`"
            ),
        ));
    }
    // `Ident::new` panics on a name that is not an identifier (`_2fa_check` gives
    // `2faCheck`, `__` gives an empty name), so check it first.
    let Ok(mut ident) = syn::parse_str::<Ident>(&struct_name) else {
        return Err(syn::Error::new(
            fn_name.span(),
            format!(
                "`#[tool]` cannot build a struct name from `{}` (got `{struct_name}`); name \
                 the function in `snake_case`, starting with a letter",
                fn_name.unraw()
            ),
        ));
    };
    ident.set_span(fn_name.span());
    Ok(ident)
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
    fn block_comment_stars_are_removed() {
        assert_eq!(
            block_comment_lines(" Adds.\n * Second line.\n "),
            Some(vec![" Adds.", " Second line.", ""])
        );
        assert_eq!(block_comment_lines(" * item"), None);
        assert_eq!(block_comment_lines(" a\n b"), None);
    }

    #[test]
    fn tool_names_follow_the_tool_name_rule() {
        assert!(check_tool_name("get-weather_2", Span::call_site()).is_ok());
        assert!(check_tool_name("", Span::call_site()).is_err());
        assert!(check_tool_name("has space", Span::call_site()).is_err());
        assert!(check_tool_name(&"a".repeat(65), Span::call_site()).is_err());
    }
}
