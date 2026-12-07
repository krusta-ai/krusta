//! `krusta observe mcp`: the Observe MCP server (RFC 0013, "MCP"), so coding agents can
//! read traces and errors.
//!
//! It speaks MCP over stdio and answers each tool by calling the server's HTTP API with
//! `krusta-client`, so the server applies its own rules: listings and reads filter by
//! ownership, and span queries and aggregations need the tenant's owner. Every tool is
//! read-only. Stdout carries the protocol; nothing else is printed there.

use std::sync::Arc;
use std::time::Duration;

use krusta_client::Client;
use krusta_core::id::AgentId;
use krusta_core::observe::{
    AggregateQuery, SpanFilter, SpanQueryRequest, StatusFilter, TimeRange, TraceFilter,
    TraceQueryRequest,
};
use krusta_core::page::PageRequest;
use krusta_core::trace::TraceId;
use krusta_core::{Error, ErrorCode, Result};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    JsonObject, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    ToolAnnotations,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler, ServiceExt as _};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::json;
use serde_json::{Map, Value};

use crate::args::ObserveMcpArgs;
use crate::{io_error, traces};

/// Serves the Observe tools over stdio until the client closes the connection.
pub(crate) fn run(args: &ObserveMcpArgs) -> Result<()> {
    let client = traces::client(args.server.as_deref())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(io_error("cannot start the async runtime"))?;
    let result = runtime.block_on(async {
        let service = ObserveServer { client }
            .serve(rmcp::transport::stdio())
            .await
            .map_err(|err| {
                Error::new(ErrorCode::Backend, "the MCP handshake failed").with_source(err)
            })?;
        service.waiting().await.map(drop).map_err(|err| {
            Error::new(ErrorCode::Backend, "the MCP connection failed").with_source(err)
        })
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

/// The MCP handler: one HTTP call per tool call.
#[derive(Debug, Clone)]
struct ObserveServer {
    client: Client,
}

/// The tools, as their MCP names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ObserveTool {
    SearchTraces,
    GetTrace,
    ListErrors,
    Aggregate,
}

impl ObserveTool {
    const ALL: [Self; 4] = [
        Self::SearchTraces,
        Self::GetTrace,
        Self::ListErrors,
        Self::Aggregate,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::SearchTraces => "search_traces",
            Self::GetTrace => "get_trace",
            Self::ListErrors => "list_errors",
            Self::Aggregate => "aggregate",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|tool| tool.name() == name)
    }

    const fn description(self) -> &'static str {
        match self {
            Self::SearchTraces => {
                "Traces matching `filter` (conditions on the root span and, in `has_span`, on some \
                 span of the trace), newest first, one summary each. Times are nanoseconds since \
                 the Unix epoch as decimal strings. Only traces whose runs the caller owns are \
                 listed, so a page can be short or empty while `next_cursor` is set: pass it as \
                 `cursor` to keep paging. Conditions beyond the root's agent, status, run, thread \
                 and time need the tenant's owner."
            }
            Self::GetTrace => {
                "Every span of one trace: names, kinds, times, status and attributes (model, \
                 tokens, tool arguments, errors)."
            }
            Self::ListErrors => {
                "Spans with status `error`, newest first, optionally of one agent and in a time \
                 range, across traces. Each span names its trace. Needs the tenant's owner."
            }
            Self::Aggregate => {
                "Counts and measures (durations, tokens, numeric attributes) over the spans of a \
                 closed time range, grouped by up to 3 dimensions and optionally bucketed in \
                 time. Needs the tenant's owner."
            }
        }
    }

    /// The JSON Schema of the tool's arguments, derived from the wire types.
    ///
    /// # Errors
    ///
    /// `internal` when a derived schema is not a JSON object, which cannot happen for
    /// these types (a unit test checks every tool).
    fn input_schema(self) -> Result<Arc<JsonObject>> {
        let schema = match self {
            Self::SearchTraces => schemars::schema_for!(SearchTraces),
            Self::GetTrace => schemars::schema_for!(GetTrace),
            Self::ListErrors => schemars::schema_for!(ListErrors),
            Self::Aggregate => schemars::schema_for!(AggregateQuery),
        };
        let mut schema = schema.to_value();
        tighten(&mut schema);
        match schema {
            Value::Object(map) => Ok(Arc::new(map)),
            other => Err(Error::internal(format!(
                "the schema of {} is not an object: {other}",
                self.name()
            ))),
        }
    }

    /// The tool as MCP describes it.
    ///
    /// # Errors
    ///
    /// As [`Self::input_schema`].
    fn spec(self) -> Result<Tool> {
        Ok(
            Tool::new(self.name(), self.description(), self.input_schema()?).annotate(
                ToolAnnotations::new()
                    .read_only(true)
                    .destructive(false)
                    .idempotent(true)
                    .open_world(false),
            ),
        )
    }
}

/// Prepares `schema` for a model, in place: every `description` keeps its prose and
/// loses the Rust examples the doc comments carry (rule 19: the MCP surface is
/// language-neutral, and the schemas are sent on every `tools/list`), and every object
/// that lists its `properties` refuses any other key, so a client validating a call
/// against the schema sends only what [`parse`] accepts.
fn tighten(schema: &mut Value) {
    let Value::Object(map) = schema else {
        return;
    };
    if let Some(Value::String(text)) = map.get_mut("description") {
        *text = prose(text);
    }
    if map.contains_key("properties") {
        map.insert("additionalProperties".into(), Value::Bool(false));
    }
    // Only the keys that hold schemas are followed, never a `default`, a `const` or an
    // `enum`: those hold data, where `description` is a field name of ours.
    for key in ["properties", "$defs", "patternProperties"] {
        if let Some(Value::Object(group)) = map.get_mut(key) {
            group.values_mut().for_each(tighten);
        }
    }
    for key in ["items", "not", "additionalProperties", "propertyNames"] {
        if let Some(value) = map.get_mut(key) {
            tighten(value);
        }
    }
    for key in ["oneOf", "anyOf", "allOf", "prefixItems"] {
        if let Some(Value::Array(branches)) = map.get_mut(key) {
            branches.iter_mut().for_each(tighten);
        }
    }
}

/// `text` with nothing Rust-specific left (rule 19) and every other sentence kept,
/// including the ones that say which field matches what: fenced examples go, an
/// intra-doc link (``[`TimeRange`]``) becomes the plain name, and a sentence naming a
/// Rust path or method (`AggregateQuery::new`) goes with them.
fn prose(text: &str) -> String {
    let mut lines: Vec<&str> = Vec::new();
    let mut in_fence = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence || line.trim().is_empty() {
            continue;
        }
        lines.push(line.trim());
    }
    let joined = lines.join(" ").replace("[`", "`").replace("`]", "`");
    let kept: String = joined
        .split_inclusive(". ")
        .filter(|sentence| !sentence.contains("::"))
        .collect();
    kept.trim().to_owned()
}

/// Arguments of `search_traces`.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SearchTraces {
    /// Conditions on the traces; absent matches every trace.
    #[serde(default)]
    filter: TraceFilter,
    /// Traces per page, 1 to 1000 (default 20).
    #[schemars(range(min = 1, max = krusta_core::page::MAX_PAGE_SIZE))]
    limit: Option<u32>,
    /// `next_cursor` of the previous page.
    cursor: Option<String>,
}

/// Arguments of `get_trace`.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct GetTrace {
    /// The trace id: 32 lowercase hex digits.
    trace_id: TraceId,
}

/// Arguments of `list_errors`.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ListErrors {
    /// Start times of the spans; absent means any time.
    #[serde(default)]
    time: TimeRange,
    /// Only the spans of this agent.
    agent_id: Option<AgentId>,
    /// Spans per page, 1 to 1000 (default 20).
    #[schemars(range(min = 1, max = krusta_core::page::MAX_PAGE_SIZE))]
    limit: Option<u32>,
    /// `next_cursor` of the previous page.
    cursor: Option<String>,
}

/// Page size when a tool call gives none: small, as the answer goes into a model's context.
const DEFAULT_TOOL_LIMIT: u32 = 20;

/// One tool call with its arguments read.
#[derive(Debug)]
enum ObserveCall {
    SearchTraces(Box<SearchTraces>),
    GetTrace(GetTrace),
    ListErrors(ListErrors),
    Aggregate(Box<AggregateQuery>),
}

impl ObserveCall {
    /// Reads the arguments of `tool`, or `invalid_input` saying what is wrong with them.
    fn parse(tool: ObserveTool, arguments: &Value) -> Result<Self> {
        Ok(match tool {
            ObserveTool::SearchTraces => Self::SearchTraces(Box::new(parse(arguments)?)),
            ObserveTool::GetTrace => Self::GetTrace(parse(arguments)?),
            ObserveTool::ListErrors => Self::ListErrors(parse(arguments)?),
            ObserveTool::Aggregate => Self::Aggregate(Box::new(parse(arguments)?)),
        })
    }
}

impl ObserveServer {
    /// Runs `call` against the server and returns its answer as JSON.
    async fn call(&self, call: ObserveCall) -> Result<Value> {
        match call {
            ObserveCall::SearchTraces(args) => {
                let args = *args;
                let page = PageRequest {
                    limit: args.limit.unwrap_or(DEFAULT_TOOL_LIMIT),
                    cursor: args.cursor,
                };
                // The listing route serves every caller; the query route only the owner.
                let found = if args.filter.has_span.is_none()
                    && krusta_client::lists_root(&args.filter.root)
                {
                    self.client.list_traces(&args.filter.root, &page).await?
                } else {
                    let request = TraceQueryRequest {
                        filter: args.filter,
                        limit: page.limit,
                        cursor: page.cursor,
                    };
                    self.client.query_traces(&request).await?
                };
                to_json(&found)
            }
            ObserveCall::GetTrace(args) => {
                let trace = self
                    .client
                    .get_trace(&args.trace_id)
                    .await?
                    .ok_or_else(|| Error::not_found("trace", args.trace_id.as_str()))?;
                to_json(&trace)
            }
            ObserveCall::ListErrors(args) => {
                let request = SpanQueryRequest {
                    filter: SpanFilter {
                        time: args.time,
                        status: Some(StatusFilter::Error),
                        agent_id: args.agent_id,
                        ..SpanFilter::default()
                    },
                    limit: args.limit.unwrap_or(DEFAULT_TOOL_LIMIT),
                    cursor: args.cursor,
                };
                to_json(&self.client.query_spans(&request).await?)
            }
            ObserveCall::Aggregate(query) => to_json(&self.client.aggregate_traces(&query).await?),
        }
    }
}

/// The arguments of a call, or `invalid_input` saying what is wrong with them.
///
/// The nested filter types accept unknown fields, which would silently widen a search
/// (`{"root": {"agant_id": "x"}}` matches every trace), so the arguments are written back
/// and any key that did not survive is refused. An empty object or array survives as
/// nothing of its own, because the wire types skip their defaults, so it is let through.
fn parse<T: DeserializeOwned + Serialize>(arguments: &Value) -> Result<T> {
    let parsed: T = serde_json::from_value(arguments.clone()).map_err(|err| {
        Error::invalid_input(format!("invalid arguments: {err}")).with_source(err)
    })?;
    let kept = serde_json::to_value(&parsed)
        .map_err(|err| Error::internal("cannot write the arguments back").with_source(err))?;
    if let Some(key) = unknown_key(arguments, &kept, "") {
        return Err(Error::invalid_input(format!(
            "invalid arguments: unknown field `{key}`"
        )));
    }
    Ok(parsed)
}

/// The path of the first key of `given` that `kept`, the same value written back, does
/// not hold. A key whose value is `null` is ignored: that is how an absent field reads.
fn unknown_key(given: &Value, kept: &Value, path: &str) -> Option<String> {
    let at = |path: &str, key: &str| {
        if path.is_empty() {
            key.to_owned()
        } else {
            format!("{path}.{key}")
        }
    };
    match (given, kept) {
        (Value::Object(given), Value::Object(kept)) => {
            given.iter().find_map(|(key, value)| match kept.get(key) {
                // A key `kept` does not hold at all may still carry a typo deeper
                // down, which is the name worth reporting.
                None if !skippable(value) => {
                    unknown_key(value, &Value::Object(Map::new()), &at(path, key))
                        .or_else(|| Some(at(path, key)))
                }
                None => None,
                Some(mine) => unknown_key(value, mine, &at(path, key)),
            })
        }
        (Value::Array(given), Value::Array(kept)) if given.len() == kept.len() => given
            .iter()
            .zip(kept)
            .enumerate()
            .find_map(|(index, (value, mine))| {
                unknown_key(value, mine, &format!("{path}[{index}]"))
            }),
        _ => None,
    }
}

/// Whether a value could have disappeared from the arguments written back: a field the
/// wire types skip when it holds its default (`null`, an empty list or object, or one
/// holding only such values).
fn skippable(value: &Value) -> bool {
    match value {
        Value::Null => true,
        // A list or an object built only from those carries no condition either, however
        // the model spelled it out (`{"time": {"start_unix_nano": null}}`).
        Value::Array(items) => items.iter().all(skippable),
        Value::Object(map) => map.values().all(skippable),
        _ => false,
    }
}

/// `value` as JSON, or `internal` if it cannot be written.
fn to_json<T: serde::Serialize>(value: &T) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|err| Error::internal("cannot write the answer as JSON").with_source(err))
}

impl ServerHandler for ObserveServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                "krusta-observe",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "Read-only access to the traces of a Krusta server: search traces, read one \
                 trace, list failed spans and aggregate. Times are nanoseconds since the Unix \
                 epoch as decimal strings.",
            )
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = std::result::Result<ListToolsResult, ErrorData>> + Send + '_ {
        let tools: Result<Vec<Tool>> = ObserveTool::ALL
            .into_iter()
            .map(ObserveTool::spec)
            .collect();
        std::future::ready(
            tools
                .map(ListToolsResult::with_all_items)
                .map_err(|err| ErrorData::internal_error(err.to_string(), None)),
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, ErrorData> {
        let Some(tool) = ObserveTool::from_name(&request.name) else {
            return Err(ErrorData::invalid_params(
                format!("unknown tool {:?}", request.name),
                None,
            ));
        };
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        // Bad arguments are the caller's mistake: a protocol error it can fix.
        let call = ObserveCall::parse(tool, &arguments)
            .map_err(|err| ErrorData::invalid_params(err.to_string(), None))?;
        let answer = tokio::select! {
            answer = self.call(call) => answer,
            // rmcp drops the answer of a cancelled call; this only stops the HTTP call.
            () = context.ct.cancelled() => Err(Error::new(ErrorCode::Cancelled, "the call was cancelled")),
        };
        let result = match answer {
            Ok(value) => {
                let text = value.to_string();
                let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
                result.structured_content = Some(value);
                result
            }
            // Anything the server answered (403, 404, timeout, ...) is a tool error the
            // model can read and act on.
            Err(err) => CallToolResult::error(vec![ContentBlock::text(format!(
                "{}: {err}",
                err.code().as_str()
            ))]),
        };
        Ok(result.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_tool_has_an_object_schema_without_rust_examples() {
        for tool in ObserveTool::ALL {
            let spec = tool.spec().unwrap();
            let schema = serde_json::to_string(&spec.input_schema).unwrap();
            assert!(schema.contains("\"properties\""), "{}", tool.name());
            assert!(
                !schema.contains("```"),
                "{} keeps a code fence",
                tool.name()
            );
            assert!(!schema.contains("::"), "{} keeps Rust paths", tool.name());
            assert!(
                !schema.contains("[`"),
                "{} keeps an intra-doc link",
                tool.name()
            );
            // A description that lost every sentence would leave a field unexplained.
            assert!(
                !schema.contains("\"description\":\"\""),
                "{} keeps an empty description",
                tool.name()
            );
        }
    }

    #[test]
    fn descriptions_keep_their_prose_and_lose_the_examples() {
        assert_eq!(
            prose("A filter.\n\n```\nuse krusta_core::x;\n```\n"),
            "A filter."
        );
        assert_eq!(prose("Two\nlines."), "Two lines.");
        assert_eq!(prose("```\ncode\n```\nAfter."), "After.");
        // The paragraph that says which field matches what is the one a model needs.
        assert_eq!(
            prose("Conditions.\n\nUse `has_span` for any span."),
            "Conditions. Use `has_span` for any span."
        );
        // A Rust path goes with its sentence; an intra-doc link keeps its name.
        assert_eq!(
            prose("Both ends. Built with [`Query::new`]. Open by default."),
            "Both ends. Open by default."
        );
        assert_eq!(
            prose("Both, as a [`TimeRange`]."),
            "Both, as a `TimeRange`."
        );
        assert_eq!(prose(""), "");
    }

    #[test]
    fn every_object_of_a_schema_refuses_unknown_keys() {
        for tool in ObserveTool::ALL {
            let spec = tool.spec().unwrap();
            let schema = serde_json::to_value(&spec.input_schema).unwrap();
            let mut open = Vec::new();
            objects_without_a_closed_door(&schema, "", &mut open);
            assert_eq!(open, [] as [String; 0], "{}", tool.name());
        }
    }

    /// The paths of the objects of `schema` that list `properties` and take any other
    /// key as well.
    fn objects_without_a_closed_door(schema: &Value, path: &str, open: &mut Vec<String>) {
        match schema {
            Value::Object(map) => {
                if map.contains_key("properties")
                    && map.get("additionalProperties") != Some(&Value::Bool(false))
                {
                    open.push(path.to_owned());
                }
                for (key, value) in map {
                    objects_without_a_closed_door(value, &format!("{path}/{key}"), open);
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    objects_without_a_closed_door(item, &format!("{path}/{index}"), open);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn unknown_fields_of_a_nested_filter_are_refused() {
        let good = json!({"filter": {"root": {"agent_id": "support"}}, "limit": 5});
        let args: SearchTraces = parse(&good).unwrap();
        assert_eq!(args.limit, Some(5));
        for bad in [
            json!({"filter": {"root": {"agant_id": "support"}}}),
            json!({"filter": {"has_span": {"kindz": ["tool"]}}}),
            // The name reported is the one the model got wrong, not the field above it.
            json!({"filter": {"root": {"time": {"start_unix_nanoz": "5"}}}}),
            json!({"filter": {"root": {"attributes": [{"key": "k", "op": {"type": "exists"}, "x": 1}]}}}),
        ] {
            let err = parse::<SearchTraces>(&bad).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad}");
            assert!(err.to_string().contains("unknown field"), "{err} for {bad}");
        }
        // A field whose value is the one the wire types skip reads as absent, not as
        // unknown: the model may spell it out.
        for empty in [
            json!({"filter": {"root": {"kinds": []}}}),
            json!({"filter": {"root": {"time": {}}}}),
            json!({"filter": {"root": {"time": {"start_unix_nano": null}}}}),
            json!({"filter": {"root": {"attributes": []}}}),
            json!({"filter": {}}),
        ] {
            parse::<SearchTraces>(&empty).unwrap_or_else(|err| panic!("{err} for {empty}"));
        }
        // An explicit null reads as an absent field, not as an unknown one.
        let args: SearchTraces = parse(&json!({"filter": {"has_span": null}})).unwrap();
        assert!(args.filter.has_span.is_none());
    }
}
