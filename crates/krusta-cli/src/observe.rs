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
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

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

    fn input_schema(self) -> Arc<JsonObject> {
        let schema = match self {
            Self::SearchTraces => schemars::schema_for!(SearchTraces),
            Self::GetTrace => schemars::schema_for!(GetTrace),
            Self::ListErrors => schemars::schema_for!(ListErrors),
            Self::Aggregate => schemars::schema_for!(AggregateQuery),
        };
        match schema.to_value() {
            Value::Object(map) => Arc::new(map),
            // A derived schema is always an object.
            _ => Arc::new(JsonObject::new()),
        }
    }

    fn spec(self) -> Tool {
        Tool::new(self.name(), self.description(), self.input_schema()).annotate(
            ToolAnnotations::new()
                .read_only(true)
                .destructive(false)
                .idempotent(true)
                .open_world(false),
        )
    }
}

/// Arguments of `search_traces`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SearchTraces {
    /// Conditions on the traces; absent matches every trace.
    #[serde(default)]
    filter: TraceFilter,
    /// Traces per page, 1 to 1000 (default 20).
    limit: Option<u32>,
    /// `next_cursor` of the previous page.
    cursor: Option<String>,
}

/// Arguments of `get_trace`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct GetTrace {
    /// The trace id: 32 lowercase hex digits.
    trace_id: TraceId,
}

/// Arguments of `list_errors`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ListErrors {
    /// Start times of the spans; absent means any time.
    #[serde(default)]
    time: TimeRange,
    /// Only the spans of this agent.
    agent_id: Option<AgentId>,
    /// Spans per page, 1 to 1000 (default 20).
    limit: Option<u32>,
    /// `next_cursor` of the previous page.
    cursor: Option<String>,
}

/// Page size when a tool call gives none: small, as the answer goes into a model's context.
const DEFAULT_TOOL_LIMIT: u32 = 20;

/// Whether `root` holds only conditions `GET /v1/traces` takes, so any caller may run it.
fn listable(root: &SpanFilter) -> bool {
    let listed = SpanFilter {
        time: root.time,
        status: root.status,
        agent_id: root.agent_id.clone(),
        run_id: root.run_id.clone(),
        thread_id: root.thread_id.clone(),
        ..SpanFilter::default()
    };
    &listed == root
}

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
    fn parse(tool: ObserveTool, arguments: Value) -> Result<Self> {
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
                let found = if args.filter.has_span.is_none() && listable(&args.filter.root) {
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
fn parse<T: DeserializeOwned>(arguments: Value) -> Result<T> {
    serde_json::from_value(arguments)
        .map_err(|err| Error::invalid_input(format!("invalid arguments: {err}")).with_source(err))
}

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
        let tools = ObserveTool::ALL
            .into_iter()
            .map(ObserveTool::spec)
            .collect();
        std::future::ready(Ok(ListToolsResult::with_all_items(tools)))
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
        let call = ObserveCall::parse(tool, arguments)
            .map_err(|err| ErrorData::invalid_params(err.to_string(), None))?;
        let answer = tokio::select! {
            answer = self.call(call) => answer,
            () = context.ct.cancelled() => Err(Error::new(ErrorCode::Cancelled, "the call was cancelled")),
        };
        let result = match answer {
            Ok(value) => {
                let text = serde_json::to_string_pretty(&value).unwrap_or_default();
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
