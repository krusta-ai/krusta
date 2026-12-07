//! `krusta traces`: read the traces of a running server (RFC 0013, "Client and CLI").
//!
//! It calls the server's HTTP API through `krusta-client`, so it works with any Krusta
//! server, local or remote. The answer is printed as a table for a person or as the
//! server's JSON for scripts.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::IsTerminal as _;
use std::time::Duration;

use krusta_client::Client;
use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::observe::{
    AggregateQuery, AggregateResult, Dimension, GroupValue, Measure, NumericAgg,
};
use krusta_core::page::Page;
use krusta_core::trace::{SpanId, SpanRecord, SpanStatus, UnixNanos};
use krusta_core::{Error, Result};
use serde::Serialize;

use crate::args::{DEFAULT_SERVER, Format, TracesAction, TracesArgs};
use crate::io_error;

/// Environment variable holding the bearer token sent to the server.
const TOKEN_VAR: &str = "KRUSTA_API_KEY";
/// Environment variable naming the server when `--server` is absent.
const SERVER_VAR: &str = "KRUSTA_URL";

/// A set, non-empty environment variable.
fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// A client of `server` (`--server`), else `KRUSTA_URL`, else [`DEFAULT_SERVER`], with
/// `KRUSTA_API_KEY` as its bearer token when set.
pub(crate) fn client(server: Option<&str>) -> Result<Client> {
    let server = server
        .map(str::to_owned)
        .or_else(|| env(SERVER_VAR))
        .unwrap_or_else(|| DEFAULT_SERVER.to_owned());
    let client = Client::new(&server)?;
    match env(TOKEN_VAR) {
        Some(token) => client.with_token(&token),
        None => Ok(client),
    }
}

/// Runs one `krusta traces` command and prints its answer on stdout.
pub(crate) fn run(args: &TracesArgs) -> Result<()> {
    let client = client(args.server.as_deref())?;
    let format = args.format.unwrap_or_else(|| {
        if std::io::stdout().is_terminal() {
            Format::Table
        } else {
            Format::Json
        }
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(io_error("cannot start the async runtime"))?;
    let output = runtime.block_on(fetch(&client, &args.action, format));
    runtime.shutdown_timeout(Duration::from_secs(1));
    print!("{}", output?);
    Ok(())
}

/// Calls the server and renders its answer.
async fn fetch(client: &Client, action: &TracesAction, format: Format) -> Result<String> {
    match action {
        TracesAction::List { root, page } => {
            render(&client.list_traces(root, page).await?, format, trace_table)
        }
        TracesAction::Get(id) => {
            let trace = client
                .get_trace(id)
                .await?
                .ok_or_else(|| Error::not_found("trace", id.as_str()))?;
            render(&trace, format, span_table)
        }
        TracesAction::Query(request) => {
            render(&client.query_traces(request).await?, format, trace_table)
        }
        TracesAction::Aggregate(query) => {
            let result = client.aggregate_traces(query).await?;
            render(&result, format, |result| aggregate_table(query, result))
        }
    }
}

fn render<T: Serialize>(value: &T, format: Format, table: impl Fn(&T) -> String) -> Result<String> {
    match format {
        Format::Table => Ok(table(value)),
        Format::Json => serde_json::to_string_pretty(value)
            .map(|json| json + "\n")
            .map_err(|err| Error::internal("cannot write the answer as JSON").with_source(err)),
    }
}

/// A page of traces: one line each, then the cursor of the next page.
fn trace_table(page: &Page<TraceSummary>) -> String {
    let rows = page.items.iter().map(|trace| {
        vec![
            trace.trace_id.to_string(),
            utc(trace.start_time_unix_nano),
            duration(trace.start_time_unix_nano, trace.end_time_unix_nano),
            status(&trace.status),
            trace
                .agent_id
                .as_ref()
                .map_or_else(String::new, ToString::to_string),
            trace.span_count.to_string(),
            trace.error_count.to_string(),
            format!("{}/{}", trace.input_tokens, trace.output_tokens),
            trace.name.clone(),
        ]
    });
    let headers = [
        "TRACE",
        "START (UTC)",
        "DURATION",
        "STATUS",
        "AGENT",
        "SPANS",
        "ERRORS",
        "TOKENS IN/OUT",
        "NAME",
    ];
    let mut out = table(&headers, rows);
    if let Some(cursor) = &page.next_cursor {
        let _ = writeln!(out, "\nmore: --cursor {}", printable(cursor));
    }
    out
}

/// The spans of one trace, depth first: each span under its parent, siblings by start
/// time. A span whose parent is not in the trace starts a tree of its own.
fn span_table(trace: &TraceDetail) -> String {
    let start = trace
        .spans
        .iter()
        .map(|span| span.start_time_unix_nano)
        .min()
        .unwrap_or(UnixNanos(0));
    let rows = tree(&trace.spans).into_iter().map(|(depth, span)| {
        vec![
            span.span_id.to_string(),
            span.kind.as_str().to_owned(),
            format!("{}{}", "  ".repeat(depth), span.name),
            duration(start, span.start_time_unix_nano),
            duration(span.start_time_unix_nano, span.end_time_unix_nano),
            status(&span.status),
        ]
    });
    let mut out = table(&["SPAN", "KIND", "NAME", "AT", "DURATION", "STATUS"], rows);
    if trace.truncated {
        out.push_str("\n(truncated: the trace has more spans than one read returns)\n");
    }
    out
}

/// `spans` in depth-first order with their depth. Every span appears once, even in a
/// cycle of parents: the earliest span of the cycle is printed as a root and the others
/// under it.
fn tree(spans: &[SpanRecord]) -> Vec<(usize, &SpanRecord)> {
    let ids: HashSet<&SpanId> = spans.iter().map(|span| &span.span_id).collect();
    let mut children: HashMap<Option<&SpanId>, Vec<&SpanRecord>> = HashMap::new();
    for span in spans {
        let parent = span
            .parent_span_id
            .as_ref()
            .filter(|parent| ids.contains(parent));
        children.entry(parent).or_default().push(span);
    }
    for list in children.values_mut() {
        list.sort_by_key(|span| span.start_time_unix_nano);
    }
    let mut out = Vec::with_capacity(spans.len());
    let mut seen: HashSet<&SpanId> = HashSet::new();
    let mut roots: Vec<&SpanRecord> = children.get(&None).cloned().unwrap_or_default();
    let mut rest: Vec<&SpanRecord> = spans.iter().collect();
    rest.sort_by_key(|span| span.start_time_unix_nano);
    // The spans no root reaches (cycles) become roots after the real ones.
    roots.extend(rest);
    for root in roots {
        let mut stack = vec![(0, root)];
        while let Some((depth, span)) = stack.pop() {
            if !seen.insert(&span.span_id) {
                continue;
            }
            out.push((depth, span));
            if let Some(kids) = children.get(&Some(&span.span_id)) {
                stack.extend(kids.iter().rev().map(|kid| (depth + 1, *kid)));
            }
        }
    }
    out
}

/// One line per group: the group values, the bucket start, then the measures.
fn aggregate_table(query: &AggregateQuery, result: &AggregateResult) -> String {
    let mut headers: Vec<String> = query.group_by().iter().map(dimension_label).collect();
    let buckets = query.bucket_ms().is_some();
    if buckets {
        headers.push("BUCKET (UTC)".to_owned());
    }
    headers.extend(query.measures().iter().map(measure_label));
    let rows = result.rows.iter().map(|row| {
        let mut cells: Vec<String> = row
            .group
            .iter()
            .map(Option::as_ref)
            .map(group_value)
            .collect();
        if buckets {
            cells.push(row.bucket_start_ms.map_or_else(String::new, |ms| {
                u64::try_from(ms).map_or_else(
                    |_| ms.to_string(),
                    |ms| utc(UnixNanos(ms.saturating_mul(1_000_000))),
                )
            }));
        }
        cells.extend(
            row.values
                .iter()
                .map(|value| value.map_or_else(|| "-".to_owned(), number)),
        );
        cells
    });
    let headers: Vec<&str> = headers.iter().map(String::as_str).collect();
    let mut out = table(&headers, rows);
    if result.truncated {
        out.push_str("\n(truncated: more groups than the query's limit)\n");
    }
    out
}

/// The column name of a dimension, its attribute key as written.
fn dimension_label(dimension: &Dimension) -> String {
    match dimension {
        Dimension::Agent => "AGENT".to_owned(),
        Dimension::Model => "MODEL".to_owned(),
        Dimension::Provider => "PROVIDER".to_owned(),
        Dimension::Tool => "TOOL".to_owned(),
        Dimension::Kind => "KIND".to_owned(),
        Dimension::Status => "STATUS".to_owned(),
        Dimension::Name => "NAME".to_owned(),
        Dimension::Attribute { key } => key.as_str().to_owned(),
        // A dimension added after this CLI was built: its wire name.
        other => wire_type(other),
    }
}

/// The column name of a measure: `COUNT`, `DURATION P95`, `cost SUM`.
fn measure_label(measure: &Measure) -> String {
    match measure {
        Measure::Count => "COUNT".to_owned(),
        Measure::ErrorCount => "ERRORS".to_owned(),
        Measure::Duration { agg } => format!("DURATION {}", agg_label(*agg)),
        Measure::InputTokens { agg } => format!("INPUT TOKENS {}", agg_label(*agg)),
        Measure::OutputTokens { agg } => format!("OUTPUT TOKENS {}", agg_label(*agg)),
        Measure::Attribute { key, agg } => format!("{} {}", key.as_str(), agg_label(*agg)),
        other => wire_type(other),
    }
}

fn agg_label(agg: NumericAgg) -> String {
    match agg {
        NumericAgg::Sum => "SUM".to_owned(),
        NumericAgg::Avg => "AVG".to_owned(),
        NumericAgg::Min => "MIN".to_owned(),
        NumericAgg::Max => "MAX".to_owned(),
        NumericAgg::Percentile { p } => format!("P{}", p.get()),
        other => wire_type(&other),
    }
}

/// The `type` tag of a value the CLI does not know, upper-cased.
fn wire_type<T: Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.get("type")?.as_str().map(str::to_uppercase))
        .unwrap_or_else(|| "?".to_owned())
}

fn group_value(value: Option<&GroupValue>) -> String {
    match value {
        None => "-".to_owned(),
        Some(GroupValue::String(text)) => text.clone(),
        Some(GroupValue::Number(number)) => number.to_string(),
        Some(GroupValue::Bool(flag)) => flag.to_string(),
    }
}

/// A measure: integral values without decimals, others with up to 3.
fn number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 9e15 {
        format!("{value:.0}")
    } else {
        let text = format!("{value:.3}");
        text.trim_end_matches('0').trim_end_matches('.').to_owned()
    }
}

fn status(status: &SpanStatus) -> String {
    match status {
        SpanStatus::Unset => "unset".to_owned(),
        SpanStatus::Ok => "ok".to_owned(),
        SpanStatus::Error { .. } => "error".to_owned(),
    }
}

/// `end - start` in a short unit: `850ns`, `12.3µs`, `45.6ms`, `7.89s`.
fn duration(start: UnixNanos, end: UnixNanos) -> String {
    let nanos = end.0.saturating_sub(start.0);
    #[expect(
        clippy::cast_precision_loss,
        reason = "a duration for a person: three significant digits"
    )]
    let value = nanos as f64;
    // Each unit up to the value that would round to 1000 of it.
    match nanos {
        0..1_000 => format!("{nanos}ns"),
        1_000..999_950 => format!("{:.1}µs", value / 1e3),
        999_950..999_950_000 => format!("{:.1}ms", value / 1e6),
        _ => format!("{:.2}s", value / 1e9),
    }
}

/// `time` as `YYYY-MM-DD HH:MM:SS.mmm` in UTC.
fn utc(time: UnixNanos) -> String {
    let millis = time.0 / 1_000_000;
    let (secs, millis) = (millis / 1000, millis % 1000);
    let (days, secs) = (secs / 86_400, secs % 86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{millis:03}",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60
    )
}

/// The proleptic Gregorian date of `days` since 1970-01-01 (Howard Hinnant's algorithm,
/// for non-negative days).
const fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
    (year, month, day)
}

/// `text` with control characters escaped, so values from the server (span names,
/// attributes) cannot move the cursor or break a line of the table.
fn printable(text: &str) -> String {
    if text.chars().any(char::is_control) {
        text.chars()
            .map(|c| {
                if c.is_control() {
                    c.escape_debug().to_string()
                } else {
                    c.to_string()
                }
            })
            .collect()
    } else {
        text.to_owned()
    }
}

/// Left-aligned columns two spaces apart; `(none)` without rows.
fn table(headers: &[&str], rows: impl Iterator<Item = Vec<String>>) -> String {
    let rows: Vec<Vec<String>> = rows
        .map(|row| row.into_iter().map(|cell| printable(&cell)).collect())
        .collect();
    if rows.is_empty() {
        return "(none)\n".to_owned();
    }
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut out = String::new();
    let lines = std::iter::once(headers.iter().map(|h| (*h).to_owned()).collect()).chain(rows);
    for line in lines {
        let cells: Vec<String> = line
            .iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        out.push_str(cells.join("  ").trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use krusta_core::observe::{AggregateRow, Dimension, Measure};
    use krusta_core::trace::{SpanKind, TraceId};

    use super::*;

    #[test]
    fn times_are_printed_in_utc() {
        assert_eq!(utc(UnixNanos(0)), "1970-01-01 00:00:00.000");
        // 2026-12-07 06:30:15.250 UTC.
        assert_eq!(
            utc(UnixNanos(1_796_625_015_250_000_000)),
            "2026-12-07 06:30:15.250"
        );
        // A leap day.
        assert_eq!(
            utc(UnixNanos(951_782_400_000_000_000)),
            "2000-02-29 00:00:00.000"
        );
    }

    #[test]
    fn durations_pick_a_unit() {
        let d = |nanos: u64| duration(UnixNanos(10), UnixNanos(10 + nanos));
        assert_eq!(d(850), "850ns");
        assert_eq!(d(12_340), "12.3µs");
        assert_eq!(d(45_600_000), "45.6ms");
        assert_eq!(d(7_890_000_000), "7.89s");
        assert_eq!(duration(UnixNanos(10), UnixNanos(5)), "0ns");
        assert_eq!(d(999_949), "999.9µs");
        assert_eq!(d(999_950), "1.0ms");
        assert_eq!(d(999_950_000), "1.00s");
    }

    fn span(id: u64, parent: Option<u64>, start: u64) -> SpanRecord {
        SpanRecord {
            trace_id: TraceId::from_u128(1),
            span_id: SpanId::from_u64(id),
            parent_span_id: parent.map(SpanId::from_u64),
            name: format!("s{id}"),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(start + 2_000_000),
            status: SpanStatus::Ok,
            attributes: serde_json::Map::new(),
        }
    }

    #[test]
    fn spans_are_printed_depth_first() {
        // Two children of the root; the first child's own child starts after the second
        // child, and still prints under the first.
        let trace = TraceDetail {
            trace_id: TraceId::from_u128(1),
            spans: vec![
                span(4, Some(2), 40),
                span(3, Some(1), 30),
                span(1, None, 10),
                span(2, Some(1), 20),
                // A parent outside the trace: a root of its own.
                span(5, Some(9), 50),
            ],
            truncated: false,
        };
        let names: Vec<String> = tree(&trace.spans)
            .into_iter()
            .map(|(depth, span)| format!("{}{}", "-".repeat(depth), span.name))
            .collect();
        assert_eq!(names, ["s1", "-s2", "--s4", "-s3", "s5"]);
        let out = span_table(&trace);
        assert!(out.contains("agent      s4"), "{out}");
    }

    #[test]
    fn cycles_of_parents_still_print_every_span() {
        let spans = vec![span(1, Some(2), 10), span(2, Some(1), 20)];
        let names: Vec<&str> = tree(&spans)
            .into_iter()
            .map(|(_, s)| s.name.as_str())
            .collect();
        assert_eq!(names, ["s1", "s2"]);
    }

    #[test]
    fn control_characters_are_escaped_in_tables() {
        let out = table(
            &["NAME"],
            std::iter::once(vec!["a\u{1b}[2Jb\nc".to_owned()]),
        );
        assert_eq!(out, "NAME\na\\u{1b}[2Jb\\nc\n");
    }

    #[test]
    fn aggregations_name_their_columns() {
        let query: AggregateQuery = serde_json::from_value(serde_json::json!({
            "time": {"start_unix_nano": "0", "end_unix_nano": "100"},
            "measures": [
                {"type": "count"},
                {"type": "duration", "agg": {"type": "percentile", "p": 95}},
                {"type": "attribute", "key": "gen_ai.usage.cost", "agg": {"type": "sum"}},
            ],
            "group_by": [{"type": "kind"}, {"type": "attribute", "key": "tenant.Plan"}],
        }))
        .unwrap();
        assert_eq!(query.measures()[0], Measure::Count);
        assert_eq!(query.group_by()[0], Dimension::Kind);
        let result = AggregateResult {
            rows: vec![AggregateRow {
                bucket_start_ms: None,
                group: vec![Some(GroupValue::String("model".into())), None],
                values: vec![Some(3.0), Some(1_234.5), Some(0.125)],
            }],
            truncated: false,
        };
        let out = aggregate_table(&query, &result);
        let lines: Vec<Vec<&str>> = out
            .lines()
            .map(|line| {
                line.split("  ")
                    .map(str::trim)
                    .filter(|c| !c.is_empty())
                    .collect()
            })
            .collect();
        assert_eq!(
            lines,
            [
                vec![
                    "KIND",
                    "tenant.Plan",
                    "COUNT",
                    "DURATION P95",
                    "gen_ai.usage.cost SUM"
                ],
                vec!["model", "-", "3", "1234.5", "0.125"],
            ]
        );
    }

    #[test]
    fn empty_answers_say_so() {
        let page = Page::<TraceSummary> {
            items: Vec::new(),
            next_cursor: None,
        };
        assert_eq!(trace_table(&page), "(none)\n");
    }
}
