//! Calls of the trace routes (RFC 0013, "HTTP routes"). Listings and reads answer only
//! the traces whose runs the caller owns; with authentication on, trace and span queries
//! and aggregations need the tenant's owner (`policy_denied` otherwise).

use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::observe::{
    AggregateQuery, AggregateResult, SpanFilter, SpanQueryRequest, TraceQueryRequest,
};
use krusta_core::page::{Page, PageRequest};
use krusta_core::trace::{SpanRecord, TraceId};
use krusta_core::{Error, Result};
use reqwest::Method;

use crate::{Client, page_query};

impl Client {
    /// `GET /v1/traces`: traces whose root span matches `root`, newest first.
    ///
    /// The route filters on the root's `agent_id`, `status`, `run_id`, `thread_id` and
    /// `time` only; any other condition is `invalid_input` before the request is sent
    /// (use [`Client::query_traces`] for those).
    ///
    /// ```no_run
    /// use krusta_client::Client;
    /// use krusta_core::id::AgentId;
    /// use krusta_core::observe::{SpanFilter, StatusFilter};
    /// use krusta_core::page::PageRequest;
    ///
    /// # async fn run() -> krusta_core::Result<()> {
    /// let client = Client::new("http://localhost:4111")?;
    /// // The failed traces of one agent.
    /// let root = SpanFilter {
    ///     agent_id: Some(AgentId::try_from("assistant")?),
    ///     status: Some(StatusFilter::Error),
    ///     ..SpanFilter::default()
    /// };
    /// let failed = client.list_traces(&root, &PageRequest::default()).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_traces(
        &self,
        root: &SpanFilter,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>> {
        let mut query = root_query(root)?;
        query.extend(page_query(page));
        let builder = self.request(Method::GET, "/v1/traces").query(&query);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/traces/{trace_id}`. `None` when it does not exist.
    pub async fn get_trace(&self, trace_id: &TraceId) -> Result<Option<TraceDetail>> {
        self.optional(self.request(Method::GET, &format!("/v1/traces/{trace_id}")))
            .await
    }

    /// `POST /v1/traces/query`: traces matching `request.filter`, newest first. A page
    /// can hold fewer than `limit` items while `next_cursor` is set; keep paging.
    pub async fn query_traces(&self, request: &TraceQueryRequest) -> Result<Page<TraceSummary>> {
        let builder = self.request(Method::POST, "/v1/traces/query").json(request);
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/spans/query`: spans matching `request.filter`, across traces, newest
    /// first by start time.
    pub async fn query_spans(&self, request: &SpanQueryRequest) -> Result<Page<SpanRecord>> {
        let builder = self.request(Method::POST, "/v1/spans/query").json(request);
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/traces/aggregate`: measures over the spans `query` selects, grouped and
    /// bucketed. `unsupported` when the server's store cannot aggregate.
    pub async fn aggregate_traces(&self, query: &AggregateQuery) -> Result<AggregateResult> {
        let builder = self
            .request(Method::POST, "/v1/traces/aggregate")
            .json(query);
        self.json(self.send(builder).await?).await
    }
}

/// Whether [`Client::list_traces`] takes `root`: `GET /v1/traces` filters only on the
/// root's `agent_id`, `status`, `run_id`, `thread_id` and `time`. Any other condition
/// needs [`Client::query_traces`], which answers only the tenant's owner.
///
/// ```
/// use krusta_client::lists_root;
/// use krusta_core::observe::{SpanFilter, StatusFilter};
/// use krusta_core::trace::SpanKind;
///
/// let failed = SpanFilter { status: Some(StatusFilter::Error), ..SpanFilter::default() };
/// assert!(lists_root(&failed));
/// let models = SpanFilter { kinds: vec![SpanKind::Model], ..SpanFilter::default() };
/// assert!(!lists_root(&models));
/// ```
#[must_use]
pub fn lists_root(root: &SpanFilter) -> bool {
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

/// The query string of `GET /v1/traces` for `root`, or `invalid_input` when `root` sets a
/// condition the route does not take ([`lists_root`]).
fn root_query(root: &SpanFilter) -> Result<Vec<(&'static str, String)>> {
    if !lists_root(root) {
        return Err(Error::invalid_input(
            "`GET /v1/traces` filters only on the root's agent_id, status, run_id, \
             thread_id and time; use query_traces for other conditions",
        ));
    }
    let mut query = Vec::new();
    if let Some(agent) = &root.agent_id {
        query.push(("agent_id", agent.to_string()));
    }
    if let Some(status) = root.status {
        let status = serde_json::to_value(status)
            .map_err(|err| Error::internal("could not encode a status").with_source(err))?;
        let Some(status) = status.as_str() else {
            return Err(Error::internal("a status did not encode as a string"));
        };
        query.push(("status", status.to_owned()));
    }
    if let Some(run) = &root.run_id {
        query.push(("run_id", run.to_string()));
    }
    if let Some(thread) = &root.thread_id {
        query.push(("thread_id", thread.to_string()));
    }
    if let Some(start) = root.time.start() {
        query.push(("start", start.to_string()));
    }
    if let Some(end) = root.time.end() {
        query.push(("end", end.to_string()));
    }
    Ok(query)
}

#[cfg(test)]
mod tests {
    use krusta_core::ErrorCode;
    use krusta_core::id::{AgentId, RunId, ThreadId};
    use krusta_core::observe::{DurationNanos, SpanFilter, StatusFilter, TimeRange};
    use krusta_core::trace::UnixNanos;

    use super::{lists_root, root_query};

    #[test]
    fn root_filters_become_query_parameters() {
        assert_eq!(root_query(&SpanFilter::default()).unwrap(), []);
        let run = RunId::generate();
        let root = SpanFilter {
            time: TimeRange::new(Some(UnixNanos(10)), Some(UnixNanos(20))).unwrap(),
            status: Some(StatusFilter::Error),
            agent_id: Some(AgentId::try_from("assistant").unwrap()),
            run_id: Some(run.clone()),
            thread_id: Some(ThreadId::try_from("t1").unwrap()),
            ..SpanFilter::default()
        };
        let query = root_query(&root).unwrap();
        assert_eq!(
            query,
            [
                ("agent_id", "assistant".to_owned()),
                ("status", "error".to_owned()),
                ("run_id", run.to_string()),
                ("thread_id", "t1".to_owned()),
                ("start", "10".to_owned()),
                ("end", "20".to_owned()),
            ]
        );
    }

    #[test]
    fn other_root_conditions_are_refused() {
        let root = SpanFilter {
            min_duration_nano: Some(DurationNanos(5)),
            ..SpanFilter::default()
        };
        assert!(!lists_root(&root));
        let err = root_query(&root).unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
}
