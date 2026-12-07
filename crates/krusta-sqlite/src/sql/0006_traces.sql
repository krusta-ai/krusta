-- Trace storage (RFC 0013). Times are nanoseconds since the Unix epoch, at most i64::MAX.
-- `record` is the whole span as JSON; the other columns are copies of its fields that
-- filters and sorts read. `seq` numbers the spans of a trace in the order they were first
-- written, for the root tie rule.
CREATE TABLE krusta_spans (
    tenant_id      TEXT NOT NULL,
    trace_id       TEXT NOT NULL,
    span_id        TEXT NOT NULL,
    seq            INTEGER NOT NULL,
    parent_span_id TEXT,
    name           TEXT NOT NULL,
    kind           TEXT NOT NULL,
    status         TEXT NOT NULL,
    start_ns       INTEGER NOT NULL,
    end_ns         INTEGER NOT NULL,
    duration_ns    INTEGER NOT NULL,
    agent_id       TEXT,
    model          TEXT,
    provider       TEXT,
    tool           TEXT,
    run_id         TEXT,
    thread_id      TEXT,
    project_id     TEXT,
    input_tokens   INTEGER,
    output_tokens  INTEGER,
    attributes     TEXT NOT NULL,
    record         TEXT NOT NULL,
    PRIMARY KEY (tenant_id, trace_id, span_id)
) STRICT;

CREATE INDEX krusta_spans_start ON krusta_spans (tenant_id, start_ns DESC, trace_id, span_id);
CREATE INDEX krusta_spans_agent ON krusta_spans (tenant_id, agent_id, start_ns);
CREATE INDEX krusta_spans_model ON krusta_spans (tenant_id, model, start_ns);
CREATE INDEX krusta_spans_run ON krusta_spans (tenant_id, run_id);

-- One row per trace: its root span and its summary (a `TraceSummary` as JSON),
-- recomputed on every write to the trace. `truncated` is 1 once a span was dropped
-- because the trace held 10 000 spans.
CREATE TABLE krusta_traces (
    tenant_id    TEXT NOT NULL,
    trace_id     TEXT NOT NULL,
    root_span_id TEXT NOT NULL,
    start_ns     INTEGER NOT NULL,
    summary      TEXT NOT NULL,
    truncated    INTEGER NOT NULL CHECK (truncated IN (0, 1)),
    PRIMARY KEY (tenant_id, trace_id)
) STRICT;

CREATE INDEX krusta_traces_start ON krusta_traces (tenant_id, start_ns DESC, trace_id);
-- `prune` crosses tenants.
CREATE INDEX krusta_traces_prune ON krusta_traces (start_ns, tenant_id, trace_id);
