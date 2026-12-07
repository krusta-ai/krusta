-- Trace storage (RFC 0013), trace version 1. Times are nanoseconds since the Unix epoch,
-- at most 2^63 - 1. Ids use the "C" collation, so ties sort byte by byte on every server.
-- `record` is the whole span, as `json` so it reads back exactly as written (`jsonb`
-- rewrites numbers); the other columns copy its fields for filters, sorts and
-- aggregation. `seq` numbers the spans of a trace in the order they were first written,
-- for the root tie rule.
CREATE TABLE IF NOT EXISTS krusta_spans (
    tenant_id      TEXT COLLATE "C" NOT NULL,
    trace_id       TEXT COLLATE "C" NOT NULL,
    span_id        TEXT COLLATE "C" NOT NULL,
    seq            BIGINT NOT NULL,
    parent_span_id TEXT COLLATE "C",
    name           TEXT NOT NULL,
    kind           TEXT NOT NULL,
    status         TEXT NOT NULL,
    start_ns       BIGINT NOT NULL,
    end_ns         BIGINT NOT NULL,
    duration_ns    BIGINT NOT NULL,
    agent_id       TEXT,
    model          TEXT,
    provider       TEXT,
    tool           TEXT,
    run_id         TEXT,
    thread_id      TEXT,
    project_id     TEXT,
    input_tokens   BIGINT,
    output_tokens  BIGINT,
    attributes     JSONB NOT NULL,
    record         JSON NOT NULL,
    PRIMARY KEY (tenant_id, trace_id, span_id)
);

CREATE INDEX IF NOT EXISTS krusta_spans_start
    ON krusta_spans (tenant_id, start_ns DESC, trace_id, span_id);
CREATE INDEX IF NOT EXISTS krusta_spans_agent ON krusta_spans (tenant_id, agent_id, start_ns);
CREATE INDEX IF NOT EXISTS krusta_spans_model ON krusta_spans (tenant_id, model, start_ns);
CREATE INDEX IF NOT EXISTS krusta_spans_run ON krusta_spans (tenant_id, run_id);

-- One row per trace: its root span and its summary (a `TraceSummary`), recomputed on
-- every write to the trace. Writers of a trace lock this row first, so they are
-- serialized with each other and with `prune`. `truncated` is set once a span was dropped because the trace
-- held 10 000 spans.
CREATE TABLE IF NOT EXISTS krusta_traces (
    tenant_id    TEXT COLLATE "C" NOT NULL,
    trace_id     TEXT COLLATE "C" NOT NULL,
    root_span_id TEXT COLLATE "C" NOT NULL,
    start_ns     BIGINT NOT NULL,
    summary      JSONB NOT NULL,
    truncated    BOOLEAN NOT NULL,
    PRIMARY KEY (tenant_id, trace_id)
);

CREATE INDEX IF NOT EXISTS krusta_traces_start
    ON krusta_traces (tenant_id, start_ns DESC, trace_id);
-- `prune` crosses tenants.
CREATE INDEX IF NOT EXISTS krusta_traces_prune
    ON krusta_traces (start_ns, tenant_id, trace_id);
