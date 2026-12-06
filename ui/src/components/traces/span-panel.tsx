import { AlertTriangle, Braces } from "lucide-react";
import type { SpanRecord } from "@/api/types";
import { SpanBadge } from "@/components/common";
import { Chip } from "@/components/ui/badge";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { durationMs, formatDuration } from "@/lib/trace";
import { ATTR, attrString, spanUsage } from "@/lib/traces";
import { JsonCode } from "./json-code";
import { DetailRow, formatCount, KindBadge } from "./parts";

/** The selected span: summary, GenAI fields and raw attributes. */
export function SpanPanel({ span, traceStart }: { span: SpanRecord; traceStart: string }) {
  const duration = durationMs(span.start_time_unix_nano, span.end_time_unix_nano);
  const offset = durationMs(traceStart, span.start_time_unix_nano);
  const attributes = span.attributes ?? {};
  const count = Object.keys(attributes).length;
  const usage = spanUsage(span);
  const model = attrString(span, ATTR.model);
  const provider = attrString(span, ATTR.provider);
  const tool = attrString(span, ATTR.toolName);
  const callId = attrString(span, ATTR.toolCallId);
  const agent = attrString(span, ATTR.agent);
  const runId = attrString(span, ATTR.runId);
  const conversation = attrString(span, ATTR.conversation);

  return (
    <aside
      aria-label="Span detail"
      className="min-w-0 flex-[1_1_380px] overflow-hidden rounded-xl border border-border bg-card"
    >
      <Tabs defaultValue="overview">
        <div className="px-4 pt-3.5">
          <div className="flex items-center gap-2">
            <KindBadge kind={span.kind} />
            <span className="min-w-0 truncate text-sm font-semibold">{span.name}</span>
            <span className="grow" />
            <SpanBadge status={span.status} />
          </div>
          <div className="mt-1.5 text-subtle">
            {formatDuration(duration)} · started at +{formatDuration(offset)}
          </div>
          <TabsList className="mt-2.5 gap-5 px-0">
            <TabsTrigger value="overview" className="h-10 px-0.5 py-0">
              Overview
            </TabsTrigger>
            <TabsTrigger value="attributes" className="h-10 px-0.5 py-0">
              Attributes <span className="ml-1 text-subtle">{count}</span>
            </TabsTrigger>
          </TabsList>
        </div>
        <TabsContent value="overview" className="flex flex-col gap-2.5 px-4 py-3.5">
          {span.status.type === "error" && (
            <div className="flex items-start gap-2 rounded-[10px] border border-error/35 bg-error/10 px-3 py-2">
              <AlertTriangle className="mt-0.5 size-3.5 shrink-0 text-error" aria-hidden />
              <span>{span.status.message}</span>
            </div>
          )}
          {(model ?? tool) && (
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-xs text-subtle">{tool ? "Tool" : "Model"}</span>
              <Chip>{tool ?? model}</Chip>
              {provider && <span className="text-xs text-subtle">via {provider}</span>}
            </div>
          )}
          <div className="mt-1">
            {usage && (
              <>
                <DetailRow label="Input tokens">{formatCount(usage.input)}</DetailRow>
                <DetailRow label="Output tokens">{formatCount(usage.output)}</DetailRow>
              </>
            )}
            {callId && <DetailRow label="Tool call id">{callId}</DetailRow>}
            {agent && <DetailRow label="Agent">{agent}</DetailRow>}
            {runId && <DetailRow label="Run id">{runId}</DetailRow>}
            {conversation && <DetailRow label="Thread id">{conversation}</DetailRow>}
            <DetailRow label="Duration">{formatDuration(duration)}</DetailRow>
            <DetailRow label="Span id">{span.span_id}</DetailRow>
            {span.parent_span_id && <DetailRow label="Parent span id">{span.parent_span_id}</DetailRow>}
          </div>
        </TabsContent>
        <TabsContent value="attributes" className="px-4 py-3.5">
          {count === 0 ? (
            <p className="text-subtle">This span has no attributes.</p>
          ) : (
            <JsonCodeFrame value={attributes} />
          )}
        </TabsContent>
      </Tabs>
    </aside>
  );
}

function JsonCodeFrame({ value }: { value: Record<string, unknown> }) {
  return (
    <JsonCode
      title={
        <>
          <Braces className="size-3" aria-hidden /> attributes
        </>
      }
      value={value}
    />
  );
}
