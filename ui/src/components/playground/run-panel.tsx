import { Link } from "@tanstack/react-router";
import { ChevronDown, ChevronRight } from "lucide-react";
import { useState, type ReactNode } from "react";
import type { AgentInfo, Usage } from "@/api/types";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { AssistantTurn } from "@/lib/chat";
import { runDuration, timelineSpans, type Timeline, type TimelineSpan } from "@/lib/playground-timeline";
import { formatDuration } from "@/lib/trace";
import { useNow } from "@/lib/use-now";
import { cn } from "@/lib/utils";
import { CodePanel } from "./code-block";
import type { RunTrace } from "./hooks";
import { StatusBadge, isLive } from "./status";

/** Tabs of the side panel. */
export type PanelTab = "run" | "config";

const SPAN_COLOR = {
  run: "bg-ember",
  model: "bg-[#7cb3ff]",
  tool: "bg-ok",
} as const satisfies Record<TimelineSpan["kind"], string>;

function SectionLabel({ children }: { children: ReactNode }) {
  return <div className="text-xs text-subtle">{children}</div>;
}

function Stat({ label, value }: { label: string; value: string }) {
  return (
    <div className="min-w-0 rounded-[10px] border border-border bg-[#121214] p-2.5">
      <div className="text-[11px] text-subtle">{label}</div>
      <div className="mt-[3px] truncate text-base font-semibold tabular-nums">{value}</div>
    </div>
  );
}

function totalTokens(usage: Usage | undefined): string {
  if (!usage) return "—";
  return String((usage.input_tokens ?? 0) + (usage.output_tokens ?? 0));
}

/** Live view of the latest run: duration, first token, tokens and its phases. */
function RunView({
  turn,
  timeline,
  trace,
  agent,
}: {
  turn: AssistantTurn | undefined;
  timeline: Timeline | undefined;
  trace: RunTrace;
  agent: AgentInfo | undefined;
}) {
  const live = turn !== undefined && isLive(turn.status) && timeline?.finished_at === undefined;
  const now = useNow(100, live);
  const spans = timeline ? timelineSpans(timeline, now) : [];
  const firstToken = timeline?.first_token_at;
  return (
    <div className="flex flex-col gap-[18px] p-4">
      {turn && timeline ? (
        <>
          <div className="grid grid-cols-3 gap-2">
            <Stat label="Duration" value={formatDuration(runDuration(timeline, now))} />
            <Stat
              label="First token"
              value={firstToken === undefined ? "—" : formatDuration(firstToken - timeline.started_at)}
            />
            <Stat label="Tokens" value={totalTokens(turn.usage)} />
          </div>
          <div className="flex flex-wrap items-center gap-2 text-xs text-subtle">
            <StatusBadge status={turn.status} />
            {turn.usage && (
              <span>
                {turn.usage.input_tokens ?? 0} in · {turn.usage.output_tokens ?? 0} out
              </span>
            )}
            <span className="grow" />
            {trace.type === "found" ? (
              <Link
                to="/traces/$traceId"
                params={{ traceId: trace.traceId }}
                className="text-ember-soft hover:text-[#ffb380]"
              >
                Open trace
              </Link>
            ) : (
              !live && (
                <span className="text-faint">
                  {trace.type === "missing" ? "No trace found" : "Looking for its trace…"}
                </span>
              )
            )}
          </div>
          <div className="flex flex-col gap-2.5">
            <SectionLabel>Spans</SectionLabel>
            {spans.map((span) => (
              <div key={span.key} className="grid grid-cols-[112px_1fr_52px] items-center gap-2 text-xs">
                <span
                  className="flex items-center gap-1.5 overflow-hidden whitespace-nowrap"
                  style={{ paddingLeft: `${span.depth * 12}px` }}
                >
                  <span
                    className={cn("size-1.5 shrink-0 rounded-[2px]", span.is_error ? "bg-error" : SPAN_COLOR[span.kind])}
                  />
                  <span className="truncate">{span.name}</span>
                </span>
                <span className="relative h-1.5 rounded-[3px] bg-muted">
                  <span
                    className={cn(
                      "absolute inset-y-0 rounded-[3px]",
                      span.is_error ? "bg-error" : SPAN_COLOR[span.kind],
                      span.live && "animate-pulse",
                    )}
                    style={{ left: `${span.offset}%`, width: `${span.width}%` }}
                  />
                </span>
                <span className="text-right font-mono text-[11px] text-subtle">
                  {span.live && span.kind !== "run" ? "live" : formatDuration(span.duration_ms)}
                </span>
              </div>
            ))}
            <p className="text-[11px] text-faint">
              Measured in this browser as events arrive. The trace has the server&apos;s timings.
            </p>
          </div>
        </>
      ) : (
        <p className="text-subtle">Send a message to see the run here: its phases, timings and token usage, live.</p>
      )}
      {agent && agent.tools.length > 0 && (
        <div className="flex flex-col gap-2 border-t border-border pt-3.5">
          <SectionLabel>Tools</SectionLabel>
          {agent.tools.map((tool) => (
            <div key={tool.name} className="flex flex-col">
              <span className="font-mono text-xs">{tool.name}</span>
              {tool.description && <span className="text-xs text-subtle">{tool.description}</span>}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

function SchemaToggle({ schema }: { schema: unknown }) {
  const [open, setOpen] = useState(false);
  const Chevron = open ? ChevronDown : ChevronRight;
  return (
    <>
      <button
        type="button"
        aria-expanded={open}
        className="flex items-center gap-1 self-start text-xs text-subtle hover:text-foreground"
        onClick={() => {
          setOpen(!open);
        }}
      >
        Input schema
        <Chevron className="size-3" aria-hidden />
      </button>
      {open && <CodePanel tabs={[{ label: "Input schema", value: schema }]} />}
    </>
  );
}

/** The agent as the server describes it, and this chat's thread. */
function ConfigView({ agentId, agent, threadId }: { agentId: string; agent: AgentInfo | undefined; threadId: string }) {
  return (
    <div className="flex flex-col gap-[18px] p-4">
      <div className="flex flex-col gap-1">
        <SectionLabel>Agent</SectionLabel>
        <span className="font-mono text-[13px]">{agentId}</span>
        {agent?.description && <p className="text-muted-foreground">{agent.description}</p>}
      </div>
      <div className="flex flex-col gap-1">
        <SectionLabel>Thread</SectionLabel>
        <span className="font-mono text-xs break-all text-soft">{threadId}</span>
        <span className="text-xs text-subtle">
          Resource <span className="font-mono">studio</span> · New chat starts a new thread.
        </span>
      </div>
      <div className="flex flex-col gap-2.5 border-t border-border pt-3.5">
        <SectionLabel>Tools</SectionLabel>
        {agent === undefined && <p className="text-subtle">Loading…</p>}
        {agent?.tools.length === 0 && <p className="text-subtle">This agent has no tools.</p>}
        {agent?.tools.map((tool) => (
          <div key={tool.name} className="flex flex-col gap-1 rounded-[10px] border border-border bg-[#121214] p-2.5">
            <span className="font-mono text-xs">{tool.name}</span>
            {tool.description && <span className="text-xs text-muted-foreground">{tool.description}</span>}
            <SchemaToggle schema={tool.input_schema} />
          </div>
        ))}
      </div>
    </div>
  );
}

const TRIGGER =
  "mb-0 h-7 rounded-[7px] border-0 px-2.5 py-0 text-xs text-subtle data-[state=active]:bg-accent data-[state=active]:text-foreground";

/** Right-hand panel: the latest run, live, and the agent's configuration. */
export function RunPanel({
  tab,
  onTabChange,
  agentId,
  agent,
  threadId,
  turn,
  timeline,
  trace,
}: {
  tab: PanelTab;
  onTabChange: (tab: PanelTab) => void;
  agentId: string;
  agent: AgentInfo | undefined;
  threadId: string;
  turn: AssistantTurn | undefined;
  timeline: Timeline | undefined;
  trace: RunTrace;
}) {
  return (
    <aside
      aria-label="Run inspector"
      className="flex w-[300px] shrink-0 flex-col overflow-y-auto border-l border-border bg-[#0e0e10] max-lg:hidden"
    >
      <Tabs
        value={tab}
        onValueChange={(value) => {
          onTabChange(value === "config" ? "config" : "run");
        }}
      >
        <TabsList className="gap-0.5 px-3 py-2.5">
          <TabsTrigger value="run" className={TRIGGER}>
            Run
          </TabsTrigger>
          <TabsTrigger value="config" className={TRIGGER}>
            Config
          </TabsTrigger>
        </TabsList>
        <TabsContent value="run">
          <RunView turn={turn} timeline={timeline} trace={trace} agent={agent} />
        </TabsContent>
        <TabsContent value="config">
          <ConfigView agentId={agentId} agent={agent} threadId={threadId} />
        </TabsContent>
      </Tabs>
    </aside>
  );
}
