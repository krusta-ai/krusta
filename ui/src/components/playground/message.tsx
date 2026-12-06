import { Link } from "@tanstack/react-router";
import { Bot, ChevronDown, ChevronRight, Lightbulb, PauseCircle, Scan, Wrench, type LucideIcon } from "lucide-react";
import { useState, type ReactNode } from "react";
import { ApiError } from "@/api/client";
import { ErrorNotice } from "@/components/common";
import { Badge } from "@/components/ui/badge";
import type { AssistantPart, AssistantTurn } from "@/lib/chat";
import { toolDuration, type Timeline } from "@/lib/playground-timeline";
import { formatDuration } from "@/lib/trace";
import { CodePanel } from "./code-block";
import { StatusBadge, isLive } from "./status";

/** A message typed by the user, right-aligned. */
export function UserMessage({ text }: { text: string }) {
  return (
    <div className="max-w-[75%] self-end rounded-[14px] bg-accent px-[13px] py-[9px] text-sm leading-normal break-words whitespace-pre-wrap">
      {text}
    </div>
  );
}

type ToolPart = Extract<AssistantPart, { type: "tool" }>;

/** A part with the index of its reasoning phase (for reasoning parts). */
interface Indexed {
  part: AssistantPart;
  reasoning: number;
}

/** Consecutive parts that are not text form one activity group (reasoning, tools, events). */
function groupParts(parts: AssistantPart[]): ({ type: "text"; text: string; last: boolean } | { type: "activity"; items: Indexed[] })[] {
  const groups: ({ type: "text"; text: string; last: boolean } | { type: "activity"; items: Indexed[] })[] = [];
  let reasoning = 0;
  parts.forEach((part, i) => {
    if (part.type === "text") {
      groups.push({ type: "text", text: part.text, last: i === parts.length - 1 });
      return;
    }
    const item = { part, reasoning: part.type === "reasoning" ? reasoning++ : -1 };
    const last = groups.at(-1);
    if (last?.type === "activity") last.items.push(item);
    else groups.push({ type: "activity", items: [item] });
  });
  return groups;
}

/** An assistant turn: activity rows, streamed text, status and usage. */
export function AssistantMessage({
  turn,
  timeline,
  traceId,
}: {
  turn: AssistantTurn;
  timeline: Timeline | undefined;
  traceId: string | undefined;
}) {
  const live = isLive(turn.status);
  const groups = groupParts(turn.parts);
  const usage = turn.usage;
  return (
    <div className="flex gap-3">
      <span className="grid size-[26px] shrink-0 place-items-center rounded-[7px] border border-[#26262b] bg-accent">
        <Bot className="size-3.5 text-ember" strokeWidth={2} aria-hidden />
      </span>
      <div className="flex min-w-0 grow flex-col gap-2">
        {turn.parts.length === 0 && live && <p className="animate-pulse pt-1 text-[12.5px] text-subtle">Thinking…</p>}
        {groups.map((group, i) =>
          group.type === "text" ? (
            <div key={i} className="text-sm leading-[1.65] break-words whitespace-pre-wrap text-foreground">
              {group.text}
              {live && group.last && (
                <span className="ml-0.5 inline-block h-[15px] w-[7px] animate-pulse bg-ember align-[-2px]" aria-hidden />
              )}
            </div>
          ) : (
            <div key={i} className="flex flex-col gap-1.5 text-[12.5px] text-muted-foreground">
              {group.items.map((item, j) => (
                <ActivityItem
                  key={j}
                  item={item}
                  timeline={timeline}
                  live={live && i === groups.length - 1 && j === group.items.length - 1}
                />
              ))}
            </div>
          ),
        )}
        {turn.error && <ErrorNotice error={new ApiError(-1, turn.error, turn.error.message)} />}
        <div className="flex flex-wrap items-center gap-2.5 text-xs text-subtle">
          <StatusBadge status={turn.status} />
          {turn.run_id && <span className="font-mono">{turn.run_id}</span>}
          {usage && (
            <span>
              {usage.input_tokens ?? 0} in · {usage.output_tokens ?? 0} out
            </span>
          )}
          {traceId && (
            <Link to="/traces/$traceId" params={{ traceId }} className="text-ember-soft hover:text-[#ffb380]">
              View trace
            </Link>
          )}
        </div>
      </div>
    </div>
  );
}

function ActivityItem({ item, timeline, live }: { item: Indexed; timeline: Timeline | undefined; live: boolean }) {
  const { part } = item;
  switch (part.type) {
    case "text":
      return null;
    case "reasoning": {
      const phase = timeline?.reasoning[item.reasoning];
      const label = live
        ? "Reasoning…"
        : phase
          ? `Reasoned for ${formatDuration(phase.end - phase.start)}`
          : "Reasoning";
      return (
        <Expandable icon={Lightbulb} summary={<span>{label}</span>}>
          <p className="border-l-2 border-border pl-3 text-[13px] leading-relaxed whitespace-pre-wrap text-subtle">
            {part.text}
          </p>
        </Expandable>
      );
    }
    case "tool":
      return <ToolCall part={part} duration={toolDuration(timeline, part.call_id)} />;
    case "suspended":
      return <Suspended reason={part.reason} payload={part.payload} />;
    case "event":
      return (
        <Expandable
          icon={Scan}
          summary={
            <>
              <span>
                Event <span className="font-mono text-foreground">{part.event_type}</span>
              </span>
              <span className="text-subtle">unknown type, shown as JSON</span>
            </>
          }
        >
          <CodePanel tabs={[{ label: "Event", value: part.raw }]} />
        </Expandable>
      );
  }
}

/** A one-line activity row that opens to show details below it. */
function Expandable({
  icon: Icon,
  summary,
  children,
  defaultOpen = false,
}: {
  icon: LucideIcon;
  summary: ReactNode;
  children: ReactNode;
  defaultOpen?: boolean;
}) {
  const [open, setOpen] = useState(defaultOpen);
  const Chevron = open ? ChevronDown : ChevronRight;
  return (
    <>
      <button
        type="button"
        aria-expanded={open}
        className="flex items-center gap-2 self-start rounded-md text-left hover:text-foreground"
        onClick={() => {
          setOpen(!open);
        }}
      >
        <Icon className="size-3.5 shrink-0" strokeWidth={2} aria-hidden />
        {summary}
        <Chevron className="size-3 shrink-0" strokeWidth={2} aria-hidden />
      </button>
      {open && <div className="ml-[22px]">{children}</div>}
    </>
  );
}

function ToolCall({ part, duration }: { part: ToolPart; duration: number | undefined }) {
  const state = part.result ? (part.result.is_error ? "error" : "ok") : "running";
  return (
    <Expandable
      icon={Wrench}
      summary={
        <>
          <span>
            Called <span className="font-mono text-foreground">{part.name}</span>
          </span>
          {duration !== undefined && <span className="text-subtle">{formatDuration(duration)}</span>}
          {state === "running" ? (
            <Badge tone="brand" dot live className="text-[11px] leading-[18px]">
              running
            </Badge>
          ) : (
            <Badge tone={state} className="text-[11px] leading-[18px] font-normal">
              {state}
            </Badge>
          )}
        </>
      }
    >
      <CodePanel
        tabs={[
          { label: "Arguments", value: part.arguments },
          part.result?.is_error
            ? { label: "Error", value: part.result.output, tone: "error" }
            : { label: "Output", value: part.result?.output, placeholder: part.result ? undefined : "Waiting for the tool…" },
        ]}
      />
    </Expandable>
  );
}

function Suspended({ reason, payload }: { reason: string; payload: unknown }) {
  const approval = reason === "tool_approval";
  return (
    <div className="flex flex-col gap-2 rounded-xl border border-warn/30 bg-warn/8 px-3.5 py-3 text-[13px]">
      <div className="flex items-start gap-2.5">
        <PauseCircle className="mt-0.5 size-4 shrink-0 text-warn" aria-hidden />
        <div className="flex flex-col gap-0.5">
          <strong className="font-medium text-foreground">
            {approval ? "Waiting for approval" : <>Run suspended: <span className="font-mono">{reason}</span></>}
          </strong>
          <span className="text-muted-foreground">
            {approval
              ? "A tool call needs a decision before the run can go on."
              : "The run waits to be resumed."}
          </span>
          {approval && (
            <Link to="/approvals" className="mt-1 self-start text-ember-soft hover:text-[#ffb380]">
              Review in Approvals
            </Link>
          )}
        </div>
      </div>
      {payload !== null && <CodePanel tabs={[{ label: "Payload", value: payload }]} />}
    </div>
  );
}
