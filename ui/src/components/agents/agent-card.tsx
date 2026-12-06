import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { Bot, Play, Plus } from "lucide-react";
import type { ReactNode } from "react";
import { listTraces } from "@/api/client";
import { useSuspendedRuns } from "@/api/queries";
import type { AgentInfo } from "@/api/types";
import { Badge, Chip } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { fillPage } from "@/lib/paging";
import { formatDuration } from "@/lib/trace";
import { agentStats, formatPercent } from "./stats";

/** How many recent traces the card looks at. */
const TRACE_SAMPLE = 100;

function IconTile({ children, large = false }: { children: ReactNode; large?: boolean }) {
  return (
    <span
      className={
        large
          ? "grid size-10 shrink-0 place-items-center rounded-lg border border-[#26262b] bg-muted"
          : "grid size-8 shrink-0 place-items-center rounded-lg border border-[#26262b] bg-muted"
      }
    >
      {children}
    </span>
  );
}

function Stat({ label, value, title }: { label: string; value: ReactNode; title?: string | undefined }) {
  return (
    <div title={title}>
      <div className="text-xs text-subtle">{label}</div>
      <div className="mt-0.5 font-semibold tabular-nums">{value}</div>
    </div>
  );
}

/** One bar per day, scaled to the busiest day; days the sample does not reach stay empty. */
function Sparkline({ perDay, sample }: { perDay: (number | null)[]; sample: number }) {
  const max = Math.max(1, ...perDay.map((n) => n ?? 0));
  const label = `Traces per day in the last ${sample}, over ${perDay.length} days: ${perDay
    .map((n) => (n === null ? "not sampled" : String(n)))
    .join(", ")}`;
  return (
    <div className="flex h-7 w-24 items-end gap-[3px]" role="img" aria-label={label} title={label}>
      {perDay.map((n, i) =>
        n === null ? (
          <span key={i} className="h-[8%] flex-1 rounded-[2px] border-t border-dashed border-subtle/40" />
        ) : (
          <span
            key={i}
            className="flex-1 rounded-[2px] bg-primary"
            style={{ height: `${Math.max(8, (n / max) * 100)}%`, opacity: n === 0 ? 0.35 : 1 }}
          />
        ),
      )}
    </div>
  );
}

/** Waiting runs of one agent, from the shared list. Nothing until the list is known. */
function StatusBadge({ agentId }: { agentId: string }) {
  const waiting = useSuspendedRuns(10_000);
  if (!waiting.isSuccess) return null;
  const count = waiting.data.items.filter((i) => i.run.target.agent_id === agentId).length;
  return count > 0 ? (
    <Badge tone="warn" dot>
      {count} waiting
    </Badge>
  ) : (
    <Badge tone="ok" dot>
      ready
    </Badge>
  );
}

function AgentStatsRow({ agentId }: { agentId: string }) {
  const traces = useQuery({
    queryKey: ["traces", "agent-stats", agentId],
    queryFn: ({ signal }) =>
      fillPage((cursor, limit) => listTraces({ agent_id: agentId, limit, cursor }, signal), TRACE_SAMPLE),
    refetchInterval: 30_000,
  });
  // Days are counted from when the traces were fetched, not from when the page opened.
  const stats = traces.data ? agentStats(traces.data.items, traces.dataUpdatedAt, traces.data.next_cursor !== undefined) : null;
  const dash = <span className="text-subtle">—</span>;
  const sample = stats ? `Over the last ${stats.count} traces` : undefined;
  return (
    <div className="mt-4 flex items-end justify-between gap-3 border-t border-border pt-3.5">
      <div className="flex gap-[18px]">
        <Stat
          label="Recent traces"
          value={stats ? stats.count : dash}
          title={`Up to the last ${TRACE_SAMPLE} traces`}
        />
        <Stat label="p50" value={stats?.p50Ms != null ? formatDuration(stats.p50Ms) : dash} title={sample} />
        <Stat label="Errors" value={stats?.errorRate != null ? formatPercent(stats.errorRate) : dash} title={sample} />
      </div>
      {stats && <Sparkline perDay={stats.perDay} sample={TRACE_SAMPLE} />}
    </div>
  );
}

/** One registered agent: status, tools, recent trace numbers and actions. */
export function AgentCard({ agent }: { agent: AgentInfo }) {
  return (
    <Card className="flex w-full flex-col p-4">
      <div className="flex items-center gap-2.5">
        <IconTile>
          <Bot className="size-4 text-ember" aria-hidden />
        </IconTile>
        <div className="min-w-0 grow">
          <h2 className="truncate text-sm font-semibold">{agent.id}</h2>
          <div className="font-mono text-[11px] text-subtle">
            {agent.tools.length === 1 ? "1 tool" : `${agent.tools.length} tools`}
          </div>
        </div>
        <StatusBadge agentId={agent.id} />
      </div>
      <p className="my-3 leading-normal text-muted-foreground">
        {agent.description ?? <span className="text-subtle">No description.</span>}
      </p>
      {agent.tools.length > 0 && (
        <div className="flex flex-wrap gap-1.5">
          {agent.tools.map((t) => (
            <Chip key={t.name} title={t.description}>
              {t.name}
            </Chip>
          ))}
        </div>
      )}
      <div className="grow" />
      <AgentStatsRow agentId={agent.id} />
      <div className="mt-3.5 flex gap-2">
        <Button asChild variant="secondary">
          <Link to="/agents/$agentId" params={{ agentId: agent.id }}>
            <Play aria-hidden />
            Open playground
          </Link>
        </Button>
        <Button asChild variant="ghost">
          <Link to="/traces" search={{ agent: agent.id }}>
            Traces
          </Link>
        </Button>
      </div>
    </Card>
  );
}

/** The dashed "add an agent" tile at the end of the grid. */
export function AddAgentCard() {
  return (
    <div className="flex min-h-[250px] w-full flex-col items-center justify-center gap-2.5 rounded-xl border border-dashed border-border p-4 text-center">
      <IconTile large>
        <Plus className="size-5 text-muted-foreground" aria-hidden />
      </IconTile>
      <div className="text-sm font-medium">Add an agent</div>
      <div className="max-w-[260px] leading-normal text-subtle">
        Register it with <code className="font-mono text-soft">Server::builder().agent(…)</code> and restart{" "}
        <code className="font-mono text-soft">krusta dev</code>.
      </div>
    </div>
  );
}
