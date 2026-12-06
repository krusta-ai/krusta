import { useQuery } from "@tanstack/react-query";
import { Link, Navigate } from "@tanstack/react-router";
import { listAgents } from "@/api/client";
import { ErrorNotice } from "@/components/common";
import { EmptyState, PageBody, TopBar } from "@/components/page";
import { getLastAgent } from "@/lib/last-agent";

/** `/playground`: opens the last used agent, or the first one. */
export function PlaygroundIndexPage() {
  const agents = useQuery({ queryKey: ["agents"], queryFn: ({ signal }) => listAgents(signal) });
  const items = agents.data?.items ?? [];
  const last = getLastAgent();
  const target = items.find((a) => a.id === last) ?? items[0];
  if (target) return <Navigate to="/agents/$agentId" params={{ agentId: target.id }} replace />;
  return (
    <>
      <TopBar crumbs={<span>Playground</span>} />
      <PageBody>
        {agents.isError && <ErrorNotice error={agents.error} />}
        {agents.isPending && <p className="text-subtle">Loading agents…</p>}
        {agents.isSuccess && (
          <EmptyState title="No agents to chat with yet.">
            Register one with <code className="font-mono">Server::builder().agent(…)</code>, then come back.{" "}
            <Link to="/agents" className="text-ember-soft">
              Agents
            </Link>
          </EmptyState>
        )}
      </PageBody>
    </>
  );
}
