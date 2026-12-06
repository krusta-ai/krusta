import { useQuery } from "@tanstack/react-query";
import { Search } from "lucide-react";
import { useState } from "react";
import { listAgents } from "@/api/client";
import { AddAgentCard, AgentCard } from "@/components/agents/agent-card";
import { ErrorNotice } from "@/components/common";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { Input } from "@/components/ui/input";

/** Agents registered in the app; each opens a playground. */
export function AgentsPage() {
  const agents = useQuery({ queryKey: ["agents"], queryFn: ({ signal }) => listAgents(signal) });
  const [search, setSearch] = useState("");
  const needle = search.trim().toLowerCase();
  const items = agents.data?.items ?? [];
  const shown = needle
    ? items.filter(
        (a) =>
          a.id.toLowerCase().includes(needle) ||
          (a.description?.toLowerCase().includes(needle) ?? false) ||
          a.tools.some((t) => t.name.toLowerCase().includes(needle)),
      )
    : items;

  return (
    <>
      <TopBar crumbs={<span>Agents</span>}>
        <label className="relative inline-flex w-60 max-w-full items-center">
          <Search className="pointer-events-none absolute left-2.5 size-3.5 text-subtle" aria-hidden />
          <span className="sr-only">Search agents</span>
          <Input
            type="search"
            placeholder="Search agents"
            className="pl-8"
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
            }}
          />
        </label>
      </TopBar>
      <PageBody>
        <PageTitle
          title="Agents"
          subtitle={
            agents.isSuccess
              ? `${items.length === 1 ? "1 agent" : `${items.length} agents`} registered on this server.`
              : "Agents registered on this server."
          }
        />
        {agents.isPending && <p className="text-subtle">Loading agents…</p>}
        {agents.isError && <ErrorNotice error={agents.error} />}
        {agents.isSuccess && items.length > 0 && shown.length === 0 && (
          <EmptyState title={`No agent matches “${search.trim()}”.`} />
        )}
        {agents.isSuccess && (
          <ul className="grid grid-cols-[repeat(auto-fill,minmax(320px,1fr))] gap-4">
            {shown.map((agent) => (
              <li key={agent.id} className="flex">
                <AgentCard agent={agent} />
              </li>
            ))}
            {!needle && (
              <li className="flex">
                <AddAgentCard />
              </li>
            )}
          </ul>
        )}
      </PageBody>
    </>
  );
}
