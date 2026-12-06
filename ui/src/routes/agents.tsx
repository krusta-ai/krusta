import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { listAgents } from "../api/client";
import { ErrorNotice } from "../components/common";

/** Agents registered in the app; each opens a playground. */
export function AgentsPage() {
  const agents = useQuery({ queryKey: ["agents"], queryFn: ({ signal }) => listAgents(signal) });
  return (
    <section className="page">
      <header className="page-header">
        <h1>Agents</h1>
        <p className="muted">Pick an agent to chat with it. Its runs show up in Traces when the server exports them.</p>
      </header>
      {agents.isPending && <p className="muted">Loading agents…</p>}
      {agents.isError && <ErrorNotice error={agents.error} />}
      {agents.isSuccess && agents.data.items.length === 0 && (
        <div className="empty">
          <p>No agents are registered yet.</p>
          <p className="muted">
            Add one with <code>Server::builder().agent(…)</code> and restart <code>krusta dev</code>.
          </p>
        </div>
      )}
      <ul className="cards">
        {agents.data?.items.map((agent) => (
          <li key={agent.id}>
            <Link to="/agents/$agentId" params={{ agentId: agent.id }} className="card">
              <h2>{agent.id}</h2>
              {agent.description && <p className="muted">{agent.description}</p>}
              <p className="tools">
                {agent.tools.length === 0
                  ? "No tools"
                  : agent.tools.map((t) => (
                      <code key={t.name} title={t.description}>
                        {t.name}
                      </code>
                    ))}
              </p>
            </Link>
          </li>
        ))}
      </ul>
    </section>
  );
}
